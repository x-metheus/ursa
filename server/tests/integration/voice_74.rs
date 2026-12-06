//! Exercises connection replacement through the production listener and firmware session.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use futures::{SinkExt, StreamExt};
use protocol::{
    BusinessState,
    voice::{DeviceEvent, DownlinkAudio, TurnEpoch, TurnOrigin, UplinkAudio, VoiceEvent},
};
use serde_json::json;
use server::{
    agent::ConversationId,
    config::{Endpoint, ProviderKind},
    providers::speech,
    voice_server::{Transcribe, serve},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use uuid::Uuid;

use crate::{
    support::fixture::{Fixture, upgrade_request},
    voice::{DownlinkMessage, MessageReassembly, Session, Uplink},
};

const EPOCH: TurnEpoch = TurnEpoch::FIRST_USER;
const SEGMENT: u64 = 1;

#[tokio::test]
async fn reconnect_replaces_a_half_open_device_during_recording_and_playout() {
    let mut fixture = Fixture::start().await;
    let agent = fixture.agent().await;
    let (captured, mut recordings) = mpsc::unbounded_channel();
    let transcribe: Transcribe = Arc::new(move |mut input| {
        let captured = captured.clone();
        Box::pin(async move {
            let first = input.recv().await.unwrap();
            let (finish, text) = oneshot::channel();
            captured.send((first, finish)).unwrap();
            assert_eq!(
                input.recv().await,
                None,
                "only the current capture may reach ASR"
            );
            Ok(text.await.unwrap())
        })
    });
    let synthesize = speech::synthesize_streaming(
        Endpoint {
            provider: "fixture".into(),
            kind: ProviderKind::VolcAgentPlan,
            base_url: fixture.synthesis_url().into(),
            api_key: "fixture".into(),
            model: "fixture".into(),
        },
        None,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let mut server = JoinSet::new();
    server.spawn(serve(
        listener,
        agent,
        ConversationId::default(),
        transcribe,
        synthesize,
    ));

    timeout(Duration::from_secs(10), async {
        let mut session = Session::new();
        let mut recording = Link::connect(&address, &mut session).await;
        recording.press(&mut session).await;
        let stale_capture = session.capture_token().unwrap();
        assert!(session.push_capture(stale_capture, &[11]));
        recording.flush_uplink(&mut session).await;
        let (pcm, late_transcript) = recordings.recv().await.unwrap();
        assert_eq!(pcm, 11_i16.to_le_bytes());

        // Losing Wi-Fi drops the local session while the TCP peer stays half-open.
        assert!(session.disconnect(recording.generation, || {}));
        let mut playing = Link::connect(&address, &mut session).await;
        assert_ne!(recording.id, playing.id);
        assert_eq!(session.capture_token(), None);
        assert!(!session.push_capture(stale_capture, &[12]));
        assert!(session.begin_send(playing.generation).is_none());
        assert!(session.button(false, || {}));
        assert!(
            session.begin_send(playing.generation).is_none(),
            "releasing the old press sent a frame"
        );

        playing.press(&mut session).await;
        let stale = UplinkAudio {
            epoch: EPOCH,
            pcm: &[99, 0],
        }
        .encode()
        .unwrap();
        recording.inject_late(Message::Binary(stale.into())).await;
        recording
            .inject_late(control(DeviceEvent::CommitFloor { epoch: EPOCH }))
            .await;
        assert!(
            late_transcript
                .send("Stale ASR completion".to_owned())
                .is_err()
        );
        assert!(!session.disconnect(recording.generation, || panic!(
            "stale close muted recording"
        )));

        playing.release(&mut session, 22).await;
        answer_recording(&mut recordings, &mut fixture, 22, "How far is the moon?").await;
        let old_output_end = playing.start_playout(&mut session).await;
        assert_eq!(session.status(), BusinessState::Speaking);
        assert!(session.begin_send(playing.generation).is_none());
        assert!(session.disconnect(playing.generation, || {}));

        let mut current = Link::connect(&address, &mut session).await;
        assert_ne!(current.id, playing.id);
        assert_ne!(current.id, recording.id);
        assert!(
            session
                .playback_frame(Instant::now(), old_output_end, false)
                .is_none()
        );
        current.press(&mut session).await;
        current.release(&mut session, 33).await;
        answer_recording(&mut recordings, &mut fixture, 33, "How far is Mars?").await;
        let output_end = current.start_playout(&mut session).await;

        // The old ACK collides numerically with the current awaited ACK.
        playing
            .inject_late(control(DeviceEvent::PlaybackAck {
                epoch: EPOCH,
                segment: SEGMENT,
            }))
            .await;
        assert!(!session.receive(
            playing.generation,
            DownlinkMessage::Control(VoiceEvent::TurnFailed { epoch: EPOCH }),
            Instant::now(),
            || panic!("stale downlink muted current playback"),
        ));
        let marker = tokio_tungstenite::tungstenite::Bytes::from_static(b"awaiting current ACK");
        current
            .socket
            .send(Message::Ping(marker.clone()))
            .await
            .unwrap();
        assert_eq!(
            current.socket.next().await.unwrap().unwrap(),
            Message::Pong(marker)
        );

        let _ = session.playback_frame(Instant::now(), output_end, false);
        current.flush_uplink(&mut session).await;
        current
            .expect(
                &mut session,
                DownlinkMessage::Control(VoiceEvent::TurnEnded { epoch: EPOCH }),
            )
            .await;
        assert_eq!(session.status(), BusinessState::Idle);
        assert!(fixture.models.try_recv().is_err());
    })
    .await
    .expect("each replacement must complete before the old connection's 30-second read timeout");
}

async fn answer_recording(
    recordings: &mut mpsc::UnboundedReceiver<(Vec<u8>, oneshot::Sender<String>)>,
    fixture: &mut Fixture,
    sample: i16,
    prompt: &str,
) {
    let (pcm, finish) = recordings.recv().await.unwrap();
    assert_eq!(pcm, sample.to_le_bytes());
    finish.send(prompt.to_owned()).unwrap();
    let request = fixture.models.recv().await.unwrap();
    let input = request.body["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(input["role"], "user");
    assert!(input["content"].to_string().contains(prompt));
    request.answer(json!({"content": "The distances vary."}));
}

struct Link {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    generation: u64,
    id: Uuid,
}

impl Link {
    async fn connect(address: &str, session: &mut Session) -> Self {
        let id = Uuid::new_v4();
        let generation = session.begin_connection(id, || {});
        let (socket, _) = timeout(
            Duration::from_secs(4),
            connect_async(upgrade_request(address, id)),
        )
        .await
        .expect("Upgrade stalled behind the old device")
        .unwrap();
        assert!(session.connected(generation));
        Self {
            socket,
            generation,
            id,
        }
    }

    async fn press(&mut self, session: &mut Session) {
        assert!(session.button(true, || {}));
        self.flush_uplink(session).await;
        self.expect(
            session,
            DownlinkMessage::Control(VoiceEvent::TurnStarted {
                epoch: EPOCH,
                origin: TurnOrigin::User,
            }),
        )
        .await;
    }

    async fn release(&mut self, session: &mut Session, sample: i16) {
        assert!(session.push_capture(session.capture_token().unwrap(), &[sample]));
        assert!(session.button(false, || {}));
        self.flush_uplink(session).await;
    }

    async fn flush_uplink(&mut self, session: &mut Session) {
        while let Some((uplink, milestone)) = session.begin_send_milestone(self.generation) {
            assert_eq!(milestone.connection, self.id);
            assert_eq!(milestone.epoch, u64::from(EPOCH));
            if let Some(segment) = milestone.segment {
                assert_eq!(segment, SEGMENT);
            }
            let message = match uplink {
                Uplink::Text(text) => Message::Text(text.into()),
                Uplink::Binary(pcm) => Message::Binary(pcm.into()),
            };
            self.socket.send(message).await.unwrap();
        }
    }

    async fn expect(&mut self, session: &mut Session, expected: DownlinkMessage) {
        let frame = self.socket.next().await.unwrap().unwrap();
        let (opcode, bytes) = match &frame {
            Message::Text(text) => (1, text.as_bytes()),
            Message::Binary(bytes) => (2, bytes.as_ref()),
            _ => panic!("expected a voice frame, got {frame:?}"),
        };
        let decoded = MessageReassembly::default()
            .receive(opcode, true, 0, bytes.len(), bytes)
            .unwrap();
        assert_eq!(decoded, expected);
        assert!(session.receive(self.generation, decoded, Instant::now(), || {}));
    }

    async fn start_playout(&mut self, session: &mut Session) -> u64 {
        self.expect(
            session,
            DownlinkMessage::Audio(DownlinkAudio {
                epoch: EPOCH,
                segment: SEGMENT,
                samples: vec![1, 2],
            }),
        )
        .await;
        self.expect(
            session,
            DownlinkMessage::Control(VoiceEvent::SegmentEnd {
                epoch: EPOCH,
                segment: SEGMENT,
            }),
        )
        .await;
        let frame = session.playback_frame(Instant::now(), 0, false).unwrap();
        let end = frame.samples().len() as u64;
        assert!(session.output_written(frame, 0..end));
        let _ = session.playback_frame(Instant::now(), 0, true);
        end
    }

    async fn inject_late(&mut self, frame: Message) {
        // The local TCP write may succeed or see the server has dropped the socket.
        let _ = self.socket.send(frame).await;
    }
}

fn control(event: DeviceEvent) -> Message {
    Message::Text(event.encode_text().unwrap().into())
}
