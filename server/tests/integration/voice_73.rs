//! Drives the production firmware session over loopback with a controllable server and board.

use std::time::{Duration, Instant};

use crate::{
    support::fixture::upgrade_request,
    voice::{MessageReassembly, Session, Uplink},
};
use futures::{SinkExt, StreamExt};
use protocol::voice::{DeviceEvent, DownlinkAudio, TurnEpoch, TurnOrigin, VoiceEvent};
use protocol::{BusinessState, SAMPLES_PER_FRAME};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, accept_async, connect_async, tungstenite::Message,
};
use uuid::Uuid;

struct Wire {
    peer: WebSocketStream<TcpStream>,
    device: WebSocketStream<MaybeTlsStream<TcpStream>>,
    session: Session,
    connection: u64,
}

impl Wire {
    async fn connect() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let id = Uuid::new_v4();
        let address = format!("ws://{}", listener.local_addr().unwrap());
        let request = upgrade_request(&address, id);
        let (peer, device) = tokio::join!(
            async {
                accept_async(listener.accept().await.unwrap().0)
                    .await
                    .unwrap()
            },
            connect_async(request)
        );
        let mut session = Session::new();
        let connection = session.begin_connection(id, || {});
        assert!(session.connected(connection));
        Self {
            peer,
            device: device.unwrap().0,
            session,
            connection,
        }
    }

    async fn deliver(&mut self, message: Message) -> bool {
        self.peer.send(message).await.unwrap();
        let frame = self.device.next().await.unwrap().unwrap();
        let (opcode, bytes) = match &frame {
            Message::Text(text) => (1, text.as_bytes()),
            Message::Binary(bytes) => (2, bytes.as_ref()),
            _ => panic!("expected a voice frame, got {frame:?}"),
        };
        let message = MessageReassembly::default()
            .receive(opcode, true, 0, bytes.len(), bytes)
            .unwrap();
        self.session
            .receive(self.connection, message, Instant::now(), || {})
    }

    async fn control(&mut self, event: VoiceEvent) -> bool {
        self.deliver(Message::Text(event.encode_text().unwrap().into()))
            .await
    }

    async fn pcm(&mut self, epoch: TurnEpoch, segment: u64) -> bool {
        let pcm = DownlinkAudio {
            epoch,
            segment,
            samples: vec![1; SAMPLES_PER_FRAME],
        };
        self.deliver(Message::Binary(pcm.encode().unwrap().into()))
            .await
    }

    async fn uplink_control(&mut self) -> DeviceEvent {
        let Uplink::Text(text) = self.session.begin_send(self.connection).unwrap() else {
            panic!("expected an uplink control frame");
        };
        self.device.send(Message::Text(text.into())).await.unwrap();
        let frame = self.peer.next().await.unwrap().unwrap();
        DeviceEvent::decode_text(frame.to_text().unwrap().as_bytes()).unwrap()
    }

    fn assert_muted(&mut self) {
        assert!(
            self.session
                .playback_frame(Instant::now(), 0, false)
                .is_none()
        );
    }
}

fn proactive(epoch: TurnEpoch) -> VoiceEvent {
    VoiceEvent::TurnStarted {
        epoch,
        origin: TurnOrigin::Proactive,
    }
}

#[tokio::test]
async fn short_press_fences_in_flight_playback_and_the_next_ack_waits_for_board_drain() {
    timeout(Duration::from_secs(5), async {
        let mut wire = Wire::connect().await;
        let user = TurnEpoch::FIRST_USER;
        let stale = TurnEpoch::FIRST_PROACTIVE;
        let next = stale.next().unwrap();

        assert!(wire.session.button(true, || {}));
        // Leave AcquireFloor queued locally while the server attempts to start speaking.
        assert!(!wire.control(proactive(stale)).await);
        assert!(!wire.pcm(stale, 1).await);
        wire.assert_muted();
        assert!(wire.session.button(false, || {}));
        assert_eq!(wire.session.status(), BusinessState::Idle);
        assert_eq!(
            wire.uplink_control().await,
            DeviceEvent::AcquireFloor {
                epoch: user,
                interrupted: None
            }
        );
        assert_eq!(
            wire.uplink_control().await,
            DeviceEvent::CancelFloor { epoch: user }
        );

        assert!(!wire.control(proactive(stale)).await);
        assert!(!wire.pcm(stale, 1).await);
        wire.assert_muted();
        assert!(wire.control(VoiceEvent::TurnEnded { epoch: user }).await);
        assert!(!wire.control(proactive(stale)).await);
        assert!(!wire.pcm(stale, 1).await);
        assert!(wire.control(proactive(next)).await);
        assert!(wire.pcm(next, 2).await);
        assert!(
            wire.control(VoiceEvent::SegmentEnd {
                epoch: next,
                segment: 2
            })
            .await
        );

        let frame = wire
            .session
            .playback_frame(Instant::now(), 0, false)
            .unwrap();
        let end = SAMPLES_PER_FRAME as u64;
        assert!(wire.session.output_written(frame, 0..end));
        // DMA acceptance leaves the tail in the hardware until the board reports drain.
        for completed in [0, end / 2, end - 1] {
            assert!(
                wire.session
                    .playback_frame(Instant::now(), completed, false)
                    .is_none()
            );
            assert!(wire.session.begin_send(wire.connection).is_none());
        }
        assert!(
            wire.session
                .playback_frame(Instant::now(), end, false)
                .is_none()
        );
        assert_eq!(
            wire.uplink_control().await,
            DeviceEvent::PlaybackAck {
                epoch: next,
                segment: 2
            }
        );
        assert!(
            wire.session
                .playback_frame(Instant::now(), end, false)
                .is_none()
        );
        assert!(wire.session.begin_send(wire.connection).is_none());

        assert!(wire.session.button(true, || {}));
        assert!(!wire.control(VoiceEvent::TurnEnded { epoch: user }).await);
        let later = next.next().unwrap();
        assert!(!wire.control(proactive(later)).await);
        assert!(!wire.pcm(later, 3).await);
        assert_eq!(wire.session.status(), BusinessState::Listening);
        wire.assert_muted();
    })
    .await
    .expect("voice loopback stalled");
}
