use std::{sync::Arc, time::Duration};

use futures::{SinkExt, StreamExt, TryStreamExt};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Callback, ErrorResponse, Request, Response},
    },
};

use crate::{
    config::{Endpoint, ProviderKind},
    providers::speech::synthesize_streaming,
    voice_server::{
        SynthesisContext, SynthesisError, SynthesisErrorKind, SynthesisSession, SynthesisStream,
    },
};

use super::{SynthesisTimeouts, VolcTtsEndpoint};

type Peer = WebSocketStream<TcpStream>;
const LIMIT: Duration = Duration::from_secs(3);

struct VerifyUpgrade;

impl Callback for VerifyUpgrade {
    fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
        assert_eq!(
            request.uri().path_and_query().unwrap().as_str(),
            "/api/v3/plan/tts/bidirection?fixture=1"
        );
        assert_eq!(request.headers()["X-Api-Key"], "fixture-key");
        assert_eq!(request.headers()["X-Api-Resource-Id"], "fixture-resource");
        Ok(response)
    }
}

struct LoopbackConnections {
    listener: TcpListener,
    connections: usize,
    handshakes: usize,
}

impl LoopbackConnections {
    async fn accept(&mut self) -> Peer {
        let (tcp, _) = self.listener.accept().await.unwrap();
        self.connections += 1;
        let mut peer = accept_hdr_async(tcp, VerifyUpgrade).await.unwrap();
        start_connection(&mut peer).await;
        self.handshakes += 1;
        peer
    }

    fn assert_counts(&self, expected: usize) {
        assert_eq!(self.connections, expected, "physical connections");
        assert_eq!(self.handshakes, expected, "StartConnection handshakes");
    }
}

async fn loopback<Fut: Future<Output = ()> + Send>(
    script: impl FnOnce(Peer) -> Fut + Send + 'static,
) -> (Endpoint, JoinHandle<()>) {
    loopback_connections(|fixture| async move {
        let (tcp, _) = fixture.listener.accept().await.unwrap();
        script(accept_hdr_async(tcp, VerifyUpgrade).await.unwrap()).await;
    })
    .await
}

async fn loopback_connections<Fut: Future<Output = ()> + Send>(
    script: impl FnOnce(LoopbackConnections) -> Fut + Send + 'static,
) -> (Endpoint, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!(
        "ws://{}/api/v3/plan/tts/bidirection?fixture=1",
        listener.local_addr().unwrap()
    );
    let server = tokio::spawn(async move {
        timeout(
            LIMIT,
            script(LoopbackConnections {
                listener,
                connections: 0,
                handshakes: 0,
            }),
        )
        .await
        .expect("loopback protocol stalled");
    });
    let endpoint = Endpoint {
        provider: "fixture".into(),
        kind: ProviderKind::VolcAgentPlan,
        base_url,
        api_key: "fixture-key".into(),
        model: "fixture-resource".into(),
    };
    (endpoint, server)
}

async fn request(peer: &mut Peer, event: u32, with_id: bool) -> (String, Value) {
    let message = peer.next().await.expect("client request").unwrap();
    let Message::Binary(bytes) = message else {
        panic!("expected binary client request, got {message:?}")
    };
    assert_eq!(&bytes[..4], &[0x11, 0x14, 0x10, 0x00]);
    assert_eq!(u32::from_be_bytes(bytes[4..8].try_into().unwrap()), event);
    let (id, rest) = if with_id {
        let len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
        (
            std::str::from_utf8(&bytes[12..12 + len]).unwrap(),
            &bytes[12 + len..],
        )
    } else {
        ("", &bytes[8..])
    };
    let len = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
    assert_eq!(rest.len(), 4 + len);
    (id.to_owned(), serde_json::from_slice(&rest[4..]).unwrap())
}

fn frame(event: u32, id: &str, payload: &[u8]) -> Vec<u8> {
    let mut frame = if event == 352 {
        vec![0x11, 0xb4, 0x00, 0x00]
    } else {
        vec![0x11, 0x94, 0x10, 0x00]
    };
    frame.extend(event.to_be_bytes());
    frame.extend((id.len() as u32).to_be_bytes());
    frame.extend(id.bytes());
    frame.extend((payload.len() as u32).to_be_bytes());
    frame.extend(payload);
    frame
}

async fn event(peer: &mut Peer, event: u32, id: &str, payload: &[u8]) {
    peer.send(Message::Binary(frame(event, id, payload).into()))
        .await
        .unwrap();
}

async fn start_connection(peer: &mut Peer) {
    assert_eq!(request(peer, 1, false).await.1, json!({}));
    event(peer, 50, "connection-id", b"{}").await;
}

async fn start_session(peer: &mut Peer) -> String {
    start_connection(peer).await;
    start_next_session(peer).await
}

async fn start_next_session(peer: &mut Peer) -> String {
    let (id, start) = request(peer, 100, true).await;
    assert!(
        uuid::Uuid::parse_str(&id).is_ok(),
        "invalid session ID {id}"
    );
    assert_eq!(start["event"], 100);
    assert_eq!(start["namespace"], "BidirectionalTTS");
    assert!(
        start["user"]["uid"]
            .as_str()
            .is_some_and(|uid| !uid.is_empty())
    );
    assert_eq!(
        start["req_params"],
        json!({"speaker":"fixture-voice", "audio_params":{"format":"pcm","sample_rate":16000}})
    );
    event(peer, 150, &id, b"{}").await;
    id
}

async fn task_request(peer: &mut Peer, id: &str, text: &str) {
    let (task_id, body) = request(peer, 200, true).await;
    assert_eq!(task_id, id);
    assert_eq!(body["req_params"]["text"], text);
}

async fn complete_segment(peer: &mut Peer, text: &str, pcm: [u8; 2]) -> String {
    let id = start_next_session(peer).await;
    task_request(peer, &id, text).await;
    finish_request(peer, &id).await;
    event(peer, 352, &id, &pcm).await;
    event(peer, 152, &id, b"{}").await;
    id
}

async fn assert_segment(session: SynthesisSession, text: &str, sample: i16) {
    session.speak(text);
    let mut audio = session.finish();
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![sample])));
    assert!(receive(&mut audio).await.is_none());
}

#[tokio::test]
async fn bidirectional_reuses_a_clean_connection_for_the_next_segment() {
    let (endpoint, server) = loopback_connections(|mut fixture| async move {
        let mut peer = fixture.accept().await;
        let first = complete_segment(&mut peer, "first", [1, 0]).await;
        let second = complete_segment(&mut peer, "second", [0xfe, 0xff]).await;
        assert_ne!(first, second);
        fixture.assert_counts(1);
    })
    .await;
    let open = synthesize_streaming(
        reqwest::Client::new(),
        endpoint,
        Some("fixture-voice".into()),
    );
    assert_segment(open(SynthesisContext::default()), "first", 1).await;
    assert_segment(open(SynthesisContext::default()), "second", -2).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_reconnects_after_the_idle_ttl() {
    let (endpoint, server) = loopback_connections(|mut fixture| async move {
        let mut first = fixture.accept().await;
        let first_id = complete_segment(&mut first, "first", [1, 0]).await;
        assert_disconnected(&mut first).await;
        let mut second = fixture.accept().await;
        let second_id = complete_segment(&mut second, "second", [2, 0]).await;
        assert_ne!(first_id, second_id);
        fixture.assert_counts(2);
    })
    .await;
    let open = synthesize_streaming(
        reqwest::Client::new(),
        endpoint,
        Some("fixture-voice".into()),
    );
    assert_segment(open(SynthesisContext::default()), "first", 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_segment(open(SynthesisContext::default()), "second", 2).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_streams_native_16k_pcm_for_each_text_increment() {
    let (mut endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        for (text, pcm) in [("hello", [1, 0, 0xfe, 0xff]), (" from", [0x34, 0x12, 0, 0x80]), (" Ursa", [0xff, 0x7f, 0x22, 0x11])] {
            let (task_id, body) = request(&mut peer, 200, true).await;
            assert_eq!(task_id, id);
            assert_eq!(body["event"], 200);
            assert_eq!(body["namespace"], "BidirectionalTTS");
            assert_eq!(body["req_params"], json!({"speaker":"fixture-voice", "audio_params":{"format":"pcm","sample_rate":16000}, "text":text}));
            event(&mut peer, 352, &id, &pcm).await;
        }
        assert_eq!(request(&mut peer, 102, true).await, (id.clone(), json!({})));
        event(&mut peer, 152, &id, b"{}").await;
        assert_disconnected(&mut peer).await;
    }).await;
    endpoint.base_url = endpoint.base_url.replacen("ws://", "http://", 1);
    let open = synthesize_streaming(
        reqwest::Client::new(),
        endpoint,
        Some("fixture-voice".into()),
    );
    let session = open(SynthesisContext {
        turn_text: "context stays local".into(),
        segment: 7,
    });
    for increment in ["hello", "", " from", " Ursa"] {
        session.speak(increment);
    }
    let audio = session.finish();
    let chunks: Vec<Vec<i16>> = timeout(LIMIT, audio.try_collect()).await.unwrap().unwrap();
    drop(open);
    server.await.unwrap();
    assert_eq!(
        chunks,
        [vec![1, -2], vec![0x1234, i16::MIN], vec![i16::MAX, 0x1122]]
    );
}

fn open(endpoint: Endpoint, timeouts: SynthesisTimeouts) -> SynthesisSession {
    super::open(
        Arc::new(VolcTtsEndpoint {
            url: endpoint.base_url,
            api_key: endpoint.api_key,
            resource_id: endpoint.model,
            voice_type: "fixture-voice".into(),
        }),
        Default::default(),
        SynthesisContext::default(),
        timeouts,
    )
}

fn speak_and_finish(endpoint: Endpoint, timeouts: SynthesisTimeouts) -> SynthesisStream {
    let session = open(endpoint, timeouts);
    session.speak("hello");
    session.finish()
}

async fn receive(audio: &mut SynthesisStream) -> Option<Result<Vec<i16>, SynthesisError>> {
    timeout(LIMIT, audio.next())
        .await
        .expect("synthesis did not progress")
}

async fn assert_error(audio: &mut SynthesisStream, expected: SynthesisErrorKind) -> SynthesisError {
    let error = receive(audio)
        .await
        .expect("synthesis ended without an error")
        .unwrap_err();
    assert_eq!(error.kind, expected, "{error}");
    assert!(
        receive(audio).await.is_none(),
        "synthesis yielded more items after failure"
    );
    error
}

async fn finish_request(peer: &mut Peer, id: &str) {
    assert_eq!(request(peer, 102, true).await, (id.to_owned(), json!({})));
}

async fn assert_disconnected(peer: &mut Peer) {
    let message = peer.next().await;
    assert!(
        matches!(message, None | Some(Ok(Message::Close(_)) | Err(_))),
        "expected disconnect, got {message:?}"
    );
}

async fn wait_for_disconnect(mut peer: Peer) {
    while let Some(Ok(message)) = peer.next().await {
        if matches!(message, Message::Close(_)) {
            break;
        }
    }
}

#[tokio::test]
async fn bidirectional_emits_audio_before_the_session_finishes() {
    let (release, wait_for_audio) = oneshot::channel();
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_eq!(
            request(&mut peer, 200, true).await.1["req_params"]["text"],
            "hello"
        );
        event(&mut peer, 352, &id, &[1, 0, 2, 0]).await;
        wait_for_audio
            .await
            .expect("client received audio while input remained open");
        assert_eq!(
            request(&mut peer, 200, true).await.1["req_params"]["text"],
            " again"
        );
        finish_request(&mut peer, &id).await;
        event(&mut peer, 152, &id, b"{}").await;
    })
    .await;
    let mut session = open(endpoint, SynthesisTimeouts::default());
    session.speak("hello");
    assert_eq!(receive(&mut session.audio).await, Some(Ok(vec![1, 2])));
    release.send(()).unwrap();
    session.speak(" again");
    assert!(receive(&mut session.finish()).await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_accepts_a_short_tail_chunk() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, &[9; 640]).await;
        event(&mut peer, 352, &id, &[0x2a, 0]).await;
        event(&mut peer, 152, &id, b"{}").await;
    })
    .await;
    let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![0x0909; 320])));
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![42])));
    assert!(receive(&mut audio).await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_rejects_an_odd_audio_payload() {
    rejects_pcm_payload(&[1, 2, 3]).await;
}

#[tokio::test]
async fn bidirectional_rejects_empty_audio() {
    rejects_pcm_payload(&[]).await;
}

async fn rejects_pcm_payload(bytes: &'static [u8]) {
    let (endpoint, server) = loopback(move |mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, bytes).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
    assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
    server.await.unwrap();
}

async fn send_provider_error(peer: &mut Peer, encoding: u8) {
    let payload = br#"{"error":"fixture speaker resource mismatch"}"#;
    let mut frame = vec![0x11, 0xf0, encoding, 0];
    frame.extend(55_000_000_u32.to_be_bytes());
    frame.extend((payload.len() as u32).to_be_bytes());
    frame.extend(payload);
    peer.send(Message::Binary(frame.into())).await.unwrap();
}

#[tokio::test]
async fn bidirectional_reports_error_frames_without_an_event_number() {
    let (endpoint, server) = loopback(|mut peer| async move {
        start_session(&mut peer).await;
        send_provider_error(&mut peer, 0x00).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
    let error = assert_error(&mut audio, SynthesisErrorKind::Provider).await;
    assert!(error.message.contains("55000000"), "{error}");
    assert!(
        error.message.contains("fixture speaker resource mismatch"),
        "{error}"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_reports_a_provider_error_before_session_started() {
    let (endpoint, server) = loopback(|mut peer| async move {
        request(&mut peer, 1, false).await;
        event(&mut peer, 50, "connection-id", b"{}").await;
        request(&mut peer, 100, true).await;
        send_provider_error(&mut peer, 0x10).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
    let error = assert_error(&mut audio, SynthesisErrorKind::Provider).await;
    assert!(error.message.contains("55000000"), "{error}");
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_never_treats_empty_json_or_a_closed_socket_as_success() {
    for with_audio in [false, true] {
        let (endpoint, server) = loopback(move |mut peer| async move {
            let id = start_session(&mut peer).await;
            request(&mut peer, 200, true).await;
            finish_request(&mut peer, &id).await;
            if with_audio {
                event(&mut peer, 352, &id, &[1, 0]).await;
                event(&mut peer, 351, &id, b"{}").await;
            }
            peer.close(None).await.unwrap();
        })
        .await;
        let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
        if with_audio {
            assert_eq!(receive(&mut audio).await, Some(Ok(vec![1])));
        }
        assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
        server.await.unwrap();
    }
}

#[tokio::test]
async fn bidirectional_reports_a_truncated_connection() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        finish_request(&mut peer, &id).await;
        let mut bytes = frame(352, &id, &[1, 0, 2, 0]);
        bytes.truncate(bytes.len() - 2);
        peer.send(Message::Binary(bytes.into())).await.unwrap();
    })
    .await;
    let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
    assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_rejects_invalid_frame_headers_and_lengths() {
    for invalid in [
        "short header",
        "zero header size",
        "extended header",
        "truncated ID",
        "trailing payload",
    ] {
        let (endpoint, server) = loopback(move |mut peer| async move {
            let id = start_session(&mut peer).await;
            request(&mut peer, 200, true).await;
            finish_request(&mut peer, &id).await;
            let mut bytes = frame(352, &id, &[1, 0]);
            match invalid {
                "short header" => bytes.truncate(3),
                "zero header size" => bytes[0] = 0x10,
                "extended header" => bytes[0] = 0x12,
                "truncated ID" => bytes.truncate(14),
                "trailing payload" => bytes.push(0),
                _ => unreachable!(),
            }
            peer.send(Message::Binary(bytes.into())).await.unwrap();
            wait_for_disconnect(peer).await;
        })
        .await;
        let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
        assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
        server.await.unwrap();
    }
}

#[tokio::test]
async fn bidirectional_rejects_events_from_another_session() {
    for event_number in [350, 351, 352, 152] {
        let (endpoint, server) = loopback(move |mut peer| async move {
            let id = start_session(&mut peer).await;
            request(&mut peer, 200, true).await;
            finish_request(&mut peer, &id).await;
            let payload = if event_number == 352 { &[1, 0] } else { b"{}" };
            event(&mut peer, event_number, "unrelated-session", payload).await;
            wait_for_disconnect(peer).await;
        })
        .await;
        let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
        assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
        server.await.unwrap();
    }
}

#[tokio::test]
async fn bidirectional_ignores_unrecognized_events_until_the_explicit_terminal() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 999, &id, b"{}").await;
        event(&mut peer, 352, &id, &[3, 0]).await;
        event(&mut peer, 152, &id, b"{}").await;
    })
    .await;
    let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![3])));
    assert!(receive(&mut audio).await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_reports_explicit_failure_events() {
    for event_number in [51, 151, 153] {
        let (endpoint, server) = loopback(move |mut peer| async move {
            let id = if event_number == 51 {
                request(&mut peer, 1, false).await;
                "connection-id".into()
            } else {
                start_session(&mut peer).await
            };
            event(&mut peer, event_number, &id, b"{}").await;
            wait_for_disconnect(peer).await;
        })
        .await;
        let mut audio = speak_and_finish(endpoint, SynthesisTimeouts::default());
        let error = assert_error(&mut audio, SynthesisErrorKind::Provider).await;
        assert!(error.message.contains(&event_number.to_string()), "{error}");
        server.await.unwrap();
    }
}

const SHORT: Duration = Duration::from_millis(100);

#[tokio::test]
async fn bidirectional_connect_timeout_includes_connection_started() {
    let (endpoint, server) = loopback(|mut peer| async move {
        request(&mut peer, 1, false).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let timeouts = SynthesisTimeouts {
        connect: SHORT,
        ..Default::default()
    };
    let mut audio = speak_and_finish(endpoint, timeouts);
    assert_error(&mut audio, SynthesisErrorKind::Connect).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_reports_a_first_audio_timeout_after_finishing_input() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        finish_request(&mut peer, &id).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let timeouts = SynthesisTimeouts {
        first_audio: SHORT,
        ..Default::default()
    };
    let mut audio = speak_and_finish(endpoint, timeouts);
    assert_error(&mut audio, SynthesisErrorKind::FirstAudio).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_reports_a_stall_while_input_is_open() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let timeouts = SynthesisTimeouts {
        stall: SHORT,
        ..Default::default()
    };
    let mut session = open(endpoint, timeouts);
    session.speak("hello");
    assert_eq!(receive(&mut session.audio).await, Some(Ok(vec![1])));
    assert_error(&mut session.audio, SynthesisErrorKind::Stall).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_requires_a_terminal_before_the_finish_timeout() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        event(&mut peer, 351, &id, b"{}").await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let timeouts = SynthesisTimeouts {
        finish: SHORT,
        ..Default::default()
    };
    let mut audio = speak_and_finish(endpoint, timeouts);
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![1])));
    assert_error(&mut audio, SynthesisErrorKind::Finish).await;
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_dropping_audio_cancels_the_socket_immediately() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        request(&mut peer, 200, true).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        wait_for_disconnect(peer).await;
    })
    .await;
    let mut session = open(endpoint, SynthesisTimeouts::default());
    session.speak("hello");
    assert_eq!(receive(&mut session.audio).await, Some(Ok(vec![1])));
    drop(session.audio);
    server.await.unwrap();
}
