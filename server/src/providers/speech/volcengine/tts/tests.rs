use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures::{SinkExt, StreamExt, TryStreamExt};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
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
        AlignmentBoundary, AlignmentKind, OpenSynthesis, SynthesisContext, SynthesisError,
        SynthesisErrorKind, SynthesisEvent, SynthesisSession, SynthesisStream,
    },
};

use super::{SynthesisTimeouts, VolcTtsClient, VolcTtsEndpoint};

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

async fn loopback<Fut: Future<Output = ()> + Send + 'static>(
    script: impl FnOnce(Peer) -> Fut + Send + 'static,
) -> (Endpoint, JoinHandle<()>) {
    let mut script = Some(script);
    let (endpoint, _, server) = loopback_connections(1, move |_, peer| {
        script.take().expect("one connection was requested")(peer)
    })
    .await;
    (endpoint, server)
}

async fn loopback_connections<Fut: Future<Output = ()> + Send + 'static>(
    expected: usize,
    mut script: impl FnMut(usize, Peer) -> Fut + Send + 'static,
) -> (Endpoint, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!(
        "ws://{}/api/v3/plan/tts/bidirection?fixture=1",
        listener.local_addr().unwrap()
    );
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let server = tokio::spawn(async move {
        timeout(LIMIT, async {
            let mut scripts = JoinSet::new();
            let mut completed = 0;
            while completed < expected {
                tokio::select! {
                    Some(result) = scripts.join_next() => {
                        result.unwrap();
                        completed += 1;
                    }
                    connection = listener.accept() => {
                        let (tcp, _) = connection.unwrap();
                        let number = accepted.fetch_add(1, Ordering::Relaxed) + 1;
                        assert!(number <= expected, "unexpected connection {number}");
                        let peer = accept_hdr_async(tcp, VerifyUpgrade).await.unwrap();
                        scripts.spawn(script(number, peer));
                    }
                }
            }
        })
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
    (endpoint, connections, server)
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

async fn start_session(peer: &mut Peer) -> String {
    assert_eq!(request(peer, 1, false).await.1, json!({}));
    event(peer, 50, "connection-id", b"{}").await;
    start_session_on_connection(peer).await
}

async fn start_session_on_connection(peer: &mut Peer) -> String {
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

async fn assert_task_request(peer: &mut Peer, id: &str, text: &str) {
    let (task_id, body) = request(peer, 200, true).await;
    assert_eq!(task_id, id);
    assert_eq!(body["req_params"]["text"], text);
}

async fn serve_segment(peer: &mut Peer, id: &str, text: &str, chunks: &[&[u8]]) {
    assert_task_request(peer, id, text).await;
    finish_request(peer, id).await;
    for pcm in chunks {
        event(peer, 352, id, pcm).await;
    }
    event(peer, 152, id, b"{}").await;
}

async fn assert_segment(open: &OpenSynthesis, text: &str, expected: &[&[i16]]) {
    let mut audio = start_segment(open, text).finish();
    for chunk in expected {
        let pcm = receive(&mut audio).await.expect("expected PCM").unwrap();
        assert_eq!(&pcm, chunk);
    }
    assert!(receive(&mut audio).await.is_none());
}

fn open_loopback(endpoint: Endpoint) -> OpenSynthesis {
    synthesize_streaming(endpoint, Some("fixture-voice".into()))
}

#[tokio::test]
async fn bidirectional_alignment_uses_exact_source_text_and_session_pcm_offsets() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_task_request(&mut peer, &id, "Go ").await;
        assert_task_request(&mut peer, &id, "now. 12 apples. Fine. Fine.").await;
        finish_request(&mut peer, &id).await;
        let alignments = [
            br#"{"text":"Go now.","words":[{"word":"Go","startTime":0,"endTime":0.005},{"word":"now","startTime":0.005,"endTime":0.02}]}"#.as_slice(),
            br#"{"text":" 12 apples.","words":[{"word":"\u5341\u4e8c","startTime":0.010,"endTime":0.014},{"word":"apples","startTime":0.014,"endTime":0.019}]}"#,
            b"{",
            br#"{"text":" Fine."}"#,
        ];
        for alignment in alignments {
            event(&mut peer, 350, &id, b"{}").await;
            event(&mut peer, 352, &id, &[0; 320]).await;
            event(&mut peer, 351, &id, alignment).await;
        }
        event(&mut peer, 152, &id, b"{}").await;
    }).await;
    let session = start_segment(&open_loopback(endpoint), "Go ");
    session.speak("now. 12 apples. Fine. Fine.").unwrap();
    let events: Vec<_> = timeout(LIMIT, session.finish().try_collect())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        events,
        [
            SynthesisEvent::Pcm(vec![0; 160]),
            SynthesisEvent::Alignment(AlignmentBoundary {
                kind: AlignmentKind::Word,
                text_end: 2,
                sample_end: 80
            }),
            SynthesisEvent::Alignment(AlignmentBoundary {
                kind: AlignmentKind::Sentence,
                text_end: 7,
                sample_end: 160
            }),
            SynthesisEvent::Pcm(vec![0; 160]),
            SynthesisEvent::Alignment(AlignmentBoundary {
                kind: AlignmentKind::Sentence,
                text_end: 18,
                sample_end: 320
            }),
            SynthesisEvent::Pcm(vec![0; 160]),
            SynthesisEvent::Pcm(vec![0; 160]),
        ]
    );
    server.await.unwrap();
}

#[tokio::test]
async fn bidirectional_reuses_a_clean_connection_for_a_new_session() {
    let (endpoint, connections, server) = loopback_connections(1, |_, mut peer| async move {
        let first = start_session(&mut peer).await;
        serve_segment(&mut peer, &first, "first", &[&[1, 0]]).await;
        let second = start_session_on_connection(&mut peer).await;
        assert_ne!(first, second, "each session needs a distinct ID");
        serve_segment(&mut peer, &second, "second", &[&[2, 0]]).await;
    })
    .await;
    let open = open_loopback(endpoint);
    assert_segment(&open, "first", &[&[1]]).await;
    assert_segment(&open, "second", &[&[2]]).await;
    server.await.unwrap();
    assert_eq!(connections.load(Ordering::Relaxed), 1);
}

async fn loopback_recovery<Fut: Future<Output = ()> + Send + 'static>(
    first_script: impl FnOnce(Peer) -> Fut + Send + 'static,
) -> (Endpoint, Arc<AtomicUsize>, JoinHandle<()>) {
    let mut first_script = Some(first_script);
    loopback_connections(2, move |_, mut peer| {
        let first_script = first_script.take();
        async move {
            if let Some(script) = first_script {
                script(peer).await;
            } else {
                let id = start_session(&mut peer).await;
                serve_segment(&mut peer, &id, "second", &[&[2, 0, 3, 0], &[4, 0]]).await;
            }
        }
    })
    .await
}

async fn assert_reconnected_segment(
    open: &OpenSynthesis,
    connections: Arc<AtomicUsize>,
    server: JoinHandle<()>,
) {
    assert_eq!(connections.load(Ordering::Relaxed), 1);
    assert_segment(open, "second", &[&[2, 3], &[4]]).await;
    server.await.unwrap();
    assert_eq!(connections.load(Ordering::Relaxed), 2);
}

async fn assert_disconnect_without_requests(mut peer: Peer) {
    if let Some(Ok(message)) = peer.next().await {
        assert!(
            matches!(message, Message::Close(_)),
            "unexpected request before disconnect: {message:?}"
        );
    }
}

#[tokio::test]
async fn bidirectional_releases_an_idle_socket_without_another_session() {
    let (endpoint, server) = loopback(|mut peer| async move {
        let id = start_session(&mut peer).await;
        serve_segment(&mut peer, &id, "first", &[&[1, 0]]).await;
        assert_disconnect_without_requests(peer).await;
    })
    .await;
    let open = open_with_timeouts(
        endpoint,
        SynthesisTimeouts {
            idle_ttl: Duration::from_millis(20),
            ..Default::default()
        },
    );
    assert_segment(&open, "first", &[&[1]]).await;
    server.await.unwrap();
    drop(open);
}

#[tokio::test]
async fn bidirectional_reconnects_after_idle_ttl_expires() {
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        serve_segment(&mut peer, &id, "first", &[&[1, 0]]).await;
        assert_disconnect_without_requests(peer).await;
    })
    .await;
    let open = open_with_timeouts(
        endpoint,
        SynthesisTimeouts {
            idle_ttl: Duration::from_millis(20),
            ..Default::default()
        },
    );
    assert_segment(&open, "first", &[&[1]]).await;
    sleep(Duration::from_millis(50)).await;
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_reconnects_after_the_peer_closes_an_idle_socket() {
    let (close, wait_to_close) = oneshot::channel();
    let (closed, wait_for_close) = oneshot::channel();
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        serve_segment(&mut peer, &id, "first", &[&[1, 0]]).await;
        wait_to_close.await.unwrap();
        peer.close(None).await.unwrap();
        drop(peer);
        closed.send(()).unwrap();
    })
    .await;
    let open = open_loopback(endpoint);
    assert_segment(&open, "first", &[&[1]]).await;
    close.send(()).unwrap();
    wait_for_close.await.unwrap();
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_retries_a_failed_hot_start_session_once() {
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        serve_segment(&mut peer, &id, "first", &[&[1, 0]]).await;
        let (hot_id, _) = request(&mut peer, 100, true).await;
        assert_ne!(id, hot_id);
        event(&mut peer, 52, "connection-id", b"{}").await;
        assert_disconnect_without_requests(peer).await;
    })
    .await;
    let open = open_loopback(endpoint);
    assert_segment(&open, "first", &[&[1]]).await;
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_discards_residual_audio_buffered_after_session_finished() {
    let (disconnected, wait_for_disconnect) = oneshot::channel();
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_task_request(&mut peer, &id, "first").await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        // Flush the terminal and residual together so the return check can see both.
        for (number, payload) in [(152, b"{}"), (352, &[99, 0])] {
            peer.feed(Message::Binary(frame(number, &id, payload).into()))
                .await
                .unwrap();
        }
        peer.flush().await.unwrap();
        assert_disconnect_without_requests(peer).await;
        disconnected.send(()).unwrap();
    })
    .await;
    let open = open_loopback(endpoint);
    assert_segment(&open, "first", &[&[1]]).await;
    // The close must happen before a new caller could inspect the idle connection.
    wait_for_disconnect.await.unwrap();
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_streams_native_16k_pcm_for_each_text_increment() {
    let (drained, wait_until_drained) = oneshot::channel();
    let (still_open, checked_open) = oneshot::channel();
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
        tokio::select! {
            biased;
            message = peer.next() => panic!("unexpected message or disconnect after SessionFinished: {message:?}"),
            result = wait_until_drained => result.unwrap(),
        }
        still_open.send(()).unwrap();
        wait_for_disconnect(peer).await;
    }).await;
    endpoint.base_url = endpoint.base_url.replacen("ws://", "http://", 1);
    let open = synthesize_streaming(endpoint, Some("fixture-voice".into()));
    let session = open(SynthesisContext {
        turn_text: "context stays local".into(),
        segment: 7,
        ..Default::default()
    });
    for increment in ["hello", "", " from", " Ursa"] {
        session.speak(increment).unwrap();
    }
    let audio = session.finish();
    let chunks: Vec<SynthesisEvent> = timeout(LIMIT, audio.try_collect()).await.unwrap().unwrap();
    drained.send(()).unwrap();
    checked_open.await.unwrap();
    drop(open);
    server.await.unwrap();
    assert_eq!(
        chunks,
        [
            SynthesisEvent::Pcm(vec![1, -2]),
            SynthesisEvent::Pcm(vec![0x1234, i16::MIN]),
            SynthesisEvent::Pcm(vec![i16::MAX, 0x1122]),
        ]
    );
}

fn open_with_timeouts(endpoint: Endpoint, timeouts: SynthesisTimeouts) -> OpenSynthesis {
    let client = Arc::new(VolcTtsClient::new(
        VolcTtsEndpoint {
            connection: endpoint.into(),
            voice_type: "fixture-voice".into(),
        },
        timeouts,
    ));
    Arc::new(move |context| super::open(client.clone(), context))
}

fn open(endpoint: Endpoint, timeouts: SynthesisTimeouts) -> SynthesisSession {
    open_with_timeouts(endpoint, timeouts)(SynthesisContext::default())
}

fn start_segment(open: &OpenSynthesis, text: &str) -> SynthesisSession {
    let session = open(SynthesisContext::default());
    session.speak(text).unwrap();
    session
}

fn speak_and_finish(endpoint: Endpoint, timeouts: SynthesisTimeouts) -> SynthesisStream {
    let session = open(endpoint, timeouts);
    session.speak("hello").unwrap();
    session.finish()
}

async fn receive(audio: &mut SynthesisStream) -> Option<Result<Vec<i16>, SynthesisError>> {
    timeout(LIMIT, audio.next())
        .await
        .expect("synthesis did not progress")
        .map(|event| {
            event.map(|event| match event {
                SynthesisEvent::Pcm(pcm) => pcm,
                SynthesisEvent::Alignment(_) => {
                    panic!("unexpected alignment from the PCM provider")
                }
            })
        })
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
    session.speak("hello").unwrap();
    assert_eq!(receive(&mut session.audio).await, Some(Ok(vec![1, 2])));
    release.send(()).unwrap();
    session.speak(" again").unwrap();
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
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_task_request(&mut peer, &id, "first").await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        let mut bytes = frame(352, &id, &[1, 0, 2, 0]);
        bytes.truncate(bytes.len() - 2);
        peer.send(Message::Binary(bytes.into())).await.unwrap();
        assert_disconnect_without_requests(peer).await;
    })
    .await;
    let open = open_loopback(endpoint);
    let mut audio = start_segment(&open, "first").finish();
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![1])));
    assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_does_not_retry_a_hot_session_after_pcm() {
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let warmup = start_session(&mut peer).await;
        serve_segment(&mut peer, &warmup, "warmup", &[&[8, 0]]).await;
        let id = start_session_on_connection(&mut peer).await;
        assert_task_request(&mut peer, &id, "first").await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        // TCP ends without a WebSocket Close or SessionFinished.
    })
    .await;
    let open = open_loopback(endpoint);
    assert_segment(&open, "warmup", &[&[8]]).await;
    let mut audio = start_segment(&open, "first").finish();
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![1])));
    assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
    assert_reconnected_segment(&open, connections, server).await;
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
        let (endpoint, connections, server) = loopback_recovery(move |mut peer| async move {
            let id = start_session(&mut peer).await;
            assert_task_request(&mut peer, &id, "first").await;
            finish_request(&mut peer, &id).await;
            event(&mut peer, 352, &id, &[1, 0]).await;
            let payload = if event_number == 352 { &[99, 0] } else { b"{}" };
            event(&mut peer, event_number, "unrelated-session", payload).await;
            assert_disconnect_without_requests(peer).await;
        })
        .await;
        let open = open_loopback(endpoint);
        let mut audio = start_segment(&open, "first").finish();
        assert_eq!(receive(&mut audio).await, Some(Ok(vec![1])));
        assert_error(&mut audio, SynthesisErrorKind::Protocol).await;
        assert_reconnected_segment(&open, connections, server).await;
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
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_task_request(&mut peer, &id, "first").await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        assert_disconnect_without_requests(peer).await;
    })
    .await;
    let timeouts = SynthesisTimeouts {
        stall: SHORT,
        ..Default::default()
    };
    let open = open_with_timeouts(endpoint, timeouts);
    let mut session = start_segment(&open, "first");
    assert_eq!(receive(&mut session.audio).await, Some(Ok(vec![1])));
    assert_error(&mut session.audio, SynthesisErrorKind::Stall).await;
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_requires_a_terminal_before_the_finish_timeout() {
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_task_request(&mut peer, &id, "first").await;
        finish_request(&mut peer, &id).await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        event(&mut peer, 351, &id, b"{}").await;
        assert_disconnect_without_requests(peer).await;
    })
    .await;
    let timeouts = SynthesisTimeouts {
        finish: SHORT,
        ..Default::default()
    };
    let open = open_with_timeouts(endpoint, timeouts);
    let mut audio = start_segment(&open, "first").finish();
    assert_eq!(receive(&mut audio).await, Some(Ok(vec![1])));
    assert_error(&mut audio, SynthesisErrorKind::Finish).await;
    assert_reconnected_segment(&open, connections, server).await;
}

#[tokio::test]
async fn bidirectional_dropping_audio_cancels_the_socket_immediately() {
    let (disconnected, wait_for_disconnect) = oneshot::channel();
    let (endpoint, connections, server) = loopback_recovery(|mut peer| async move {
        let id = start_session(&mut peer).await;
        assert_task_request(&mut peer, &id, "first").await;
        event(&mut peer, 352, &id, &[1, 0]).await;
        assert_disconnect_without_requests(peer).await;
        disconnected.send(()).unwrap();
    })
    .await;
    let open = open_loopback(endpoint);
    let mut session = start_segment(&open, "first");
    assert_eq!(receive(&mut session.audio).await, Some(Ok(vec![1])));
    drop(session.audio);
    wait_for_disconnect.await.unwrap();
    assert_reconnected_segment(&open, connections, server).await;
}
