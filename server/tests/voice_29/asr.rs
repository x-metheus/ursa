use super::*;

#[tokio::test]
async fn malformed_uplink_pcm_fails_the_recording_and_allows_a_new_turn() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut server, url) = fixture.voice().await;
        let (mut device, _) = connect_async(url).await.unwrap();

        for frame in [vec![0x34], vec![0; 3_202]] {
            send(&mut device, json!({"type":"button_down"})).await;
            expect(&mut device, json!({"type":"recording"}), false).await;
            device.send(Message::Binary(frame.into())).await.unwrap();
            expect(&mut device, json!({"type":"turn_failed"}), false).await;
            send(&mut device, json!({"type":"button_up"})).await;
        }

        send(&mut device, json!({"type":"button_down"})).await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        record(&mut device, 22).await;
        assert_eq!(fixture.events.recv().await.unwrap(), json!({"asr":22}));
        server.kill().await.unwrap();
    })
    .await
    .expect("each malformed uplink frame should fail its turn immediately");
}

#[tokio::test]
async fn sends_audio_to_asr_before_button_up_and_only_submits_final_text() {
    let mut fixture = Fixture::start().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let asr_address = format!("ws://{}", listener.local_addr().unwrap());
    let (audio_received, early_audio) = tokio::sync::oneshot::channel();
    let (end_received, final_audio) = tokio::sync::oneshot::channel();
    let (release, release_final_result) = tokio::sync::oneshot::channel();
    let asr = tokio::spawn(async move {
        let mut socket = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let config = socket.next().await.unwrap().unwrap().into_data();
        assert_eq!(config[1], 0x10);
        let audio = socket.next().await.unwrap().unwrap().into_data();
        assert_eq!(audio[1], 0x20, "PCM arrived as a non-terminal packet");
        assert_eq!(audio.len(), 8 + 3_200);
        assert!(
            audio[8..]
                .as_chunks::<2>()
                .0
                .iter()
                .all(|sample| *sample == [21, 0])
        );
        socket
            .send(asr_response("partial transcript", false))
            .await
            .unwrap();
        audio_received.send(()).unwrap();

        let last = socket.next().await.unwrap().unwrap().into_data();
        assert_eq!(last[1], 0x22, "button release sends terminal audio");
        assert_eq!(&last[8..], &[42, 0]);
        end_received.send(()).unwrap();
        release_final_result.await.unwrap();
        socket.send(asr_response(FOLLOW_UP, true)).await.unwrap();
    });

    let (mut server, url) = voice_with_asr(&fixture, asr_address).await;
    let (mut device, _) = connect_async(url).await.unwrap();
    send(&mut device, json!({"type":"button_down"})).await;
    expect(&mut device, json!({"type":"recording"}), false).await;
    let pcm: Vec<_> = std::iter::repeat_n([21, 0], 1_600)
        .flatten()
        .chain([42, 0])
        .collect();
    // The device sends one nominal 20 ms batch per binary frame.
    for frame in pcm.chunks(protocol::SAMPLES_PER_FRAME * size_of::<i16>()) {
        device
            .send(Message::Binary(frame.to_vec().into()))
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(2), early_audio)
        .await
        .expect("audio must reach ASR while BOOT is still held")
        .unwrap();
    send(&mut device, json!({"type":"button_up"})).await;
    tokio::time::timeout(TIMEOUT, final_audio)
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(150), fixture.events.recv())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    let request = tokio::time::timeout(TIMEOUT, fixture.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(has_message(&request["model"], "user", FOLLOW_UP));
    assert!(!request.to_string().contains("partial transcript"));
    let segment = audio(&mut device, false).await;
    expect(
        &mut device,
        json!({"type":"segment_end","segment":segment}),
        false,
    )
    .await;
    server.kill().await.unwrap();
    asr.await.unwrap();
}

#[tokio::test]
async fn repressing_boot_discards_the_pending_final_transcript() {
    tokio::time::timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let asr_address = format!("ws://{}", listener.local_addr().unwrap());
        let (first_recording, first_finished) = tokio::sync::oneshot::channel();
        let asr = tokio::spawn(async move {
            let mut old = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            old.next().await.unwrap().unwrap();
            let audio = old.next().await.unwrap().unwrap().into_data();
            assert_eq!(&audio[8..], [21, 0].repeat(1_600).as_slice());
            assert_eq!(
                audio[1], 0x22,
                "a full final packet carries the terminal flag"
            );
            old.send(asr_response("obsolete ASR result", false))
                .await
                .unwrap();
            first_recording.send(()).unwrap();
            assert!(matches!(
                old.next().await,
                None | Some(Err(_)) | Some(Ok(Message::Close(_)))
            ));

            let mut current = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            current.next().await.unwrap().unwrap();
            let audio = current.next().await.unwrap().unwrap().into_data();
            assert_eq!(&audio[8..], &[22, 0]);
            assert_eq!(audio[1], 0x22);
            current.send(asr_response(FOLLOW_UP, true)).await.unwrap();
        });
        let (mut server, url) = voice_with_asr(&fixture, asr_address).await;
        let (mut device, _) = connect_async(url).await.unwrap();
        send(&mut device, json!({"type":"button_down"})).await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        device
            .send(Message::Binary([21, 0].repeat(1_600).into()))
            .await
            .unwrap();
        send(&mut device, json!({"type":"button_up"})).await;
        first_finished.await.unwrap();

        send(&mut device, json!({"type":"button_down"})).await;
        expect(&mut device, json!({"type":"recording"}), false).await;
        record(&mut device, 22).await;
        let request = fixture.events.recv().await.unwrap();
        assert!(has_message(&request["model"], "user", FOLLOW_UP));
        assert!(!request.to_string().contains("obsolete ASR result"));
        let _ = audio(&mut device, false).await;
        server.kill().await.unwrap();
        asr.await.unwrap();
    })
    .await
    .unwrap();
}

async fn voice_with_asr(fixture: &Fixture, address: String) -> (Child, String) {
    let mut command = fixture.command();
    command
        .env("URSA_PROVIDER_TEST_ASR_API_KEY", "fixture")
        .env("URSA_PROVIDER_TEST_ASR_KIND", "volc_agent_plan")
        .env("URSA_TRANSCRIBE_PROVIDER", "test_asr")
        .env("URSA_TRANSCRIBE_BASE_URL", address);
    Fixture::start_voice(command).await
}

fn asr_response(text: &str, last: bool) -> Message {
    let payload = json!({"result":{"text":text}}).to_string();
    let mut frame = vec![0x11, if last { 0x92 } else { 0x90 }, 0x10, 0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload.as_bytes());
    Message::Binary(frame.into())
}
