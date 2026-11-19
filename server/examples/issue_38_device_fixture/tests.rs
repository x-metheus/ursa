use super::*;
use tokio::time::sleep;
use tokio_tungstenite::client_async;

#[tokio::test]
async fn fixture_completes_with_a_simulated_device_over_three_real_sockets() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let fixture = tokio::spawn(run(listener));
    let (mut socket, _) = client_async("ws://localhost/", TcpStream::connect(addr).await?).await?;
    sleep(IDLE_WINDOW + Duration::from_millis(100)).await;
    utterance(&mut socket).await?;
    acknowledge(&mut socket, 1).await?;
    acknowledge(&mut socket, 2).await?;
    assert_eq!(receive_tone(&mut socket).await?.0, 3);
    device(&mut socket, DeviceEvent::ButtonDown).await?;
    while event(&mut socket).await? != VoiceEvent::Recording {}
    audio(&mut socket).await?;
    device(&mut socket, DeviceEvent::ButtonUp).await?;
    acknowledge(&mut socket, 4).await?;

    utterance(&mut socket).await?;
    assert_eq!(receive_tone(&mut socket).await?.0, 5);
    closed(&mut socket).await?;
    let (mut socket, _) = client_async("ws://localhost/", TcpStream::connect(addr).await?).await?;
    device(&mut socket, DeviceEvent::ButtonDown).await?;
    assert_eq!(event(&mut socket).await?, VoiceEvent::Recording);
    audio(&mut socket).await?;
    closed(&mut socket).await?;

    let (mut socket, _) = client_async("ws://localhost/", TcpStream::connect(addr).await?).await?;
    sleep(2 * IDLE_WINDOW + Duration::from_millis(100)).await;
    utterance(&mut socket).await?;
    acknowledge(&mut socket, 1).await?;
    closed(&mut socket).await?;
    fixture.await?
}

async fn event(socket: &mut Socket) -> Result<VoiceEvent> {
    let Message::Text(json) = input(socket).await? else {
        return Err("fixture emitted non-JSON data".into());
    };
    Ok(serde_json::from_str(&json)?)
}

async fn closed(socket: &mut Socket) -> Result<()> {
    assert!(matches!(
        timeout(OPERATOR_TIMEOUT, socket.next()).await?,
        Some(Ok(Message::Close(_)))
    ));
    Ok(())
}

async fn device(socket: &mut Socket, event: DeviceEvent) -> Result<()> {
    socket
        .send(Message::text(serde_json::to_string(&event)?))
        .await?;
    Ok(())
}

async fn audio(socket: &mut Socket) -> Result<()> {
    socket
        .send(Message::binary(vec![0x34, 0x12, 0xfe, 0xff]))
        .await?;
    Ok(())
}

async fn utterance(socket: &mut Socket) -> Result<()> {
    device(socket, DeviceEvent::ButtonDown).await?;
    assert_eq!(event(socket).await?, VoiceEvent::Recording);
    audio(socket).await?;
    device(socket, DeviceEvent::ButtonUp).await
}

async fn receive_tone(socket: &mut Socket) -> Result<(u64, u64)> {
    let mut count = 0;
    let mut active = None;
    loop {
        match event(socket).await? {
            VoiceEvent::Audio { segment, samples } => {
                assert_eq!(*active.get_or_insert(segment), segment);
                assert!(!samples.is_empty() && samples.len() <= SAMPLES_PER_FRAME);
                count += samples.len() as u64;
            }
            VoiceEvent::SegmentEnd { segment } => {
                assert_eq!(active, Some(segment));
                return Ok((segment, count));
            }
            other => return Err(format!("unexpected fixture event: {other:?}").into()),
        }
    }
}

async fn acknowledge(socket: &mut Socket, segment: u64) -> Result<()> {
    let (actual, samples) = receive_tone(socket).await?;
    assert_eq!(segment, actual);
    sleep(Duration::from_millis(
        samples * 1000 / u64::from(SAMPLE_RATE_HZ),
    ))
    .await;
    device(socket, DeviceEvent::PlaybackAck { segment }).await?;
    assert_eq!(
        event(socket).await?,
        VoiceEvent::PlaybackConfirmed { segment }
    );
    Ok(())
}
