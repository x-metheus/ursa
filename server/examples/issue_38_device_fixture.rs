//! Deterministic WebSocket endpoint for the physical #38 device acceptance.

use std::error::Error;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent, validate_uplink_audio};
use protocol::{SAMPLE_RATE_HZ, SAMPLES_PER_FRAME};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::{
    Frame,
    coding::{Data, OpCode},
};
use tokio_tungstenite::{WebSocketStream, accept_async};

type Socket = WebSocketStream<TcpStream>;
type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const OPERATOR_TIMEOUT: Duration = Duration::from_secs(60);
const IDLE_WINDOW: Duration = Duration::from_secs(3);
const DISCONNECT_DURING_TONE: Duration = Duration::from_millis(650);

#[tokio::main]
async fn main() -> Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "0.0.0.0:8080".into());
    let listener = TcpListener::bind(&addr).await?;
    println!("fixture listening on {}", listener.local_addr()?);
    run(listener).await
}

async fn run(listener: TcpListener) -> Result<()> {
    let mut socket = accept(&listener, 1).await?;
    quiet(&mut socket, "Speak without pressing BOOT").await?;
    press(&mut socket, "Hold BOOT, speak, then release").await?;
    send(&mut socket, VoiceEvent::Recording).await?;
    capture(&mut socket).await?;
    confirm_tone(&mut socket, 1, 440.0, 650).await?;
    confirm_tone(&mut socket, 2, 660.0, 850).await?;

    println!("Press BOOT during the next long tone, speak, then release");
    tone(&mut socket, 3, 330.0, 3500).await?;
    expect(&mut socket, DeviceEvent::ButtonDown).await?;
    // Old frames already sent by a server may arrive after a local press.
    send_audio(
        &mut socket,
        DownlinkAudio {
            segment: 3,
            samples: vec![1200; SAMPLES_PER_FRAME],
        },
    )
    .await?;
    send(&mut socket, VoiceEvent::SegmentEnd { segment: 3 }).await?;
    send(
        &mut socket,
        VoiceEvent::Interrupted {
            unconfirmed: vec![3],
        },
    )
    .await?;
    println!("server late Audio and SegmentEnd(3), then Interrupted([3]) and Recording");
    send(&mut socket, VoiceEvent::Recording).await?;
    capture(&mut socket).await?;
    confirm_tone(&mut socket, 4, 880.0, 700).await?;

    press(
        &mut socket,
        "Hold BOOT, speak, then release for the playback disconnect",
    )
    .await?;
    send(&mut socket, VoiceEvent::Recording).await?;
    capture(&mut socket).await?;
    tone(&mut socket, 5, 330.0, 3500).await?;
    if let Ok(message) = timeout(DISCONNECT_DURING_TONE, input(&mut socket)).await {
        return Err(format!(
            "unexpected device input before the playback disconnect: {:?}",
            message?
        )
        .into());
    }
    socket.close(None).await?;
    drop(socket);
    println!("closed connection 1 during segment 5");

    let mut socket = accept(&listener, 2).await?;
    press(
        &mut socket,
        "Hold BOOT and keep holding through the next reconnect",
    )
    .await?;
    send(&mut socket, VoiceEvent::Recording).await?;
    let Message::Binary(bytes) = input(&mut socket).await? else {
        return Err("expected capture before disconnect".into());
    };
    let samples = pcm(&bytes)?;
    println!("received {} samples before disconnect", samples.len());
    socket.close(None).await?;
    drop(socket);
    println!("closed connection 2 during capture");

    let mut socket = accept(&listener, 3).await?;
    quiet(&mut socket, "Keep holding BOOT until the release prompt").await?;
    quiet(
        &mut socket,
        "Release BOOT now and wait for the fresh press prompt",
    )
    .await?;
    press(&mut socket, "Fresh BOOT press, speak, then release").await?;
    send(&mut socket, VoiceEvent::Recording).await?;
    capture(&mut socket).await?;
    confirm_tone(&mut socket, 1, 550.0, 650).await?;
    println!("PASS fixture wire sequence");
    socket.close(None).await?;
    Ok(())
}

async fn accept(listener: &TcpListener, connection: u8) -> Result<Socket> {
    let (tcp, _) = timeout(OPERATOR_TIMEOUT, listener.accept()).await??;
    let socket = timeout(OPERATOR_TIMEOUT, accept_async(tcp)).await??;
    println!("accepted connection {connection}");
    Ok(socket)
}

async fn quiet(socket: &mut Socket, prompt: &str) -> Result<()> {
    println!("{prompt} for {} s", IDLE_WINDOW.as_secs());
    if let Ok(message) = timeout(IDLE_WINDOW, input(socket)).await {
        return Err(format!("unexpected device input in quiet window: {:?}", message?).into());
    }
    println!("quiet window contained no device events or PCM");
    Ok(())
}

async fn press(socket: &mut Socket, prompt: &str) -> Result<()> {
    println!("{prompt}");
    expect(socket, DeviceEvent::ButtonDown).await
}

async fn input(socket: &mut Socket) -> Result<Message> {
    timeout(OPERATOR_TIMEOUT, async {
        while let Some(message) = socket.next().await {
            let message = message?;
            match message {
                Message::Text(_) | Message::Binary(_) => return Ok(message),
                Message::Close(_) => break,
                _ => {}
            }
        }
        Err("device disconnected before the expected event".into())
    })
    .await?
}

async fn expect(socket: &mut Socket, expected: DeviceEvent) -> Result<()> {
    let Message::Text(json) = input(socket).await? else {
        return Err(format!("binary PCM outside capture while expecting {expected:?}").into());
    };
    let actual = DeviceEvent::decode_text(json.as_bytes())?;
    if actual != expected {
        return Err(format!("expected {expected:?}, got {actual:?}").into());
    }
    println!("device {actual:?}");
    Ok(())
}

fn pcm(bytes: &[u8]) -> Result<Vec<i16>> {
    validate_uplink_audio(bytes)?;
    protocol::decode_pcm(bytes)
        .filter(|samples| samples.len() <= SAMPLES_PER_FRAME)
        .ok_or_else(|| format!("invalid binary PCM batch of {} bytes", bytes.len()).into())
}

async fn capture(socket: &mut Socket) -> Result<()> {
    let mut frames = 0;
    let mut samples = 0;
    let mut peak = 0;
    loop {
        match input(socket).await? {
            Message::Binary(bytes) => {
                let mono = pcm(&bytes)?;
                frames += 1;
                samples += mono.len();
                peak = peak.max(mono.into_iter().map(i16::unsigned_abs).max().unwrap_or(0));
            }
            Message::Text(json)
                if DeviceEvent::decode_text(json.as_bytes()).ok()
                    == Some(DeviceEvent::ButtonUp) =>
            {
                if frames == 0 || peak == 0 {
                    return Err("release did not submit any nonzero microphone PCM".into());
                }
                println!("device ButtonUp, {frames} PCM frames, {samples} samples, peak {peak}");
                return Ok(());
            }
            _ => return Err("unexpected control during capture".into()),
        }
    }
}

async fn send(socket: &mut Socket, event: VoiceEvent) -> Result<()> {
    socket.send(Message::text(event.encode_text()?)).await?;
    Ok(())
}

async fn send_audio(socket: &mut Socket, audio: DownlinkAudio) -> Result<()> {
    socket.send(Message::binary(audio.encode()?)).await?;
    Ok(())
}

async fn tone(socket: &mut Socket, segment: u64, hz: f32, millis: u64) -> Result<Instant> {
    let count = (u64::from(SAMPLE_RATE_HZ) * millis / 1000) as usize;
    let start = Instant::now();
    println!("server Audio(segment={segment}, {hz} Hz, {millis} ms)");
    for block in (0..count).step_by(SAMPLES_PER_FRAME) {
        let samples = (block..(block + SAMPLES_PER_FRAME).min(count))
            .map(|sample| {
                let phase = sample as f32 * hz * std::f32::consts::TAU / SAMPLE_RATE_HZ as f32;
                let ramp = sample.min(count - 1 - sample).min(128) as f32 / 128.0;
                (phase.sin() * 3600.0 * ramp) as i16
            })
            .collect();
        let audio = DownlinkAudio { segment, samples };
        if block == 0 {
            let bytes = audio.encode()?;
            // Split inside the segment ID to exercise device reassembly.
            let (first, last) = bytes.split_at(4);
            for (bytes, opcode, fin) in [(first, Data::Binary, false), (last, Data::Continue, true)]
            {
                socket
                    .send(Message::Frame(Frame::message(
                        bytes.to_vec(),
                        OpCode::Data(opcode),
                        fin,
                    )))
                    .await?;
            }
        } else {
            send_audio(socket, audio).await?;
        }
    }
    send(socket, VoiceEvent::SegmentEnd { segment }).await?;
    println!("server SegmentEnd({segment})");
    Ok(start)
}

async fn confirm_tone(socket: &mut Socket, segment: u64, hz: f32, millis: u64) -> Result<()> {
    let start = tone(socket, segment, hz, millis).await?;
    expect(socket, DeviceEvent::PlaybackAck { segment }).await?;
    let elapsed = start.elapsed();
    if elapsed < Duration::from_millis(millis - 30) {
        return Err(format!("segment {segment} ACK arrived after only {elapsed:?}").into());
    }
    println!("segment {segment} ACK elapsed {} ms", elapsed.as_millis());
    send(socket, VoiceEvent::PlaybackConfirmed { segment }).await
}

#[cfg(test)]
#[path = "issue_38_device_fixture/tests.rs"]
mod tests;
