//! Platform-agnostic 会话 loop.
//!
//! Uplink frames leave as soon as a microphone frame is ready. Downlink PCM is
//! queued for playback. A clear message drops that queue before the next frame.

use std::io;

use crate::platform::{Capture, Inbound, Playback, Socket};

pub async fn run<C, P, S>(mut capture: C, mut playback: P, mut socket: S) -> io::Result<()>
where
    C: Capture,
    P: Playback,
    S: Socket,
{
    loop {
        tokio::select! {
            biased;
            incoming = socket.recv() => {
                match incoming? {
                    Inbound::Pcm(pcm) => playback.enqueue(&pcm),
                    Inbound::Clear => playback.clear(),
                    Inbound::Closed => return Ok(()),
                }
            }
            captured = capture.next_frame() => {
                match captured? {
                    Some(frame) => socket.send_pcm(&frame).await?,
                    None => return Ok(()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use super::*;

    struct ScriptCapture {
        frames: VecDeque<Vec<i16>>,
    }

    impl Capture for ScriptCapture {
        async fn next_frame(&mut self) -> io::Result<Option<Vec<i16>>> {
            if let Some(frame) = self.frames.pop_front() {
                return Ok(Some(frame));
            }
            std::future::pending().await
        }
    }

    struct MemoryPlayback {
        queued: Arc<Mutex<Vec<i16>>>,
    }

    impl Playback for MemoryPlayback {
        fn enqueue(&mut self, pcm: &[i16]) {
            self.queued.lock().expect("playback").extend_from_slice(pcm);
        }

        fn clear(&mut self) {
            self.queued.lock().expect("playback").clear();
        }
    }

    struct ScriptSocket {
        sent: Arc<Mutex<Vec<Vec<i16>>>>,
        inbound: VecDeque<Inbound>,
        /// Downlink starts after the first uplink frame, so the loop has something to clear.
        open: bool,
    }

    impl Socket for ScriptSocket {
        async fn send_pcm(&mut self, pcm: &[i16]) -> io::Result<()> {
            self.sent.lock().expect("sent").push(pcm.to_vec());
            self.open = true;
            Ok(())
        }

        async fn recv(&mut self) -> io::Result<Inbound> {
            loop {
                if self.open
                    && let Some(inbound) = self.inbound.pop_front()
                {
                    return Ok(inbound);
                }
                tokio::task::yield_now().await;
            }
        }
    }

    #[tokio::test]
    async fn clear_drops_playback_queued_from_the_socket() {
        let queued = Arc::new(Mutex::new(Vec::new()));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let capture = ScriptCapture {
            frames: VecDeque::from([vec![7i16; protocol::SAMPLES_PER_FRAME]]),
        };
        let playback = MemoryPlayback {
            queued: Arc::clone(&queued),
        };
        let socket = ScriptSocket {
            sent: Arc::clone(&sent),
            inbound: VecDeque::from([Inbound::Pcm(vec![9, 8, 7]), Inbound::Clear, Inbound::Closed]),
            open: false,
        };
        run(capture, playback, socket).await.expect("session");
        assert_eq!(sent.lock().expect("sent").len(), 1);
        assert_eq!(
            sent.lock().expect("sent")[0].len(),
            protocol::SAMPLES_PER_FRAME
        );
        assert!(
            queued.lock().expect("playback").is_empty(),
            "clear should drop playback that has not been played"
        );
    }
}
