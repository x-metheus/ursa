//! Platform-agnostic 会话 loop.
//!
//! Uplink frames leave as soon as a microphone frame is ready. Downlink PCM is
//! queued for playback. A clear message drops that queue before the next frame.
//! `segment_end` and final `audio_end` request acknowledgement at their PCM
//! endpoints. The platform confirms each once its audio actually left the output.
//!
//! A host 连接 never outlives this loop (the process exits when the socket drops),
//! so an ack cannot carry over into a new 连接, where 服务端 numbering restarts.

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
                    Inbound::SegmentEnd(id) | Inbound::AudioEnd(id) => playback.mark_end(id),
                    Inbound::Closed => return Ok(()),
                }
            }
            captured = capture.next_frame() => {
                match captured? {
                    Some(frame) => socket.send_pcm(&frame).await?,
                    None => break,
                }
            }
        }
        // 处理完这一条下行再回确认, 所以同一轮里先到的 clear 已经作废了待确认编号。
        // 采集每 20 ms 就绪一次, 排空确认因此在下一帧内送出, 不需要计时器。
        while let Some(id) = playback.poll_played() {
            socket.send_played(id).await?;
        }
    }
    // 采集结束时把已经放完的确认送完, 再收摊。
    while let Some(id) = playback.poll_played() {
        socket.send_played(id).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;

    struct ScriptCapture {
        frames: VecDeque<Vec<i16>>,
        ticks: Arc<AtomicUsize>,
        drained: Arc<AtomicBool>,
        /// 第几帧之后假装输出缓冲已经放完。
        drain_at: usize,
    }

    impl Capture for ScriptCapture {
        async fn next_frame(&mut self) -> io::Result<Option<Vec<i16>>> {
            let tick = self.ticks.fetch_add(1, Ordering::SeqCst) + 1;
            if tick >= self.drain_at {
                self.drained.store(true, Ordering::SeqCst);
            }
            match self.frames.pop_front() {
                Some(frame) => Ok(Some(frame)),
                None => Ok(None),
            }
        }
    }

    struct MemoryPlayback {
        queued: Arc<Mutex<Vec<i16>>>,
        drained: Arc<AtomicBool>,
        pending: VecDeque<u64>,
        ready: VecDeque<u64>,
    }

    impl Playback for MemoryPlayback {
        fn enqueue(&mut self, pcm: &[i16]) {
            self.queued.lock().expect("playback").extend_from_slice(pcm);
        }

        fn clear(&mut self) {
            self.queued.lock().expect("playback").clear();
            // clear 作废这条应答的播完确认, 包括已放完但还没上行的.
            self.pending.clear();
            self.ready.clear();
        }

        fn mark_end(&mut self, id: u64) {
            self.pending.push_back(id);
        }

        fn poll_played(&mut self) -> Option<u64> {
            // 有排队音频就等输出放完; 零音频的应答不受这条限制.
            let mut queued = self.queued.lock().expect("playback");
            if !queued.is_empty() {
                if !self.drained.load(Ordering::SeqCst) {
                    return None;
                }
                queued.clear();
            }
            drop(queued);
            self.ready.append(&mut self.pending);
            self.ready.pop_front()
        }
    }

    struct ScriptSocket {
        sent: Arc<Mutex<Vec<Vec<i16>>>>,
        played: Arc<Mutex<Vec<String>>>,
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

        async fn send_played(&mut self, id: u64) -> io::Result<()> {
            self.played
                .lock()
                .expect("played")
                .push(protocol::played_text(id));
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

    /// One session run with a scripted capture, playback drain moment, and socket.
    async fn script(
        inbound: Vec<Inbound>,
        drain_at: usize,
        frames: usize,
    ) -> (
        Arc<Mutex<Vec<i16>>>,
        Arc<Mutex<Vec<String>>>,
        Arc<Mutex<Vec<Vec<i16>>>>,
    ) {
        let queued = Arc::new(Mutex::new(Vec::new()));
        let played = Arc::new(Mutex::new(Vec::new()));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let drained = Arc::new(AtomicBool::new(false));
        let capture = ScriptCapture {
            frames: VecDeque::from(
                std::iter::repeat_with(|| vec![7i16; protocol::SAMPLES_PER_FRAME])
                    .take(frames)
                    .collect::<Vec<_>>(),
            ),
            ticks: Arc::new(AtomicUsize::new(0)),
            drained: Arc::clone(&drained),
            drain_at,
        };
        let playback = MemoryPlayback {
            queued: Arc::clone(&queued),
            drained,
            pending: VecDeque::new(),
            ready: VecDeque::new(),
        };
        let socket = ScriptSocket {
            sent: Arc::clone(&sent),
            played: Arc::clone(&played),
            inbound: VecDeque::from(inbound),
            open: false,
        };
        run(capture, playback, socket).await.expect("session");
        (queued, played, sent)
    }

    #[tokio::test]
    async fn clear_drops_playback_queued_from_the_socket() {
        let (queued, _, sent) = script(
            vec![Inbound::Pcm(vec![9, 8, 7]), Inbound::Clear, Inbound::Closed],
            // 输出一直没放完, 所以 clear 之前那点音频仍算"没播".
            usize::MAX,
            1,
        )
        .await;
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

    #[tokio::test]
    async fn audio_end_is_not_acknowledged_before_the_audio_drains() {
        let (_, played, sent) = script(
            vec![Inbound::Pcm(vec![1, 2, 3]), Inbound::AudioEnd(1)],
            // 输出缓冲一直没有放完: 采集跑完就结束, 期间不得确认.
            usize::MAX,
            8,
        )
        .await;
        assert_eq!(
            sent.lock().expect("sent").len(),
            8,
            "等待播完时采集照常上行"
        );
        assert!(
            played.lock().expect("played").is_empty(),
            "欠载/未放完时不得提前确认播完"
        );
    }

    #[tokio::test]
    async fn drained_audio_end_is_acknowledged_with_its_own_id() {
        let (_, played, _) = script(
            vec![Inbound::Pcm(vec![1, 2, 3]), Inbound::AudioEnd(6)],
            3,
            8,
        )
        .await;
        assert_eq!(
            *played.lock().expect("played"),
            vec![protocol::played_text(6)]
        );
    }

    #[tokio::test]
    async fn zero_pcm_audio_end_is_acknowledged_at_once() {
        let (_, played, _) = script(vec![Inbound::AudioEnd(9)], 1, 4).await;
        assert_eq!(
            *played.lock().expect("played"),
            vec![protocol::played_text(9)]
        );
    }

    #[tokio::test]
    async fn segment_and_final_barriers_preserve_ids_and_keep_capture_running() {
        let (_, played, sent) = script(
            vec![
                Inbound::Pcm(vec![1, 2, 3]),
                Inbound::SegmentEnd(10),
                Inbound::AudioEnd(11),
            ],
            3,
            8,
        )
        .await;
        assert_eq!(
            *played.lock().expect("played"),
            vec![protocol::played_text(10), protocol::played_text(11)]
        );
        assert_eq!(sent.lock().expect("sent").len(), 8);
    }

    #[tokio::test]
    async fn clear_discards_the_pending_acknowledgement() {
        let (_, played, _) = script(
            vec![
                Inbound::Pcm(vec![1, 2, 3]),
                Inbound::AudioEnd(2),
                Inbound::Clear,
            ],
            // 结束标记和 clear 都先到, 输出在 clear 之后才放完: 这时也不得确认.
            8,
            8,
        )
        .await;
        assert!(
            played.lock().expect("played").is_empty(),
            "被打断的应答不得确认播完"
        );
    }
}
