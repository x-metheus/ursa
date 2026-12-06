use protocol::voice::TurnEpoch;
use tokio::{
    sync::{mpsc, watch},
    time::{self, Instant},
};

use super::transport::{
    DeviceTransport, DownlinkFrame, TransportError, UplinkEvent, UplinkFrame, WriteQueue,
};

pub(super) struct MemoryTransport {
    correlation_id: uuid::Uuid,
    uplink: mpsc::Receiver<UplinkFrame>,
    downlink: mpsc::Sender<DownlinkFrame>,
    paused: watch::Receiver<bool>,
    queue: WriteQueue<DownlinkFrame>,
}

pub(super) struct MemoryDevice {
    uplink: mpsc::Sender<UplinkFrame>,
    downlink: mpsc::Receiver<DownlinkFrame>,
    paused: watch::Sender<bool>,
}

pub(super) fn pair(
    uplink_capacity: usize,
    downlink_capacity: usize,
) -> (MemoryTransport, MemoryDevice) {
    let (uplink_tx, uplink_rx) = mpsc::channel(uplink_capacity);
    let (downlink_tx, downlink_rx) = mpsc::channel(downlink_capacity);
    let (pause_tx, pause_rx) = watch::channel(false);
    (
        MemoryTransport {
            correlation_id: uuid::Uuid::new_v4(),
            uplink: uplink_rx,
            downlink: downlink_tx,
            paused: pause_rx,
            queue: WriteQueue::new(),
        },
        MemoryDevice {
            uplink: uplink_tx,
            downlink: downlink_rx,
            paused: pause_tx,
        },
    )
}

impl MemoryDevice {
    pub(super) async fn send(&self, frame: UplinkFrame) {
        self.uplink.send(frame).await.expect("session is connected");
    }

    pub(super) async fn recv(&mut self) -> Option<DownlinkFrame> {
        self.downlink.recv().await
    }

    pub(super) fn try_recv(&mut self) -> Result<DownlinkFrame, mpsc::error::TryRecvError> {
        self.downlink.try_recv()
    }

    /// Stop accepting frames so pending writes stay in the transport queue.
    pub(super) fn pause_writes(&self) {
        self.paused.send_replace(true);
    }

    pub(super) fn resume_writes(&self) {
        self.paused.send_replace(false);
    }
}

impl DeviceTransport for MemoryTransport {
    fn correlation_id(&self) -> uuid::Uuid {
        self.correlation_id
    }

    async fn recv(&mut self) -> Result<Option<UplinkEvent>, TransportError> {
        loop {
            let paused = *self.paused.borrow_and_update();
            let pacing = self.queue.ready_at().filter(|&at| at > Instant::now());
            tokio::select! {
                biased;
                change = self.paused.changed() => {
                    if change.is_err() {
                        return Ok(None);
                    }
                }
                permit = self.downlink.reserve(), if !paused && pacing.is_none() && !self.queue.is_empty() => {
                    let Ok(permit) = permit else { return Ok(None) };
                    let (frame, class) = self.queue.pop().expect("queued frame");
                    permit.send(frame);
                    return Ok(Some(match class.completion() {
                        Some(write) => {
                            self.queue.written(write, Instant::now());
                            UplinkEvent::Written(write)
                        }
                        None => UplinkEvent::Writable,
                    }));
                }
                uplink = self.uplink.recv() => return Ok(uplink.map(UplinkEvent::Frame)),
                () = time::sleep_until(pacing.unwrap_or_else(Instant::now)), if !paused && pacing.is_some() => {},
            }
        }
    }

    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError> {
        let class = frame.write_class();
        self.queue.push(frame, class)
    }

    fn playback_room(&self) -> bool {
        self.queue.playback_room()
    }

    fn discard_queued_playback(&mut self, epoch: TurnEpoch) {
        self.queue.discard_playback(epoch);
    }

    async fn close(self) -> Result<(), TransportError> {
        Ok(())
    }
}
