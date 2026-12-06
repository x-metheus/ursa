use std::collections::VecDeque;

use tokio::sync::{mpsc, watch};

use super::transport::{
    DeviceTransport, DownlinkFrame, TransportError, UplinkEvent, UplinkFrame, WRITE_QUEUE_FRAMES,
};

pub(super) struct MemoryTransport {
    correlation_id: uuid::Uuid,
    uplink: mpsc::Receiver<UplinkFrame>,
    downlink: mpsc::Sender<DownlinkFrame>,
    paused: watch::Receiver<bool>,
    queue: VecDeque<DownlinkFrame>,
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
            queue: VecDeque::new(),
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
            tokio::select! {
                biased;
                change = self.paused.changed() => {
                    if change.is_err() {
                        return Ok(None);
                    }
                }
                permit = self.downlink.reserve(), if !paused && !self.queue.is_empty() => {
                    let Ok(permit) = permit else { return Ok(None) };
                    let frame = self.queue.pop_front().expect("queued frame");
                    let event = frame.playback_write().map_or(UplinkEvent::Writable, UplinkEvent::Written);
                    permit.send(frame);
                    return Ok(Some(event));
                }
                uplink = self.uplink.recv() => return Ok(uplink.map(UplinkEvent::Frame)),
            }
        }
    }

    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError> {
        if self.write_room() == 0 {
            return Err(TransportError::Overflow);
        }
        self.queue.push_back(frame);
        Ok(())
    }

    fn write_room(&self) -> usize {
        WRITE_QUEUE_FRAMES - self.queue.len()
    }

    fn discard_queued_playback(&mut self) {
        self.queue.retain(|frame| frame.playback_write().is_none());
    }

    async fn close(self) -> Result<(), TransportError> {
        Ok(())
    }
}
