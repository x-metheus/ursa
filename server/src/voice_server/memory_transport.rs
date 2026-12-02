use std::collections::VecDeque;

use tokio::sync::{mpsc, watch};

use super::transport::{
    DeviceTransport, DownlinkFrame, TransportError, UplinkEvent, UplinkFrame, WRITE_QUEUE_FRAMES,
};

pub(super) struct MemoryTransport {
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
    async fn recv(&mut self) -> Result<Option<UplinkEvent>, TransportError> {
        let mut paused = *self.paused.borrow();
        let mut watch_pause = true;
        loop {
            if !paused {
                let mut delivered = false;
                while let Some(frame) = self.queue.pop_front() {
                    match self.downlink.try_send(frame) {
                        Ok(()) => delivered = true,
                        Err(mpsc::error::TrySendError::Full(frame)) => {
                            self.queue.push_front(frame);
                            break;
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => return Ok(None),
                    }
                }
                if delivered {
                    return Ok(Some(UplinkEvent::Writable));
                }
            }
            let mut pause_changed = false;
            tokio::select! {
                biased;
                change = self.paused.changed(), if watch_pause => match change {
                    Ok(()) => pause_changed = true,
                    Err(_) => watch_pause = false,
                },
                permit = self.downlink.reserve(), if !paused && !self.queue.is_empty() => {
                    match permit {
                        Ok(permit) => {
                            permit.send(self.queue.pop_front().expect("queued frame"));
                            return Ok(Some(UplinkEvent::Writable));
                        }
                        Err(_) => return Ok(None),
                    }
                }
                uplink = self.uplink.recv() => return Ok(uplink.map(UplinkEvent::Frame)),
            }
            if pause_changed {
                paused = *self.paused.borrow();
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

    fn discard_queued_audio(&mut self) {
        self.queue.retain(|frame| !frame.is_audio());
    }

    async fn close(self) -> Result<(), TransportError> {
        Ok(())
    }
}
