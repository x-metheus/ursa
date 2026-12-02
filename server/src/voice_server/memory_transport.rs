use std::io;

use tokio::sync::{mpsc, watch};

use super::transport::{DeviceTransport, DownlinkFrame, TransportError, UplinkFrame};

pub(super) struct MemoryTransport {
    uplink: mpsc::Receiver<UplinkFrame>,
    downlink: mpsc::Sender<DownlinkFrame>,
    paused: watch::Receiver<bool>,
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

    pub(super) fn pause_writes(&self) {
        self.paused.send_replace(true);
    }

    pub(super) fn resume_writes(&self) {
        self.paused.send_replace(false);
    }
}

impl DeviceTransport for MemoryTransport {
    async fn recv(&mut self) -> Result<Option<UplinkFrame>, TransportError> {
        Ok(self.uplink.recv().await)
    }

    async fn send(&mut self, frame: &mut Option<DownlinkFrame>) -> Result<(), TransportError> {
        if frame.is_none() {
            return Ok(());
        }
        let permit = self.downlink.reserve().await.map_err(|_| disconnected())?;
        // Hold the watch guard through the enqueue so a concurrent pause and
        // frame acceptance take effect in a well-defined order.
        let resumed = self
            .paused
            .wait_for(|paused| !*paused)
            .await
            .map_err(|_| disconnected())?;
        if let Some(frame) = frame.take() {
            permit.send(frame);
        }
        drop(resumed);
        Ok(())
    }

    async fn close(self) -> Result<(), TransportError> {
        Ok(())
    }
}

fn disconnected() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "memory device disconnected")
}
