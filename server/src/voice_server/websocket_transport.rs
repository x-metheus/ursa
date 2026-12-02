use std::{future::poll_fn, io, pin::Pin, time::Duration};

use futures::{Sink, SinkExt, StreamExt};
use protocol::voice::{DeviceEvent, MAX_UPLINK_AUDIO_BYTES};
use tokio::{
    net::TcpStream,
    time::{self, Instant},
};
use tokio_tungstenite::{
    WebSocketStream, accept_async_with_config,
    tungstenite::{Error as WebSocketError, Message, protocol::WebSocketConfig},
};

use super::transport::{DeviceTransport, DownlinkFrame, TransportError, UplinkFrame};

const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
// Match the Device's heartbeat interval and allow two probes before giving up
// on a connection that sends neither voice frames nor WebSocket control frames.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct WebSocketTransport {
    socket: WebSocketStream<TcpStream>,
    ping_at: Instant,
    read_idle_at: Instant,
    flush_deadline: Option<Instant>,
}

impl WebSocketTransport {
    pub(super) async fn accept(tcp: TcpStream) -> Option<Self> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_UPLINK_AUDIO_BYTES))
            .max_frame_size(Some(MAX_UPLINK_AUDIO_BYTES));
        let socket = time::timeout(SOCKET_TIMEOUT, accept_async_with_config(tcp, Some(config)))
            .await
            .ok()?
            .ok()?;
        let now = Instant::now();
        Some(Self {
            socket,
            ping_at: now + KEEPALIVE_INTERVAL,
            read_idle_at: now + READ_IDLE_TIMEOUT,
            flush_deadline: None,
        })
    }

    async fn ready_to_write(&mut self) -> Result<Instant, TransportError> {
        let deadline = Instant::now() + SOCKET_TIMEOUT;
        time::timeout_at(
            deadline,
            poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx)),
        )
        .await
        .map_err(|_| TransportError::WriteTimeout)??;
        Ok(deadline)
    }

    fn queue(&mut self, message: Message, deadline: Instant) -> Result<(), TransportError> {
        Pin::new(&mut self.socket).start_send(message)?;
        self.flush_deadline = Some(deadline);
        Ok(())
    }

    async fn flush_pending(&mut self) -> Result<(), TransportError> {
        if let Some(deadline) = self.flush_deadline {
            time::timeout_at(deadline, self.socket.flush())
                .await
                .map_err(|_| TransportError::WriteTimeout)??;
            self.flush_deadline = None;
        }
        Ok(())
    }
}

impl DeviceTransport for WebSocketTransport {
    async fn recv(&mut self) -> Result<Option<UplinkFrame>, TransportError> {
        loop {
            self.flush_pending().await?;
            tokio::select! {
                biased;
                () = time::sleep_until(self.read_idle_at) => return Err(TransportError::ReadIdle),
                () = time::sleep_until(self.ping_at) => {
                    let deadline = self.ready_to_write().await?;
                    self.queue(Message::Ping(Default::default()), deadline)?;
                    self.ping_at = Instant::now() + KEEPALIVE_INTERVAL;
                }
                message = self.socket.next() => {
                    let Some(message) = message.transpose()? else {
                        return Ok(None);
                    };
                    let now = Instant::now();
                    self.read_idle_at = now + READ_IDLE_TIMEOUT;
                    self.ping_at = now + KEEPALIVE_INTERVAL;
                    match message {
                        Message::Text(text) => {
                            if let Ok(event) = DeviceEvent::decode_text(text.as_bytes()) {
                                return Ok(Some(UplinkFrame::Control(event)));
                            }
                        }
                        Message::Binary(pcm) => return Ok(Some(UplinkFrame::Audio(pcm.into()))),
                        // Tungstenite queues the matching Pong. Flush it even when
                        // the session has no other downlink or uplink traffic.
                        Message::Ping(_) => self.flush_deadline = Some(now + SOCKET_TIMEOUT),
                        Message::Close(_) => return Ok(None),
                        Message::Pong(_) | Message::Frame(_) => {}
                    }
                }
            }
        }
    }

    async fn send(&mut self, frame: &mut Option<DownlinkFrame>) -> Result<(), TransportError> {
        self.flush_pending().await?;
        if let Some(outbound) = frame.as_ref() {
            let message = match outbound {
                DownlinkFrame::Control(event) => event
                    .encode_text()
                    .map(|text| Message::Text(text.into()))
                    .map_err(|error| TransportError::Encode(Box::new(error)))?,
                DownlinkFrame::Audio(audio) => audio
                    .encode()
                    .map(|pcm| Message::Binary(pcm.into()))
                    .map_err(|error| TransportError::Encode(Box::new(error)))?,
            };
            let deadline = self.ready_to_write().await?;
            self.queue(message, deadline)?;
            *frame = None;
        }
        self.flush_pending().await
    }

    async fn close(mut self) -> Result<(), TransportError> {
        self.flush_pending().await?;
        match time::timeout(SOCKET_TIMEOUT, SinkExt::close(&mut self.socket))
            .await
            .map_err(|_| TransportError::WriteTimeout)?
        {
            Ok(()) | Err(WebSocketError::ConnectionClosed | WebSocketError::AlreadyClosed) => {
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }
}

impl From<WebSocketError> for TransportError {
    fn from(error: WebSocketError) -> Self {
        match error {
            WebSocketError::Io(error) => error.into(),
            error => io::Error::other(error).into(),
        }
    }
}
