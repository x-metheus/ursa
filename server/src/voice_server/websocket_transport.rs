use std::{collections::VecDeque, future::poll_fn, io, pin::Pin, time::Duration};

use futures::{FutureExt, Sink, SinkExt, StreamExt};
use protocol::voice::{CONNECTION_ID_HEADER, DeviceEvent, MAX_UPLINK_AUDIO_BYTES};
use tokio::{
    net::TcpStream,
    time::{self, Instant},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        Error as WebSocketError, Message,
        handshake::server::{Request, Response},
        protocol::WebSocketConfig,
    },
};

use super::transport::{
    DeviceTransport, DownlinkFrame, TransportError, UplinkEvent, UplinkFrame, WRITE_QUEUE_FRAMES,
};

const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum time to flush staged writes before giving the uplink a poll.
const FLUSH_SLICE: Duration = Duration::from_millis(100);
// Match the Device's heartbeat interval and allow two probes before giving up
// on a connection that sends neither voice frames nor WebSocket control frames.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct WebSocketTransport {
    socket: WebSocketStream<TcpStream>,
    correlation_id: Option<uuid::Uuid>,
    ping_at: Instant,
    read_idle_at: Instant,
    flush_deadline: Option<Instant>,
    queue: VecDeque<Message>,
}

impl WebSocketTransport {
    pub(super) async fn accept(tcp: TcpStream) -> Option<Self> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_UPLINK_AUDIO_BYTES))
            .max_frame_size(Some(MAX_UPLINK_AUDIO_BYTES));
        let mut correlation_id = None;
        #[allow(
            clippy::result_large_err,
            reason = "Tungstenite fixes the error type for upgrade callbacks"
        )]
        let capture_id = |request: &Request, response: Response| {
            correlation_id = request
                .headers()
                .get(CONNECTION_ID_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| uuid::Uuid::parse_str(value).ok())
                .filter(|id| id.get_version() == Some(uuid::Version::Random));
            Ok(response)
        };
        let socket = time::timeout(
            SOCKET_TIMEOUT,
            accept_hdr_async_with_config(tcp, capture_id, Some(config)),
        )
        .await
        .ok()?
        .ok()?;
        let now = Instant::now();
        Some(Self {
            socket,
            correlation_id,
            ping_at: now + KEEPALIVE_INTERVAL,
            read_idle_at: now + READ_IDLE_TIMEOUT,
            flush_deadline: None,
            queue: VecDeque::new(),
        })
    }

    /// Stage a frame in the ready sink, preserving the budget of any pending flush.
    fn stage(&mut self, message: Message) -> Result<(), TransportError> {
        Pin::new(&mut self.socket).start_send(message)?;
        self.flush_deadline
            .get_or_insert_with(|| Instant::now() + SOCKET_TIMEOUT);
        Ok(())
    }

    /// Give the socket queued frames until accepting the next frame would block.
    fn drain_queue(&mut self) -> Result<bool, TransportError> {
        let mut wrote = false;
        while let Some(message) = self.queue.pop_front() {
            let ready = poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx)).now_or_never();
            let Some(ready) = ready else {
                // The sink cannot take another frame yet. Its buffer only holds
                // staged writes, so the flush budget now bounds the wait.
                self.flush_deadline
                    .get_or_insert_with(|| Instant::now() + SOCKET_TIMEOUT);
                self.queue.push_front(message);
                break;
            };
            ready?;
            self.stage(message)?;
            wrote = true;
        }
        Ok(wrote)
    }

    /// Flush for one slice, keeping the original deadline if the socket still stalls.
    async fn flush_pending(&mut self) -> Result<(), TransportError> {
        let Some(deadline) = self.flush_deadline else {
            return Ok(());
        };
        let slice = (Instant::now() + FLUSH_SLICE).min(deadline);
        match time::timeout_at(slice, self.socket.flush()).await {
            Ok(result) => {
                result?;
                self.flush_deadline = None;
            }
            Err(_) if Instant::now() >= deadline => return Err(TransportError::WriteTimeout),
            Err(_) => {}
        }
        Ok(())
    }
}

impl DeviceTransport for WebSocketTransport {
    fn correlation_id(&self) -> Option<uuid::Uuid> {
        self.correlation_id
    }

    async fn recv(&mut self) -> Result<Option<UplinkEvent>, TransportError> {
        let mut writable = false;
        loop {
            writable |= self.drain_queue()?;
            self.flush_pending().await?;
            if writable && self.flush_deadline.is_none() {
                return Ok(Some(UplinkEvent::Writable));
            }
            let now = Instant::now();
            // Never retry immediately: a stalled sink would spin the loop instead
            // of letting the uplink win.
            let retry_at = self.flush_deadline.map_or(now + FLUSH_SLICE, |deadline| {
                deadline.min(now + FLUSH_SLICE)
            });
            tokio::select! {
                biased;
                () = time::sleep_until(self.read_idle_at) => return Err(TransportError::ReadIdle),
                () = time::sleep_until(self.ping_at), if self.flush_deadline.is_none() => {
                    self.stage(Message::Ping(Default::default()))?;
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
                                return Ok(Some(UplinkEvent::Frame(UplinkFrame::Control(event))));
                            }
                        }
                        Message::Binary(pcm) => return Ok(Some(UplinkEvent::Frame(UplinkFrame::Audio(pcm.into())))),
                        // Tungstenite queues the matching Pong. Flush it even when
                        // the session has no other downlink or uplink traffic.
                        Message::Ping(_) => {
                            self.flush_deadline.get_or_insert(now + SOCKET_TIMEOUT);
                        }
                        Message::Close(_) => return Ok(None),
                        Message::Pong(_) | Message::Frame(_) => {}
                    }
                }
                // Let reads win while writes are stalled, but keep retrying the flush
                // even on a silent connection so its deadline can still expire.
                () = std::future::ready(()), if writable => return Ok(Some(UplinkEvent::Writable)),
                () = time::sleep_until(retry_at), if self.flush_deadline.is_some() || !self.queue.is_empty() => {}
            }
        }
    }

    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError> {
        if self.write_room() == 0 {
            return Err(TransportError::Overflow);
        }
        let message = match frame {
            DownlinkFrame::Control(event) => event
                .encode_text()
                .map(|text| Message::Text(text.into()))
                .map_err(|error| TransportError::Encode(Box::new(error)))?,
            DownlinkFrame::Audio(audio) => audio
                .encode()
                .map(|pcm| Message::Binary(pcm.into()))
                .map_err(|error| TransportError::Encode(Box::new(error)))?,
        };
        self.queue.push_back(message);
        Ok(())
    }

    fn write_room(&self) -> usize {
        WRITE_QUEUE_FRAMES - self.queue.len()
    }

    fn discard_queued_audio(&mut self) {
        self.queue
            .retain(|message| !matches!(message, Message::Binary(_)));
    }

    async fn close(mut self) -> Result<(), TransportError> {
        let _ = self.drain_queue();
        self.flush_pending().await?;
        let deadline = self
            .flush_deadline
            .unwrap_or_else(|| Instant::now() + SOCKET_TIMEOUT);
        match time::timeout_at(deadline, SinkExt::close(&mut self.socket))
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
