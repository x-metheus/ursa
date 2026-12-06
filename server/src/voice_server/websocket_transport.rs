use std::{
    future::poll_fn,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use futures::{Sink, SinkExt, Stream};
use protocol::voice::{CONNECTION_ID_HEADER, DeviceEvent, TurnEpoch};
use tokio::{
    io::{AsyncRead, AsyncWrite},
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
    DeviceTransport, DownlinkFrame, PlaybackWrite, TransportError, UplinkEvent, UplinkFrame,
    WriteQueue,
};

const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
// Bound both control messages and malformed binary messages. The shared audio
// decoder applies the tighter PCM limit and can fail the matching turn.
const MAX_MESSAGE_BYTES: usize = 64 * 1024;
// Match the Device's heartbeat interval and allow two probes before giving up
// on a connection that sends neither voice frames nor WebSocket control frames.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct WebSocketTransport<Socket = TcpStream> {
    socket: WebSocketStream<Socket>,
    correlation_id: uuid::Uuid,
    ping_at: Instant,
    read_idle_at: Instant,
    flush_deadline: Option<Instant>,
    writing: Option<PlaybackWrite>,
    queue: WriteQueue<Message>,
    received: Option<(Result<Message, WebSocketError>, Instant)>,
    write_error: Option<TransportError>,
}

enum SocketEvent {
    Written(Option<PlaybackWrite>),
    Message(Option<Message>),
}

impl<Socket: AsyncRead + AsyncWrite + Unpin> WebSocketTransport<Socket> {
    pub(super) async fn accept(tcp: Socket) -> Option<Self> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let mut correlation_id = None;
        #[allow(
            clippy::result_large_err,
            reason = "Tungstenite fixes the error type for upgrade callbacks"
        )]
        let capture_id = |request: &Request, response: Response| {
            let headers = request.headers().get_all(CONNECTION_ID_HEADER);
            let mut values = headers.iter();
            correlation_id = values
                .next()
                .filter(|_| values.next().is_none())
                .and_then(|value| value.to_str().ok())
                .and_then(|value| uuid::Uuid::parse_str(value).ok())
                .filter(|id| !id.is_nil());
            if correlation_id.is_none() {
                return Err(Response::builder()
                    .status(400)
                    .body(Some(format!(
                        "expected one nonempty UUID in {CONNECTION_ID_HEADER}"
                    )))
                    .expect("valid upgrade error response"));
            }
            Ok(response)
        };
        let socket = time::timeout(
            SOCKET_TIMEOUT,
            accept_hdr_async_with_config(tcp, capture_id, Some(config)),
        )
        .await
        .ok()?
        .ok()?;
        Some(Self::new(socket, correlation_id?))
    }

    fn new(socket: WebSocketStream<Socket>, correlation_id: uuid::Uuid) -> Self {
        let now = Instant::now();
        Self {
            socket,
            correlation_id,
            ping_at: now + KEEPALIVE_INTERVAL,
            read_idle_at: now + READ_IDLE_TIMEOUT,
            flush_deadline: None,
            writing: None,
            queue: WriteQueue::new(),
            received: None,
            write_error: None,
        }
    }

    /// Stage one frame. A partially written WebSocket message must finish
    /// before the next frame can be written.
    fn stage(&mut self, message: Message) -> Result<(), TransportError> {
        Pin::new(&mut self.socket).start_send(message)?;
        self.flush_deadline = Some(Instant::now() + SOCKET_TIMEOUT);
        Ok(())
    }

    fn poll_write(&mut self, cx: &mut Context<'_>) -> Poll<Result<SocketEvent, TransportError>> {
        if self.flush_deadline.is_none() {
            return Poll::Pending;
        }
        ready!(Pin::new(&mut self.socket).poll_flush(cx))?;
        self.flush_deadline = None;
        Poll::Ready(Ok(SocketEvent::Written(self.writing.take())))
    }

    fn poll_socket(&mut self, cx: &mut Context<'_>) -> Poll<Result<SocketEvent, TransportError>> {
        if let Some((message, _)) = self.received.take() {
            return Poll::Ready(Ok(SocketEvent::Message(Some(message?))));
        }
        let initial_write = match self.poll_write(cx) {
            Poll::Ready(Ok(event)) => return Poll::Ready(Ok(event)),
            write => write,
        };

        let message = Pin::new(&mut self.socket).poll_next(cx);
        let received_at = Instant::now();
        if let (
            Poll::Pending,
            Some(PlaybackWrite::SegmentEnd { epoch, segment }),
            Poll::Ready(Some(Ok(message))),
        ) = (&initial_write, self.writing, &message)
            && playback_ack(message) == Some(DeviceEvent::PlaybackAck { epoch, segment })
        {
            // The matching end is still in flight. This ACK must reach the session
            // before any completion discovered by retrying the flush below.
            return Poll::Ready(Ok(SocketEvent::Message(Some(message.clone()))));
        }
        // Tungstenite can also flush while reading. Preserve completed writes before
        // later reads, and let already received events settle before a failed flush.
        let write = match initial_write {
            Poll::Pending => self.poll_write(cx),
            completed => completed,
        };
        match (write, message) {
            (Poll::Ready(Err(error)), Poll::Ready(Some(Ok(message)))) => {
                self.write_error = Some(error);
                Poll::Ready(Ok(SocketEvent::Message(Some(message))))
            }
            (Poll::Ready(result), message) => {
                if let Poll::Ready(Some(message)) = message {
                    self.received = Some((message, received_at));
                }
                Poll::Ready(result)
            }
            (Poll::Pending, message) => {
                Poll::Ready(Ok(SocketEvent::Message(ready!(message).transpose()?)))
            }
        }
    }
}

fn playback_ack(message: &Message) -> Option<DeviceEvent> {
    let Message::Text(text) = message else {
        return None;
    };
    match DeviceEvent::decode_text(text.as_bytes()).ok()? {
        event @ DeviceEvent::PlaybackAck { .. } => Some(event),
        _ => None,
    }
}

impl<Socket: AsyncRead + AsyncWrite + Unpin + Send> DeviceTransport for WebSocketTransport<Socket> {
    fn correlation_id(&self) -> uuid::Uuid {
        self.correlation_id
    }

    async fn recv(&mut self) -> Result<Option<UplinkEvent>, TransportError> {
        loop {
            if let Some(error) = self.write_error.take() {
                return Err(error);
            }
            let pacing = self.queue.ready_at().filter(|&at| at > Instant::now());
            if self.received.is_none()
                && self.flush_deadline.is_none()
                && pacing.is_none()
                && let Some((message, class)) = self.queue.pop()
            {
                // start_send can fail after sending part of the frame.
                self.writing = class.completion();
                self.stage(message)?;
            }
            let ping_at = self.ping_at;
            let read_idle_at = self.read_idle_at;
            let flush_deadline = self.flush_deadline;
            let event = tokio::select! {
                biased;
                () = time::sleep_until(read_idle_at) => return Err(TransportError::ReadIdle),
                () = time::sleep_until(flush_deadline.unwrap_or(read_idle_at)), if flush_deadline.is_some() => {
                    return Err(TransportError::WriteTimeout);
                }
                () = time::sleep_until(ping_at), if flush_deadline.is_none() => {
                    self.stage(Message::Ping(Default::default()))?;
                    self.ping_at = Instant::now() + KEEPALIVE_INTERVAL;
                    continue;
                }
                event = poll_fn(|cx| self.poll_socket(cx)) => event?,
                () = time::sleep_until(pacing.unwrap_or(read_idle_at)), if pacing.is_some() && flush_deadline.is_none() => continue,
            };
            let message = match event {
                SocketEvent::Written(Some(write)) => {
                    self.queue.written(write, Instant::now());
                    return Ok(Some(UplinkEvent::Written(write)));
                }
                SocketEvent::Written(None) => return Ok(Some(UplinkEvent::Writable)),
                SocketEvent::Message(None) => return Ok(None),
                SocketEvent::Message(Some(message)) => message,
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
                Message::Binary(pcm) => {
                    return Ok(Some(UplinkEvent::Frame(UplinkFrame::Audio(pcm.into()))));
                }
                // Tungstenite queues the matching Pong. Flush it even when
                // the session has no other downlink or uplink traffic.
                Message::Ping(_) => {
                    self.flush_deadline.get_or_insert(now + SOCKET_TIMEOUT);
                }
                Message::Close(_) => return Ok(None),
                Message::Pong(_) | Message::Frame(_) => {}
            }
        }
    }

    fn take_buffered_ack(&mut self) -> Option<(DeviceEvent, Instant)> {
        let (message, at) = self.received.as_ref()?;
        let ack = playback_ack(message.as_ref().ok()?)?;
        let at = *at;
        self.received = None;
        self.read_idle_at = at + READ_IDLE_TIMEOUT;
        self.ping_at = at + KEEPALIVE_INTERVAL;
        Some((ack, at))
    }

    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError> {
        let class = frame.write_class();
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
        self.queue.push(message, class)
    }

    fn playback_room(&self) -> bool {
        self.queue.playback_room()
    }

    fn in_flight_playback(&self) -> Option<PlaybackWrite> {
        self.writing
    }

    fn discard_queued_playback(&mut self, epoch: TurnEpoch) {
        self.queue.discard_playback(epoch);
    }

    async fn close(mut self) -> Result<(), TransportError> {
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
            other => io::Error::other(other).into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::{FutureExt, StreamExt};
    use protocol::voice::{DownlinkAudio, TurnEpoch, VoiceEvent};
    use tokio_tungstenite::tungstenite::protocol::Role;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_blocked_websocket_write_allows_interruption_and_keeps_wire_order() {
        let (server, client) = tokio::io::duplex(64);
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut transport = WebSocketTransport::new(server, uuid::Uuid::new_v4());
        let epoch = TurnEpoch::FIRST_PROACTIVE;
        let mut peer = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let audio = DownlinkAudio {
            epoch,
            segment: 1,
            samples: vec![42; protocol::SAMPLES_PER_FRAME],
        };
        transport
            .write(DownlinkFrame::Audio(audio.clone()))
            .unwrap();
        transport
            .write(DownlinkFrame::Control(VoiceEvent::SegmentEnd {
                epoch,
                segment: 1,
            }))
            .unwrap();
        assert!(transport.in_flight_playback().is_none());
        assert!(transport.recv().now_or_never().is_none());
        let pending = PlaybackWrite::Audio {
            epoch,
            segment: 1,
            samples: audio.samples.len(),
        };
        assert_eq!(transport.in_flight_playback(), Some(pending));

        let button = DeviceEvent::AcquireFloor {
            epoch: TurnEpoch::FIRST_USER,
            interrupted: None,
        };
        peer.send(Message::Text(button.encode_text().unwrap().into()))
            .await
            .unwrap();
        assert_eq!(
            transport.recv().await.unwrap(),
            Some(UplinkEvent::Frame(UplinkFrame::Control(button)))
        );
        transport.discard_queued_playback(epoch);
        let interrupted = VoiceEvent::TurnEnded { epoch };
        transport
            .write(DownlinkFrame::Control(interrupted.clone()))
            .unwrap();

        let (completion, message) = tokio::join!(transport.recv(), peer.next());
        assert_eq!(completion.unwrap(), Some(UplinkEvent::Written(pending)));
        assert!(transport.in_flight_playback().is_none());
        let Message::Binary(pcm) = message.unwrap().unwrap() else {
            panic!("expected the in-flight audio")
        };
        assert_eq!(DownlinkAudio::decode(&pcm).unwrap(), audio);

        let (completion, message) = tokio::join!(transport.recv(), peer.next());
        assert_eq!(completion.unwrap(), Some(UplinkEvent::Writable));
        let Message::Text(text) = message.unwrap().unwrap() else {
            panic!("expected the interruption")
        };
        assert_eq!(
            VoiceEvent::decode_text(text.as_bytes()).unwrap(),
            interrupted
        );
    }
}
