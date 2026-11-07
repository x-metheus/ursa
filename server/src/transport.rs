//! The WebSocket adapter: socket polls that cross the same revocable authority
//! as tool/input commits, and the state frames sent over them.

use std::pin::Pin;
use std::sync::Arc;

use futures::{SinkExt, Stream};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;

use crate::turn;
use crate::turn::TurnGate;

/// Actual socket polls cross the same revocable authority as tool/input
/// commits, not a check before an await. Guard reads as well: tungstenite can
/// flush automatic control replies while reading. Bytes written before
/// retirement cannot be recalled from the network.
pub(crate) struct ConnectionSocket {
    pub(crate) socket: tokio_tungstenite::WebSocketStream<TcpStream>,
    pub(crate) gate: Arc<TurnGate>,
}

impl Stream for ConnectionSocket {
    type Item = Result<Message, tokio_tungstenite::tungstenite::Error>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.gate
            .commit_if_live(this.gate.generation(), || {
                Pin::new(&mut this.socket).poll_next(cx)
            })
            .unwrap_or(std::task::Poll::Ready(None))
    }
}

impl futures::Sink<Message> for ConnectionSocket {
    type Error = tokio_tungstenite::tungstenite::Error;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        this.gate
            .commit_if_live(this.gate.generation(), || {
                Pin::new(&mut this.socket).poll_ready(cx)
            })
            .unwrap_or(std::task::Poll::Ready(Err(Self::Error::ConnectionClosed)))
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        let this = self.get_mut();
        this.gate
            .commit_if_live(this.gate.generation(), || {
                Pin::new(&mut this.socket).start_send(item)
            })
            .unwrap_or(Err(Self::Error::ConnectionClosed))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        this.gate
            .commit_if_live(this.gate.generation(), || {
                Pin::new(&mut this.socket).poll_flush(cx)
            })
            .unwrap_or(std::task::Poll::Ready(Err(Self::Error::ConnectionClosed)))
    }

    fn poll_close(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        this.gate
            .commit_if_live(this.gate.generation(), || {
                Pin::new(&mut this.socket).poll_close(cx)
            })
            .unwrap_or(std::task::Poll::Ready(Err(Self::Error::ConnectionClosed)))
    }
}

pub(crate) async fn send_presentation(
    write: &mut futures::stream::SplitSink<ConnectionSocket, Message>,
    gate: &TurnGate,
    presentation: &mut tokio::sync::mpsc::UnboundedReceiver<turn::Presentation>,
    first: Option<turn::Presentation>,
    sent: &mut Option<turn::Presentation>,
) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    let queued = std::iter::from_fn(|| presentation.try_recv().ok());
    for current in first.into_iter().chain(queued) {
        if current.generation != gate.generation() || *sent == Some(current) {
            continue;
        }
        // An Error is a temporary face over the idle baseline. Send Error
        // first. The client has not entered Error yet, so a baseline ahead of
        // it would be a visible Working or Listening and would start the error
        // timer only on the following frame. The baseline follows, and an
        // already-shown Error keeps it as the fallback without restarting.
        write
            .send(Message::Text(
                protocol::state_text(current.generation, current.state, current.active).into(),
            ))
            .await?;
        if let (protocol::BusinessState::Error, false, Some(baseline)) =
            (current.state, current.active, current.error_baseline)
            && baseline != current.state
        {
            write
                .send(Message::Text(
                    protocol::state_text(current.generation, baseline, false).into(),
                ))
                .await?;
        }
        *sent = Some(current);
    }
    Ok(())
}
