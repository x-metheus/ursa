use std::pin::pin;

use super::{CancellationToken, Reply, mpsc, send_reply};

#[tokio::test]
async fn a_full_reply_queue_waits_for_capacity_and_stops_when_the_turn_is_cancelled() {
    // A slow consumer throttles the producer until cancellation releases it.
    let (reply, _receive) = mpsc::channel(1);
    reply.try_send(Reply::SegmentEnd).ok().unwrap();
    let cancel = CancellationToken::new();
    let mut pending = pin!(send_reply(&reply, &cancel, Reply::SegmentEnd));
    assert!(futures::poll!(&mut pending).is_pending());
    cancel.cancel();
    assert!(!pending.await);
}

#[tokio::test]
async fn a_dropped_reply_receiver_ends_the_wait() {
    // Disconnecting the consumer releases the producer independently of cancellation.
    let (reply, receive) = mpsc::channel(1);
    reply.try_send(Reply::SegmentEnd).ok().unwrap();
    let cancel = CancellationToken::new();
    let mut pending = pin!(send_reply(&reply, &cancel, Reply::SegmentEnd));
    assert!(futures::poll!(&mut pending).is_pending());
    drop(receive);
    assert!(!pending.await);
}
