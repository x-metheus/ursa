use std::pin::pin;

use super::{
    CancellationToken, ConversationId, Reply, ReplySource, SourceRef, SpokenReply, mpsc, send_reply,
};

#[tokio::test]
async fn tool_preamble_and_followup_have_distinct_stable_spoken_sources() {
    let (sender, mut replies) = mpsc::channel(8);
    let cancel = CancellationToken::new();
    let input = SourceRef {
        conversation: ConversationId::default(),
        message_id: "m12".parse().unwrap(),
    };
    let mut spoken = SpokenReply::new(&sender, &cancel, input.clone(), None);
    spoken.publish("Checking").await;
    spoken.publish(" now.").await;
    spoken.end().await;
    spoken.end().await; // A tool-only completion adds no spoken reply.
    spoken.publish("Found it.").await;
    drop(sender);

    let mut sources = Vec::new();
    while let Some(reply) = replies.recv().await {
        if let Reply::Segment { source, .. } = reply {
            sources.push(source);
        }
    }
    assert_eq!(
        sources,
        [
            ReplySource {
                input: input.clone(),
                ordinal: 1
            },
            ReplySource {
                input: input.clone(),
                ordinal: 1
            },
            ReplySource { input, ordinal: 2 },
        ]
    );
}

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
