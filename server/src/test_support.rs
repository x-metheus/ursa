//! In-process doubles for tests: [`ready`] and its [`sync1`]/[`sync3`]/[`sync4`]
//! wrappers.
//!
//! These stay `pub` because `server/tests/*.rs` builds [`crate::SessionDoubles`]
//! out of them.

use std::sync::Arc;

use crate::BoxFuture;

/// A future that is already finished, so a test double stays one line.
pub fn ready<T: Send + 'static>(value: T) -> BoxFuture<T> {
    Box::pin(std::future::ready(value))
}

/// [`ready`] behind a one-argument double that answers at once.
///
/// The field type is still the async contract; this only spares fixtures from
/// writing `Box::pin(async move { .. })`. A fixture that keeps a provider
/// unanswered writes the async closure out.
pub fn sync1<A, R>(
    answer: impl Fn(A) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |input| ready(answer(input)))
}
/// [`sync1`] for 合成, which takes the sentence, the 听写, and the turn number.
pub fn sync3<A, B, C, R>(
    answer: impl Fn(A, B, C) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A, B, C) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    B: Send + 'static,
    C: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |a, b, c| ready(answer(a, b, c)))
}

/// [`sync1`] for the 摘要 double, which takes four arguments.
pub fn sync4<A, B, C, D, R>(
    answer: impl Fn(A, B, C, D) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A, B, C, D) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    B: Send + 'static,
    C: Send + 'static,
    D: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |a, b, c, d| ready(answer(a, b, c, d)))
}
