//! Delivery facts for spoken segments identify the generated text and the furthest
//! point each segment reached:
//!
//! 1. The text was selected for speech and associated with its saved source.
//! 2. The segment took the current delivery claim.
//! 3. The first non-empty PCM frame was written to the transport.
//! 4. The device acknowledged the finished segment.

use super::{BackgroundResultId, SourceRef};

/// Identifies a text-bearing assistant reply within the turn started by a saved input.
/// Tool-only completions do not produce a Spoken segment or consume an ordinal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplySource {
    input: SourceRef,
    ordinal: usize,
}

impl ReplySource {
    pub(super) fn first(input: SourceRef) -> Self {
        Self { input, ordinal: 1 }
    }

    pub(super) fn advance(&mut self) {
        self.ordinal += 1;
    }
}

/// The generated text a Spoken segment spoke.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeliverySource {
    /// A specific spoken reply, identifiable before its assistant message is saved.
    Reply(ReplySource),
    /// A saved Report or Scheduled Execution, named by its stable result ID.
    Result(BackgroundResultId),
}

impl DeliverySource {
    /// Name the first spoken model reply to a saved user message.
    pub fn reply(source: &SourceRef) -> Self {
        Self::Reply(ReplySource::first(source.clone()))
    }

    /// Describe the source using the stable wording of the model preamble.
    pub fn describe(&self) -> String {
        match self {
            Self::Reply(source) => format!(
                "reply to {}, spoken reply {}",
                source.input.message_id, source.ordinal
            ),
            Self::Result(BackgroundResultId::SubagentReport(id)) => format!("report {}", id.0),
            Self::Result(BackgroundResultId::ScheduledExecution(id)) => {
                format!("scheduled execution {id}")
            }
        }
    }
}

/// How far one Spoken segment's lifecycle advanced.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum DeliveryPoint {
    /// The text was selected for speech and associated with its saved source.
    Selected,
    /// The segment took the current delivery claim.
    Delivering,
    /// Its first non-empty PCM frame was written to the transport.
    FirstAudioWritten,
    /// The device acknowledged the finished segment.
    Acknowledged,
}

/// A Spoken segment's source and latest delivery point.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Delivery {
    /// The segment ID sent to the device.
    pub segment: u64,
    /// The source of the segment's text.
    pub source: DeliverySource,
    /// The furthest lifecycle point reached when this fact was last updated.
    pub point: DeliveryPoint,
}

impl Delivery {
    /// Whether the device acknowledged the finished segment.
    pub fn is_confirmed(&self) -> bool {
        self.point == DeliveryPoint::Acknowledged
    }
}
