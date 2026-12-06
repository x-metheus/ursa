//! Maps confirmed segment PCM to the text supported by synthesis alignment.

/// The text unit completed at an optional synthesis boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlignmentKind {
    Word,
    Sentence,
}

/// Finalized alignment in a synthesis session. Offsets start at the beginning of the segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlignmentBoundary {
    pub kind: AlignmentKind,
    /// Exclusive UTF-8 byte offset in the exact concatenated `SynthesisInput::Text` increments.
    pub text_end: usize,
    /// Count of 16 kHz mono PCM samples through the end of this word or sentence.
    pub sample_end: u64,
}

#[derive(Default)]
pub(super) struct SegmentAlignment {
    words: Vec<AlignmentBoundary>,
    sentences: Vec<AlignmentBoundary>,
}

impl SegmentAlignment {
    pub(super) fn record(&mut self, text: &str, boundary: AlignmentBoundary) {
        let boundaries = match boundary.kind {
            AlignmentKind::Word => &mut self.words,
            AlignmentKind::Sentence => &mut self.sentences,
        };
        let previous_text = boundaries.last().map_or(0, |last| last.text_end);
        let previous_samples = boundaries.last().map_or(0, |last| last.sample_end);
        if boundary.sample_end > previous_samples
            && text
                .get(previous_text..boundary.text_end)
                .is_some_and(|interval| interval.chars().any(char::is_alphanumeric))
        {
            boundaries.push(boundary);
        }
    }

    /// Use the complete duration only after synthesis has successfully finished.
    pub(super) fn prefix(&self, text: &str, played: u64, total: Option<u64>) -> Option<String> {
        if played == 0 || total.is_some_and(|total| played > total) {
            return None;
        }
        if total == Some(played) {
            return Some(text.to_owned());
        }

        let words = within_duration(&self.words, total);
        let (reached_words, next_words) =
            words.split_at(words.partition_point(|boundary| boundary.sample_end <= played));
        let word = reached_words.last();
        let sentences = within_duration(&self.sentences, total);
        let (reached_sentences, next_sentences) =
            sentences.split_at(sentences.partition_point(|boundary| boundary.sample_end <= played));
        let sentence = reached_sentences.last();
        if let Some(next_word) = next_words.first() {
            // A provider may begin reporting words after a sentence it has already aligned.
            let boundary =
                word.or_else(|| sentence.filter(|sentence| sentence.text_end < next_word.text_end));
            return boundary.and_then(|boundary| truncated(text, boundary.text_end));
        }
        if let Some(word) = word.filter(|word| word.sample_end == played) {
            return truncated(text, word.text_end);
        }
        let start = sentence
            .filter(|sentence| {
                word.is_none_or(|word| {
                    sentence.sample_end >= word.sample_end && sentence.text_end >= word.text_end
                })
            })
            .or(word);
        let (text_start, sample_start) =
            start.map_or((0, 0), |start| (start.text_end, start.sample_end));
        let end = next_sentences
            .iter()
            .find(|sentence| sentence.text_end > text_start)
            .map(|sentence| (sentence.text_end, sentence.sample_end))
            .or_else(|| total.map(|total| (text.len(), total)));
        let Some((text_end, sample_end)) = end else {
            return truncated(text, text_start);
        };
        let units = pronounced_unit_ends(&text[text_start..text_end]);
        let count = (u128::from(played - sample_start) * units.len() as u128
            / u128::from(sample_end - sample_start)) as usize;
        let text_end = count
            .checked_sub(1)
            .map_or(text_start, |last| text_start + units[last]);
        truncated(text, text_end)
    }
}

fn within_duration(boundaries: &[AlignmentBoundary], total: Option<u64>) -> &[AlignmentBoundary] {
    let count = boundaries
        .partition_point(|boundary| total.is_none_or(|total| boundary.sample_end <= total));
    &boundaries[..count]
}

fn truncated(text: &str, end: usize) -> Option<String> {
    let prefix = text[..end].trim_end();
    (!prefix.is_empty()).then(|| format!("{prefix}…"))
}

fn pronounced_unit_ends(text: &str) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut chars = text.char_indices().peekable();
    while let Some((at, ch)) = chars.next() {
        let mut end = at + ch.len_utf8();
        if is_han(ch) {
            ends.push(end);
        } else if ch.is_alphanumeric() {
            while let Some(&(at, next)) = chars.peek() {
                if next.is_alphanumeric() && !is_han(next) {
                    end = at + next.len_utf8();
                    let _ = chars.next();
                } else if matches!(next, '\'' | '’') {
                    let _ = chars.next();
                    if !chars.peek().is_some_and(|&(_, following)| {
                        following.is_alphanumeric() && !is_han(following)
                    }) {
                        break;
                    }
                } else {
                    break;
                }
            }
            ends.push(end);
        }
    }
    ends
}

fn is_han(ch: char) -> bool {
    matches!(ch,
        '\u{3007}' | '\u{3400}'..='\u{4dbf}' | '\u{4e00}'..='\u{9fff}' |
        '\u{f900}'..='\u{faff}' | '\u{20000}'..='\u{2fa1f}' | '\u{30000}'..='\u{323af}'
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn word_boundaries_take_precedence_within_their_coverage() {
        let text = "One two. Three four.";
        let mut alignment = SegmentAlignment::default();
        for (kind, text_end, sample_end) in [
            (AlignmentKind::Sentence, "One two.".len(), 30),
            (AlignmentKind::Word, "One".len(), 20),
            (AlignmentKind::Word, "One two".len(), 40),
        ] {
            alignment.record(
                text,
                AlignmentBoundary {
                    kind,
                    text_end,
                    sample_end,
                },
            );
        }
        assert_eq!(
            alignment.prefix(text, 35, Some(80)).as_deref(),
            Some("One…")
        );
        assert_eq!(
            alignment.prefix(text, 52, None).as_deref(),
            Some("One two…")
        );
    }

    #[test]
    fn sentence_bounds_supply_a_known_interval_for_estimation() {
        let text = "你好。 Ready to go! More later.";
        let mut alignment = SegmentAlignment::default();
        for (text_end, sample_end) in [("你好。".len(), 40), ("你好。 Ready to go!".len(), 100)]
        {
            alignment.record(
                text,
                AlignmentBoundary {
                    kind: AlignmentKind::Sentence,
                    text_end,
                    sample_end,
                },
            );
        }
        assert_eq!(alignment.prefix(text, 45, None).as_deref(), Some("你好。…"));
        assert_eq!(
            alignment.prefix(text, 62, None).as_deref(),
            Some("你好。 Ready…")
        );
        assert_eq!(
            alignment.prefix(text, 110, None).as_deref(),
            Some("你好。 Ready to go!…")
        );
    }

    #[test]
    fn a_completed_sentence_covers_text_before_word_alignment_begins() {
        let text = "One two. Three four.";
        let mut alignment = SegmentAlignment::default();
        for (kind, text_end, sample_end) in [
            (AlignmentKind::Sentence, "One two.".len(), 40),
            (AlignmentKind::Word, "One two. Three".len(), 60),
        ] {
            alignment.record(
                text,
                AlignmentBoundary {
                    kind,
                    text_end,
                    sample_end,
                },
            );
        }
        assert_eq!(alignment.prefix(text, 35, None), None);
        assert_eq!(
            alignment.prefix(text, 50, None).as_deref(),
            Some("One two.…")
        );
    }

    #[test]
    fn pcm_estimation_requires_a_known_duration_and_a_complete_pronounceable_unit() {
        let text = "你好，  don't jump!";
        let alignment = SegmentAlignment::default();
        assert_eq!(
            alignment.prefix(text, 74, Some(100)).as_deref(),
            Some("你好…")
        );
        assert_eq!(
            alignment.prefix(text, 75, Some(100)).as_deref(),
            Some("你好，  don't…")
        );
        assert_eq!(
            alignment.prefix(text, 100, Some(100)).as_deref(),
            Some(text)
        );
        assert_eq!(alignment.prefix(text, 24, Some(100)), None);
        assert_eq!(alignment.prefix(text, 75, None), None);
    }

    #[test]
    fn malformed_or_out_of_range_boundaries_do_not_advance_text() {
        let text = "你 then me";
        let mut alignment = SegmentAlignment::default();
        for (text_end, sample_end) in [(1, 1), (3, 20), (text.len(), 200)] {
            alignment.record(
                text,
                AlignmentBoundary {
                    kind: AlignmentKind::Word,
                    text_end,
                    sample_end,
                },
            );
        }
        assert_eq!(alignment.prefix(text, 19, None), None);
        assert_eq!(
            alignment.prefix(text, 22, Some(100)).as_deref(),
            Some("你…")
        );
    }
}
