use crate::BusinessState;

/// Smooths brief Speaking underruns in the displayed state.
#[derive(Debug, Default)]
pub struct StateDebouncer {
    output: BusinessState,
    entered_ms: u64,
    left_ms: Option<u64>,
}

impl StateDebouncer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Updates the presentation state using monotonic elapsed milliseconds.
    pub fn update(&mut self, raw: BusinessState, now_ms: u64) -> BusinessState {
        if raw == self.output {
            self.left_ms = None;
            return self.output;
        }
        if self.output == BusinessState::Speaking
            && matches!(
                raw,
                BusinessState::Thinking | BusinessState::Working | BusinessState::Idle
            )
        {
            let left_ms = *self.left_ms.get_or_insert(now_ms);
            if now_ms.saturating_sub(self.entered_ms) < 300 || now_ms.saturating_sub(left_ms) < 250
            {
                return self.output;
            }
        }
        self.settle(raw, now_ms)
    }

    /// Apply a button edge, confirmed segment drain or terminal transition immediately.
    pub fn settle(&mut self, raw: BusinessState, now_ms: u64) -> BusinessState {
        self.output = raw;
        self.entered_ms = now_ms;
        self.left_ms = None;
        self.output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use BusinessState::*;

    #[test]
    fn a_short_gap_in_speech_keeps_the_face_speaking() {
        let mut debouncer = StateDebouncer::new();
        assert_eq!(debouncer.update(Speaking, 0), Speaking);
        assert_eq!(debouncer.update(Thinking, 100), Speaking);
        assert_eq!(debouncer.update(Thinking, 299), Speaking);
        assert_eq!(debouncer.update(Speaking, 300), Speaking);
        assert_eq!(debouncer.update(Working, 301), Speaking);
        assert_eq!(debouncer.update(Working, 550), Speaking);
        assert_eq!(debouncer.update(Working, 551), Working);
    }

    #[test]
    fn speaking_underrun_requires_both_the_residence_and_departure_delays() {
        let mut debouncer = StateDebouncer::new();
        debouncer.update(Speaking, 0);
        assert_eq!(debouncer.update(Thinking, 1), Speaking);
        assert_eq!(debouncer.update(Thinking, 251), Speaking);
        assert_eq!(debouncer.update(Thinking, 299), Speaking);
        assert_eq!(debouncer.update(Thinking, 300), Thinking);
    }

    #[test]
    fn capture_error_and_link_changes_interrupt_speaking_immediately() {
        for state in [Listening, Error, Offline, Connecting] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(Speaking, 0);
            assert_eq!(debouncer.update(Thinking, 100), Speaking);
            assert_eq!(debouncer.update(state, 101), state);
        }
    }

    #[test]
    fn listening_and_working_transitions_are_immediate() {
        let mut debouncer = StateDebouncer::new();
        for (now_ms, state) in [
            (0, Listening),
            (33, Thinking),
            (66, Working),
            (99, Speaking),
        ] {
            assert_eq!(debouncer.update(state, now_ms), state);
        }
    }

    #[test]
    fn confirmed_playout_and_terminal_transitions_bypass_the_speaking_hold() {
        let mut debouncer = StateDebouncer::new();
        assert_eq!(debouncer.update(Speaking, 0), Speaking);
        assert_eq!(debouncer.update(Working, 33), Speaking);
        assert_eq!(debouncer.settle(Working, 66), Working);
        assert_eq!(debouncer.update(Speaking, 99), Speaking);
        assert_eq!(debouncer.settle(Idle, 132), Idle);
    }
}
