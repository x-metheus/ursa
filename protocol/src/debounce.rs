use crate::BusinessState;

/// Keeps brief Listening/Speaking interruptions out of the displayed state.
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
        if !matches!(raw, BusinessState::Error | BusinessState::Offline)
            && matches!(
                self.output,
                BusinessState::Listening | BusinessState::Speaking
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

    /// 立即采用显式输入产生的状态，并从这一刻重新计时。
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
    fn brief_departures_return_without_resetting_entry_time() {
        for state in [Listening, Speaking] {
            let mut debouncer = StateDebouncer::new();
            assert_eq!(debouncer.update(state, 0), state);
            assert_eq!(debouncer.update(Thinking, 100), state);
            assert_eq!(debouncer.update(Thinking, 299), state);
            assert_eq!(debouncer.update(state, 300), state);
            assert_eq!(debouncer.update(Working, 301), state);
            assert_eq!(debouncer.update(Working, 550), state);
            assert_eq!(debouncer.update(Working, 551), Working);
        }
    }

    #[test]
    fn established_states_leave_after_250_ms() {
        for state in [Listening, Speaking] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(state, 0);
            assert_eq!(debouncer.update(state, 301), state);
            assert_eq!(debouncer.update(Thinking, 400), state);
            assert_eq!(debouncer.update(Thinking, 649), state);
            assert_eq!(debouncer.update(Thinking, 650), Thinking);
        }
    }

    #[test]
    fn early_departures_wait_until_350_ms() {
        for state in [Listening, Speaking] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(state, 0);
            assert_eq!(debouncer.update(Thinking, 100), state);
            assert_eq!(debouncer.update(Thinking, 300), state);
            assert_eq!(debouncer.update(Thinking, 349), state);
            assert_eq!(debouncer.update(Thinking, 350), Thinking);
        }
    }

    #[test]
    fn minimum_residence_and_departure_delays_are_both_required() {
        for state in [Listening, Speaking] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(state, 0);
            assert_eq!(debouncer.update(Thinking, 1), state);
            assert_eq!(debouncer.update(Thinking, 251), state);
            assert_eq!(debouncer.update(Thinking, 299), state);
            assert_eq!(debouncer.update(Thinking, 300), Thinking);
        }
    }

    #[test]
    fn priority_states_interrupt_every_hold_immediately() {
        for state in [Listening, Speaking] {
            for priority in [Error, Offline] {
                let mut debouncer = StateDebouncer::new();
                debouncer.update(state, 0);
                debouncer.update(Thinking, 100);
                assert_eq!(debouncer.update(priority, 101), priority);
                assert_eq!(debouncer.update(state, 102), state);
                assert_eq!(debouncer.update(Thinking, 103), state);
                assert_eq!(debouncer.update(Thinking, 401), state);
                assert_eq!(debouncer.update(Thinking, 402), Thinking);
            }
        }
    }

    #[test]
    fn departure_uses_latest_raw_without_restarting_its_delay() {
        for state in [Listening, Speaking] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(state, 0);
            assert_eq!(debouncer.update(Thinking, 400), state);
            assert_eq!(debouncer.update(Connecting, 500), state);
            assert_eq!(debouncer.update(Working, 649), state);
            assert_eq!(debouncer.update(Working, 650), Working);
        }
    }

    #[test]
    fn switching_between_held_states_starts_a_new_residence() {
        for (first, second) in [(Listening, Speaking), (Speaking, Listening)] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(first, 0);
            assert_eq!(debouncer.update(second, 100), first);
            assert_eq!(debouncer.update(second, 350), second);
            assert_eq!(debouncer.update(Thinking, 351), second);
            assert_eq!(debouncer.update(Thinking, 649), second);
            assert_eq!(debouncer.update(Thinking, 650), Thinking);
        }
    }

    #[test]
    fn presentation_ticks_round_up_both_thresholds() {
        for state in [Listening, Speaking] {
            let mut debouncer = StateDebouncer::new();
            debouncer.update(state, 0);
            for now_ms in (33..=330).step_by(33) {
                let raw = if now_ms < 100 { state } else { Thinking };
                assert_eq!(debouncer.update(raw, now_ms), state);
            }
            assert_eq!(debouncer.update(Thinking, 363), state);
            assert_eq!(debouncer.update(Thinking, 396), Thinking);

            // A departure observed at 100 ms releases on the first tick >= 350 ms.
            let mut debouncer = StateDebouncer::new();
            debouncer.update(state, 0);
            debouncer.update(Thinking, 100);
            for now_ms in (132..=330).step_by(33) {
                assert_eq!(debouncer.update(Thinking, now_ms), state);
            }
            assert_eq!(debouncer.update(Thinking, 363), Thinking);
        }
    }

    #[test]
    fn explicit_state_takes_effect_immediately_and_restarts_the_hold() {
        let mut debouncer = StateDebouncer::new();
        assert_eq!(debouncer.update(Speaking, 0), Speaking);
        assert_eq!(debouncer.update(Listening, 33), Speaking);
        assert_eq!(debouncer.settle(Listening, 66), Listening);
        assert_eq!(debouncer.settle(Thinking, 99), Thinking);
        assert_eq!(debouncer.settle(Listening, 132), Listening);
        assert_eq!(debouncer.update(Speaking, 165), Listening);
        assert_eq!(debouncer.update(Speaking, 431), Listening);
        assert_eq!(debouncer.update(Speaking, 432), Speaking);
    }

    #[test]
    fn unheld_states_change_immediately() {
        let mut debouncer = StateDebouncer::default();
        assert_eq!(debouncer.update(Offline, 0), Offline);
        for state in [Connecting, Thinking, Working, Error, Listening] {
            assert_eq!(debouncer.update(state, 10), state);
        }
    }
}
