//! Enabled only by the `face-debug` firmware feature; no audio or text is logged.
use protocol::BusinessState;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Default)]
struct Stats {
    state: Option<BusinessState>,
    entered: Option<Instant>,
    report: Option<Instant>,
    last_draw: Option<Instant>,
    frames: u64,
    max_gap_us: u128,
    max_draw_us: u128,
}
static STATS: Mutex<Stats> = Mutex::new(Stats {
    state: None,
    entered: None,
    report: None,
    last_draw: None,
    frames: 0,
    max_gap_us: 0,
    max_draw_us: 0,
});

pub fn observe(state: BusinessState, visible: bool) {
    let now = Instant::now();
    let mut stats = STATS.lock().expect("face diagnostics");
    if stats.state != Some(state) {
        summary(&stats, now);
        let (remote, audible, capturing, active) = crate::talk::debug_facts();
        log::info!("FACE_DEBUG transition from={:?} to={:?} remote={:?} audible={} capturing={} active={} visible={}", stats.state, state, remote, audible, capturing, active, visible);
        *stats = Stats {
            state: Some(state),
            entered: Some(now),
            report: Some(now),
            ..Stats::default()
        };
    } else if stats
        .report
        .is_some_and(|at| now.duration_since(at).as_secs() >= 2)
    {
        summary(&stats, now);
        stats.report = Some(now);
    }
}

fn summary(stats: &Stats, now: Instant) {
    if let Some(entered) = stats.entered {
        log::info!(
            "FACE_DEBUG summary state={:?} elapsed_ms={} frames={} max_gap_us={} max_draw_us={}",
            stats.state,
            now.duration_since(entered).as_millis(),
            stats.frames,
            stats.max_gap_us,
            stats.max_draw_us
        );
    }
}

pub fn drawn(started: Instant) {
    let mut stats = STATS.lock().expect("face diagnostics");
    if let Some(last) = stats.last_draw {
        stats.max_gap_us = stats
            .max_gap_us
            .max(started.duration_since(last).as_micros());
    }
    stats.last_draw = Some(started);
    stats.frames += 1;
    stats.max_draw_us = stats.max_draw_us.max(started.elapsed().as_micros());
}
