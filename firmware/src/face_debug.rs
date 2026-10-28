//! Enabled only by the `face-debug` firmware feature; no audio or text is logged.
use protocol::BusinessState;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Default)]
struct Stats {
    state: Option<BusinessState>,
    visible: bool,
    entered: Option<Instant>,
    report: Option<Instant>,
    last_draw: Option<Instant>,
    frames: u64,
    max_gap_us: u128,
    max_draw_us: u128,
    max_render_us: u128,
    max_transfer_us: u128,
}
static STATS: Mutex<Stats> = Mutex::new(Stats {
    state: None,
    visible: false,
    entered: None,
    report: None,
    last_draw: None,
    frames: 0,
    max_gap_us: 0,
    max_draw_us: 0,
    max_render_us: 0,
    max_transfer_us: 0,
});

pub fn observe(state: BusinessState, visible: bool) {
    let now = Instant::now();
    let mut stats = STATS.lock().expect("face diagnostics");
    if stats.state != Some(state) || stats.visible != visible {
        summary(&stats, now);
        let (remote, audible, capturing, active) = crate::talk::debug_facts();
        log::info!("FACE_DEBUG transition from={:?} to={:?} remote={:?} audible={} capturing={} active={} visible={}", stats.state, state, remote, audible, capturing, active, visible);
        *stats = Stats {
            state: Some(state),
            visible,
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
            "FACE_DEBUG summary state={:?} visible={} elapsed_ms={} frames={} max_gap_us={} max_draw_us={} max_render_us={} max_transfer_us={}",
            stats.state,
            stats.visible,
            now.duration_since(entered).as_millis(),
            stats.frames,
            stats.max_gap_us,
            stats.max_draw_us,
            stats.max_render_us,
            stats.max_transfer_us
        );
    }
}

pub fn drawn(started: Instant, rendered: Instant) {
    let mut stats = STATS.lock().expect("face diagnostics");
    if !stats.visible {
        return;
    }
    if let Some(last) = stats.last_draw {
        stats.max_gap_us = stats
            .max_gap_us
            .max(started.duration_since(last).as_micros());
    }
    stats.last_draw = Some(started);
    stats.frames += 1;
    stats.max_draw_us = stats.max_draw_us.max(started.elapsed().as_micros());
    stats.max_render_us = stats
        .max_render_us
        .max(rendered.duration_since(started).as_micros());
    stats.max_transfer_us = stats.max_transfer_us.max(rendered.elapsed().as_micros());
}
