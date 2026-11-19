//! State diagnostics are optional; the shared timing collector always drives quality.
use protocol::BusinessState;
use std::time::Instant;

#[cfg(feature = "face-debug")]
static STATE: std::sync::Mutex<Option<(BusinessState, BusinessState, bool)>> =
    std::sync::Mutex::new(None);

pub fn observe(raw: BusinessState, output: BusinessState, visible: bool) {
    crate::ui::face_ui::set_visible(visible);
    #[cfg(feature = "face-debug")]
    {
        let mut previous = STATE.lock().expect("face diagnostics");
        let current = (raw, output, visible);
        if *previous != Some(current) {
            let (remote, audible, capturing, active) = crate::talk::debug_facts();
            log::info!("FACE_DEBUG transition from={:?} raw={:?} output={:?} remote={:?} audible={} capturing={} active={} visible={}", *previous, raw, output, remote, audible, capturing, active, visible);
            *previous = Some(current);
        }
    }
    #[cfg(not(feature = "face-debug"))]
    let _ = (raw, output);
}

pub fn drawn(started: Instant, rendered: Instant) {
    crate::ui::face_ui::drawn(started, rendered, Instant::now());
}
