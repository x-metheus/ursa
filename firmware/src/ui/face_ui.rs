//! 熊脸动画驱动，固件和主机渲染测试共用。
//!
//! [`FaceDriver`] 由调用方按帧推进：固件主循环和主机测试都直接驱动它。
//! 连续定时器和帧性能上报属于板端运行期，只在 `espidf` 目标编译。

use super::{AppWindow, FaceBody, FaceEye, FaceFrame, UiBusinessState};
use protocol::BusinessState;
use slint::ComponentHandle;

impl From<BusinessState> for UiBusinessState {
    fn from(state: BusinessState) -> Self {
        match state {
            BusinessState::Offline => Self::Offline,
            BusinessState::Connecting => Self::Connecting,
            BusinessState::Idle => Self::Idle,
            BusinessState::Listening => Self::Listening,
            BusinessState::Thinking => Self::Thinking,
            BusinessState::Working => Self::Working,
            BusinessState::Speaking => Self::Speaking,
            BusinessState::Error => Self::Error,
        }
    }
}

impl From<UiBusinessState> for BusinessState {
    fn from(state: UiBusinessState) -> Self {
        match state {
            UiBusinessState::Offline => Self::Offline,
            UiBusinessState::Connecting => Self::Connecting,
            UiBusinessState::Idle => Self::Idle,
            UiBusinessState::Listening => Self::Listening,
            UiBusinessState::Thinking => Self::Thinking,
            UiBusinessState::Working => Self::Working,
            UiBusinessState::Speaking => Self::Speaking,
            UiBusinessState::Error => Self::Error,
        }
    }
}

#[path = "face_perf.rs"]
pub mod perf;

#[cfg(any(
    target_os = "espidf",
    all(feature = "face-debug", feature = "face-30fps")
))]
use std::sync::LazyLock;
use std::sync::Mutex;
#[cfg(target_os = "espidf")]
use std::time::Duration;
use std::time::Instant;

static PERF: Mutex<perf::Collector> =
    Mutex::new(perf::Collector::new(cfg!(feature = "face-30fps")));
#[cfg(target_os = "espidf")]
static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

#[cfg(target_os = "espidf")]
fn timestamp(at: Instant) -> u64 {
    let epoch = *EPOCH;
    at.saturating_duration_since(epoch).as_micros() as u64
}

pub fn is_reduced_quality() -> bool {
    PERF.lock().expect("face performance").reduced()
}

#[cfg(target_os = "espidf")]
pub fn timer_interval() -> Duration {
    Duration::from_millis(if is_reduced_quality() { 33 } else { 16 })
}

/// 角色只在主屏可见时采样：设置页、配网页和熄屏都不该推进动作。
pub fn face_visible(ui: &AppWindow) -> bool {
    ui.window().is_visible() && ui.get_page() == 0 && !ui.get_wifi_open() && !ui.get_screen_asleep()
}

/// Hidden periods break consecutive performance windows, never the quality latch.
#[cfg(target_os = "espidf")]
pub fn set_visible(visible: bool) {
    PERF.lock()
        .expect("face performance")
        .set_visible(visible, timestamp(Instant::now()));
}

/// Called after the final display transfer completes, including its idle wait.
#[cfg(target_os = "espidf")]
pub fn drawn(started: Instant, rendered: Instant, finished: Instant) {
    let mut perf = PERF.lock().expect("face performance");
    perf.drawn(
        timestamp(started),
        rendered.saturating_duration_since(started).as_micros() as u64,
        finished.saturating_duration_since(rendered).as_micros() as u64,
    );
}

/// Polled by the display loop even when no frame completed in the window.
#[cfg(target_os = "espidf")]
pub fn report_performance() {
    let mut perf = PERF.lock().expect("face performance");
    let reported_at = timestamp(Instant::now());
    if let Some(summary) = perf.report(reported_at) {
        #[cfg(feature = "face-debug")]
        {
            for sample in perf.samples() {
                debug_log(format_args!(
                    "FACE_FRAME {} {} {} {} {}",
                    sample.seq, sample.sample_us, sample.render_us, sample.flush_us, sample.gap_us
                ));
            }
            debug_log(format_args!(
                "FACE_DEBUG perf fps={:.2} p50_total_us={} p95_total_us={} max_total_us={} frames={} overwritten={}",
                summary.fps,
                summary.p50_total_us,
                summary.p95_total_us,
                summary.max_total_us,
                summary.frames,
                summary.overwritten
            ));
            if summary.downgraded {
                debug_log(format_args!("FACE_DEBUG quality=reduced"));
            }
        }
        #[cfg(not(feature = "face-debug"))]
        let _ = summary;
        perf.reset_window(reported_at);
    }
}

#[cfg(all(
    feature = "face-debug",
    any(target_os = "espidf", feature = "face-30fps")
))]
fn debug_log(message: std::fmt::Arguments<'_>) {
    #[cfg(target_os = "espidf")]
    log::info!("{message}");
    #[cfg(not(target_os = "espidf"))]
    eprintln!("{message}");
}

pub struct FaceDriver {
    animation: protocol::face::FaceAnimation,
    last_seconds: f64,
    reduced: bool,
}

impl FaceDriver {
    pub fn new(state: BusinessState) -> Self {
        #[cfg(all(feature = "face-debug", feature = "face-30fps"))]
        {
            static ANNOUNCED: LazyLock<()> =
                LazyLock::new(|| debug_log(format_args!("FACE_DEBUG quality=reduced")));
            LazyLock::force(&ANNOUNCED);
        }
        let reduced = is_reduced_quality();
        let mut animation = protocol::face::FaceAnimation::new(state, 0x5552_5341);
        if reduced {
            animation.set_reduced_quality();
        }
        Self {
            animation,
            last_seconds: 0.0,
            reduced,
        }
    }

    /// 设置页、配网页或熄屏时角色不可见：这一帧不采样，时间基准直接跳到当前，
    /// 重新可见时从屏幕上的姿态继续，不补播隐藏期间的动作。
    pub fn skip(&mut self, seconds: f64) {
        if seconds.is_finite() && seconds > self.last_seconds {
            self.last_seconds = seconds;
        }
    }

    pub fn render(&mut self, ui: &AppWindow, seconds: f64) {
        let started = Instant::now();
        if !self.reduced && is_reduced_quality() {
            self.reduced = true;
            self.animation.set_reduced_quality();
        }
        self.animation.set_state(ui.get_talk_state().into());
        if seconds.is_finite() && seconds > self.last_seconds {
            self.animation.advance((seconds - self.last_seconds) as f32);
            self.last_seconds = seconds;
        }
        let frame = self.animation.frame();
        let eye = |eye: protocol::face::EyePose| FaceEye {
            x: eye.x,
            y: eye.y,
            width: eye.width,
            height: eye.height,
            rotation: eye.rotation,
            opacity: eye.opacity,
        };
        let body = FaceBody {
            x: frame.body.x,
            y: frame.body.y,
            scale_x: frame.body.scale_x,
            scale_y: frame.body.scale_y,
            morph: frame.body.morph,
        };
        if ui.get_face_body() != body {
            ui.set_face_body(body);
        }
        ui.set_face_frame(FaceFrame {
            left_eye: eye(frame.left_eye),
            right_eye: eye(frame.right_eye),
        });
        PERF.lock()
            .expect("face performance")
            .sampled(started.elapsed().as_micros() as u64);
    }
}

/// The UI contains no expression timers. Hidden faces skip sampling and drawing.
#[cfg(target_os = "espidf")]
pub fn start(ui: &AppWindow) -> std::rc::Rc<slint::Timer> {
    let mut driver = FaceDriver::new(ui.get_talk_state().into());
    driver.render(ui, 0.0);
    let epoch = Instant::now();
    let weak = ui.as_weak();
    let timer = std::rc::Rc::new(slint::Timer::default());
    let weak_timer = std::rc::Rc::downgrade(&timer);
    timer.start(slint::TimerMode::Repeated, timer_interval(), move || {
        let Some(ui) = weak.upgrade() else {
            return;
        };
        let visible = face_visible(&ui);
        let seconds = epoch.elapsed().as_secs_f64();
        set_visible(visible);
        if visible {
            driver.render(&ui, seconds);
        } else {
            driver.skip(seconds);
        }
        if let Some(timer) = weak_timer.upgrade() {
            let interval = timer_interval();
            if timer.interval() != interval {
                timer.set_interval(interval);
            }
        }
    });
    timer
}
