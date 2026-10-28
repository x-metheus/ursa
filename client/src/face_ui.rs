//! Shared by the desktop preview, firmware, and public-window rendering tests.

use crate::{AppWindow, FaceBody, FaceEye, FaceFrame, UiBusinessState};
use protocol::BusinessState;
use protocol::face::FaceAnimation;
use slint::ComponentHandle;

impl From<BusinessState> for UiBusinessState {
    fn from(state: BusinessState) -> Self {
        match state {
            BusinessState::Offline => Self::Offline,
            BusinessState::Connecting => Self::Connecting,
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
            UiBusinessState::Listening => Self::Listening,
            UiBusinessState::Thinking => Self::Thinking,
            UiBusinessState::Working => Self::Working,
            UiBusinessState::Speaking => Self::Speaking,
            UiBusinessState::Error => Self::Error,
        }
    }
}

pub struct FaceDriver(FaceAnimation);

impl FaceDriver {
    pub fn new(state: BusinessState) -> Self {
        Self(FaceAnimation::new(state))
    }

    pub fn render(&mut self, ui: &AppWindow, seconds: f64) {
        self.0.set_state(ui.get_talk_state().into(), seconds);
        let frame = self.0.sample(seconds);
        let eye = |eye: protocol::face::EyePose| FaceEye {
            x: eye.x,
            y: eye.y,
            width: eye.width,
            height: eye.height,
            rotation: eye.rotation,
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
    }
}

/// The UI contains no expression timers. Hidden faces skip sampling and drawing.
pub fn start(ui: &AppWindow) -> slint::Timer {
    let mut driver = FaceDriver::new(ui.get_talk_state().into());
    driver.render(ui, 0.0);
    let epoch = std::time::Instant::now();
    let weak = ui.as_weak();
    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(33),
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            if ui.window().is_visible()
                && ui.get_page() == 0
                && !ui.get_wifi_open()
                && !ui.get_screen_asleep()
            {
                driver.render(&ui, epoch.elapsed().as_secs_f64());
            }
        },
    );
    timer
}
