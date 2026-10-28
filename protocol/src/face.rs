//! Deterministic face motion, independent of the renderer and the default skin.

use crate::BusinessState;
use std::f32::consts::TAU;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BodyPose {
    pub x: f32,
    pub y: f32,
    pub scale: f32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EyePose {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
    pub rotation: f32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FaceFrame {
    pub body: BodyPose,
    pub left_eye: EyePose,
    pub right_eye: EyePose,
}

/// Time is seconds on one monotonic clock. Sampling never advances that clock.
pub struct FaceAnimation {
    state: BusinessState,
    entered: f64,
    from: Option<FaceFrame>,
}

impl FaceAnimation {
    pub fn new(state: BusinessState) -> Self {
        Self {
            state,
            entered: 0.0,
            from: None,
        }
    }

    /// Capture the currently displayed pose, including an unfinished transition.
    pub fn set_state(&mut self, state: BusinessState, time: f64) {
        if state != self.state {
            self.from = Some(self.sample(time));
            self.state = state;
            self.entered = time;
        }
    }

    pub fn sample(&self, time: f64) -> FaceFrame {
        let elapsed = (time - self.entered).max(0.0) as f32;
        let target = pose(self.state, elapsed);
        let Some(from) = self.from.filter(|_| elapsed < 0.85) else {
            return target;
        };
        // One damped spring for the complete pose; no per-property integrators.
        let spring =
            1.0 - (-9.0 * elapsed).exp() * ((15.0 * elapsed).cos() + 0.6 * (15.0 * elapsed).sin());
        blend(from, target, spring)
    }
}

fn wave(time: f32, period: f32) -> f32 {
    (time * TAU / period).sin()
}

fn pose(state: BusinessState, time: f32) -> FaceFrame {
    let mut body = BodyPose {
        x: 0.0,
        y: 0.0,
        scale: 1.0,
    };
    let mut left = EyePose {
        x: -40.0,
        y: 0.0,
        width: 28.0,
        height: 48.0,
        rotation: 0.0,
    };
    let mut right = EyePose { x: 40.0, ..left };
    match state {
        BusinessState::Offline => {
            body.y = 1.5 * wave(time, 4.8);
            body.scale += 0.012 * wave(time, 4.8);
            left.height = 5.0;
            right.height = 5.0;
        }
        BusinessState::Connecting => {
            let x = 5.0 * wave(time, 2.4);
            let y = 3.0 * (time * TAU / 2.4).cos();
            left.x += x;
            right.x += x;
            left.y = y;
            right.y = y;
            left.height = 25.0;
            right.height = 25.0;
        }
        BusinessState::Listening => {
            let glance = (1.0 - ((time % 9.0 - 6.5) / 0.55).abs()).max(0.0);
            let x = 1.6 * wave(time, 5.0) + 10.0 * glance;
            left.x += x;
            right.x += x;
            left.y = 1.1 * wave(time, 3.8);
            right.y = left.y;
        }
        BusinessState::Thinking => {
            left.y = -13.0;
            right.y = -13.0;
            left.height = 23.0;
            right.height = 23.0;
            left.x += 3.0;
            right.x += 3.0;
            body.y = 0.6 * wave(time, 4.0);
        }
        BusinessState::Working => {
            let motion = wave(time, 0.85);
            body.x = 2.0 * motion;
            body.y = -1.5 * wave(time, 0.425);
            left.x += 8.0 * motion;
            right.x += 8.0 * motion;
            left.y = -4.0 + 5.0 * motion;
            right.y = -4.0 - 5.0 * motion;
            left.height = 35.0 + 6.0 * motion;
            right.height = 35.0 - 6.0 * motion;
        }
        BusinessState::Speaking => {
            let pulse = wave(time, 0.38);
            left.height = 38.0 + 5.0 * pulse;
            right.height = 38.0 - 3.0 * pulse;
            left.width += 1.5 * pulse;
            right.width += 1.5 * pulse;
            body.y = 0.8 * pulse;
        }
        BusinessState::Error => {
            left.height = 9.0;
            right.height = 9.0;
            left.rotation = 28.0;
            right.rotation = -28.0;
            left.y = -2.0;
            right.y = -2.0;
        }
    }
    if matches!(
        state,
        BusinessState::Listening | BusinessState::Thinking | BusinessState::Working
    ) {
        let closure = (1.0 - ((time % 4.6 - 3.6) / 0.12).abs()).max(0.0);
        left.height += (4.0 - left.height) * closure;
        right.height += (4.0 - right.height) * closure;
    }
    FaceFrame {
        body,
        left_eye: left,
        right_eye: right,
    }
}

fn blend(from: FaceFrame, to: FaceFrame, amount: f32) -> FaceFrame {
    let lerp = |a, b| a + (b - a) * amount;
    let eye = |a: EyePose, b: EyePose| EyePose {
        x: lerp(a.x, b.x),
        y: lerp(a.y, b.y),
        width: lerp(a.width, b.width),
        height: lerp(a.height, b.height).max(2.0),
        rotation: lerp(a.rotation, b.rotation),
    };
    FaceFrame {
        body: BodyPose {
            x: lerp(from.body.x, to.body.x),
            y: lerp(from.body.y, to.body.y),
            scale: lerp(from.body.scale, to.body.scale),
        },
        left_eye: eye(from.left_eye, to.left_eye),
        right_eye: eye(from.right_eye, to.right_eye),
    }
}
