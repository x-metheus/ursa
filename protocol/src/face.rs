//! Deterministic, allocation-free motion clips and spherical eye projection.

use crate::BusinessState;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BodyPose {
    pub x: f32,
    pub y: f32,
    pub scale_x: f32,
    pub scale_y: f32,
    /// Default-skin contour deformation, bounded to [-1, 1].
    pub morph: f32,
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
/// State changes blend for 100 ms while the new state's clip starts immediately.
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

    /// Interrupt immediately, preserving the displayed pose rather than queuing clips.
    pub fn set_state(&mut self, state: BusinessState, time: f64) {
        if state != self.state {
            self.from = Some(self.sample(time));
            self.state = state;
            self.entered = clock(time);
        }
    }

    pub fn sample(&self, time: f64) -> FaceFrame {
        // Finish before short tool calls and the first speaking/working entrance peaks.
        const TRANSITION_SECONDS: f64 = 0.10;
        let elapsed = (clock(time) - self.entered).max(0.0);
        let target = pose(self.state, elapsed);
        match self.from {
            Some(from) if elapsed == 0.0 => from,
            Some(from) if elapsed < TRANSITION_SECONDS => {
                blend(from, target, ease((elapsed / TRANSITION_SECONDS) as f32))
            }
            _ => target,
        }
    }
}

fn clock(time: f64) -> f64 {
    if time.is_finite() { time.max(0.0) } else { 0.0 }
}

fn ease(amount: f32) -> f32 {
    amount * amount * (3.0 - 2.0 * amount)
}

#[derive(Clone, Copy)]
struct Motion {
    body: BodyPose,
    yaw: f32,
    pitch: f32,
    width: f32,
    height: f32,
    tilt: f32,
}

const REST: BodyPose = BodyPose {
    x: 0.0,
    y: 0.0,
    scale_x: 1.0,
    scale_y: 1.0,
    morph: 0.0,
};
const AWAKE: Motion = Motion {
    body: REST,
    yaw: 0.0,
    pitch: 0.0,
    width: 28.0,
    height: 48.0,
    tilt: 0.0,
};
const OFFLINE: Motion = Motion {
    height: 5.0,
    ..AWAKE
};
const CONNECTING: Motion = Motion {
    height: 25.0,
    ..AWAKE
};
const THINKING: Motion = Motion {
    height: 23.0,
    pitch: 0.145,
    ..AWAKE
};
const WORKING: Motion = Motion {
    height: 35.0,
    pitch: 0.045,
    ..AWAKE
};
const SPEAKING: Motion = Motion {
    height: 38.0,
    ..AWAKE
};
const ERROR: Motion = Motion {
    height: 9.0,
    tilt: 28.0,
    pitch: 0.025,
    ..AWAKE
};

struct Key {
    at: f64,
    pose: Motion,
}

const fn key(at: f64, pose: Motion) -> Key {
    Key { at, pose }
}

struct Clip {
    keys: &'static [Key],
    /// Entry plays once; the remaining keys loop, or the final pose holds.
    loop_from: Option<f64>,
}

impl Clip {
    fn sample(&self, elapsed: f64) -> Motion {
        let end = self.keys[self.keys.len() - 1].at;
        let time = match self.loop_from {
            Some(start) if elapsed >= end => start + (elapsed - start) % (end - start),
            _ => elapsed.min(end),
        };
        for pair in self.keys.windows(2) {
            if time <= pair[1].at {
                let amount = ease(((time - pair[0].at) / (pair[1].at - pair[0].at)) as f32);
                return mix_motion(pair[0].pose, pair[1].pose, amount);
            }
        }
        self.keys[self.keys.len() - 1].pose
    }
}

fn clip(state: BusinessState) -> Clip {
    match state {
        BusinessState::Offline => Clip {
            loop_from: Some(0.6),
            keys: const {
                &[
                    key(0.0, OFFLINE),
                    key(0.6, OFFLINE),
                    key(
                        2.8,
                        Motion {
                            body: BodyPose {
                                y: -1.5,
                                scale_x: 1.008,
                                scale_y: 1.018,
                                morph: 0.10,
                                ..REST
                            },
                            ..OFFLINE
                        },
                    ),
                    key(5.4, OFFLINE),
                ]
            },
        },
        BusinessState::Connecting => Clip {
            loop_from: Some(0.6),
            keys: const {
                &[
                    key(0.0, CONNECTING),
                    key(
                        0.3,
                        Motion {
                            body: BodyPose {
                                y: -2.0,
                                morph: 0.18,
                                ..REST
                            },
                            height: 30.0,
                            ..CONNECTING
                        },
                    ),
                    key(0.6, CONNECTING),
                    key(
                        1.15,
                        Motion {
                            yaw: -0.20,
                            pitch: 0.025,
                            ..CONNECTING
                        },
                    ),
                    key(
                        1.65,
                        Motion {
                            yaw: -0.20,
                            pitch: 0.025,
                            ..CONNECTING
                        },
                    ),
                    key(
                        2.35,
                        Motion {
                            yaw: 0.22,
                            pitch: -0.035,
                            body: BodyPose { x: 1.5, ..REST },
                            ..CONNECTING
                        },
                    ),
                    key(
                        2.95,
                        Motion {
                            yaw: 0.22,
                            pitch: -0.035,
                            body: BodyPose { x: 1.5, ..REST },
                            ..CONNECTING
                        },
                    ),
                    key(3.6, CONNECTING),
                    key(4.0, CONNECTING),
                ]
            },
        },
        BusinessState::Listening => Clip {
            loop_from: Some(0.6),
            keys: const {
                &[
                    key(0.0, AWAKE),
                    key(
                        0.25,
                        Motion {
                            height: 50.0,
                            body: BodyPose {
                                y: -1.5,
                                scale_y: 1.025,
                                morph: 0.22,
                                ..REST
                            },
                            ..AWAKE
                        },
                    ),
                    key(0.6, AWAKE),
                    key(
                        2.4,
                        Motion {
                            yaw: 0.018,
                            pitch: 0.008,
                            ..AWAKE
                        },
                    ),
                    key(
                        4.5,
                        Motion {
                            yaw: -0.014,
                            ..AWAKE
                        },
                    ),
                    key(6.0, AWAKE),
                    key(
                        6.5,
                        Motion {
                            yaw: 0.145,
                            pitch: 0.025,
                            ..AWAKE
                        },
                    ),
                    key(
                        6.85,
                        Motion {
                            yaw: 0.145,
                            pitch: 0.025,
                            ..AWAKE
                        },
                    ),
                    key(7.3, AWAKE),
                    key(9.2, AWAKE),
                ]
            },
        },
        BusinessState::Thinking => Clip {
            loop_from: Some(0.7),
            keys: const {
                &[
                    key(0.0, THINKING),
                    key(
                        0.35,
                        Motion {
                            body: BodyPose {
                                y: -1.0,
                                scale_x: 1.012,
                                scale_y: 0.99,
                                morph: -0.18,
                                ..REST
                            },
                            ..THINKING
                        },
                    ),
                    key(0.7, THINKING),
                    key(
                        1.6,
                        Motion {
                            yaw: -0.095,
                            ..THINKING
                        },
                    ),
                    key(
                        3.5,
                        Motion {
                            yaw: -0.095,
                            ..THINKING
                        },
                    ),
                    key(
                        4.6,
                        Motion {
                            yaw: 0.11,
                            ..THINKING
                        },
                    ),
                    key(
                        6.4,
                        Motion {
                            yaw: 0.11,
                            ..THINKING
                        },
                    ),
                    key(7.7, THINKING),
                ]
            },
        },
        BusinessState::Working => Clip {
            loop_from: Some(0.6),
            keys: const {
                &[
                    key(0.0, WORKING),
                    key(
                        0.25,
                        Motion {
                            body: BodyPose {
                                y: -3.0,
                                scale_x: 0.975,
                                scale_y: 1.035,
                                morph: 0.30,
                                ..REST
                            },
                            ..WORKING
                        },
                    ),
                    key(0.6, WORKING),
                    key(
                        0.95,
                        Motion {
                            yaw: -0.20,
                            body: BodyPose {
                                x: -2.2,
                                y: -1.0,
                                morph: -0.24,
                                ..REST
                            },
                            ..WORKING
                        },
                    ),
                    key(
                        1.2,
                        Motion {
                            yaw: -0.20,
                            body: BodyPose {
                                x: -2.2,
                                y: -1.0,
                                morph: -0.24,
                                ..REST
                            },
                            ..WORKING
                        },
                    ),
                    key(
                        1.75,
                        Motion {
                            yaw: 0.22,
                            pitch: -0.025,
                            body: BodyPose {
                                x: 2.2,
                                y: -2.0,
                                scale_x: 1.025,
                                scale_y: 0.98,
                                morph: 0.32,
                            },
                            ..WORKING
                        },
                    ),
                    key(
                        2.05,
                        Motion {
                            yaw: 0.22,
                            pitch: -0.025,
                            body: BodyPose {
                                x: 2.2,
                                y: -2.0,
                                scale_x: 1.025,
                                scale_y: 0.98,
                                morph: 0.32,
                            },
                            ..WORKING
                        },
                    ),
                    key(
                        2.4,
                        Motion {
                            pitch: 0.09,
                            body: BodyPose {
                                y: 1.5,
                                morph: -0.16,
                                ..REST
                            },
                            ..WORKING
                        },
                    ),
                    key(
                        2.65,
                        Motion {
                            pitch: 0.09,
                            body: BodyPose {
                                y: 1.5,
                                morph: -0.16,
                                ..REST
                            },
                            ..WORKING
                        },
                    ),
                    key(3.0, WORKING),
                ]
            },
        },
        BusinessState::Speaking => Clip {
            loop_from: Some(0.4),
            keys: const {
                &[
                    key(0.0, SPEAKING),
                    key(
                        0.18,
                        Motion {
                            height: 44.0,
                            body: BodyPose {
                                y: -1.2,
                                scale_x: 0.985,
                                scale_y: 1.025,
                                morph: 0.22,
                                ..REST
                            },
                            ..SPEAKING
                        },
                    ),
                    key(0.4, SPEAKING),
                    key(
                        0.62,
                        Motion {
                            width: 29.0,
                            height: 43.0,
                            pitch: 0.018,
                            body: BodyPose {
                                y: 1.0,
                                scale_x: 1.018,
                                scale_y: 0.985,
                                morph: -0.20,
                                ..REST
                            },
                            ..SPEAKING
                        },
                    ),
                    key(
                        0.88,
                        Motion {
                            height: 34.0,
                            ..SPEAKING
                        },
                    ),
                    key(
                        1.08,
                        Motion {
                            width: 29.5,
                            height: 45.0,
                            pitch: 0.035,
                            body: BodyPose {
                                y: 2.0,
                                scale_x: 1.025,
                                scale_y: 0.975,
                                morph: -0.30,
                                ..REST
                            },
                            ..SPEAKING
                        },
                    ),
                    key(
                        1.36,
                        Motion {
                            height: 36.0,
                            ..SPEAKING
                        },
                    ),
                    key(
                        1.6,
                        Motion {
                            height: 42.0,
                            body: BodyPose {
                                y: -1.0,
                                scale_y: 1.02,
                                morph: 0.16,
                                ..REST
                            },
                            ..SPEAKING
                        },
                    ),
                    key(1.85, SPEAKING),
                    key(2.1, SPEAKING),
                ]
            },
        },
        BusinessState::Error => Clip {
            loop_from: None,
            keys: const {
                &[
                    key(0.0, ERROR),
                    key(
                        0.12,
                        Motion {
                            body: BodyPose {
                                x: -4.0,
                                y: -1.0,
                                morph: -0.25,
                                ..REST
                            },
                            ..ERROR
                        },
                    ),
                    key(
                        0.25,
                        Motion {
                            body: BodyPose {
                                x: 4.0,
                                morph: -0.25,
                                ..REST
                            },
                            ..ERROR
                        },
                    ),
                    key(
                        0.4,
                        Motion {
                            body: BodyPose {
                                x: -2.5,
                                y: 1.0,
                                morph: -0.15,
                                ..REST
                            },
                            ..ERROR
                        },
                    ),
                    key(
                        0.7,
                        Motion {
                            body: BodyPose {
                                y: 4.0,
                                scale_x: 1.035,
                                scale_y: 0.94,
                                morph: -0.45,
                                ..REST
                            },
                            ..ERROR
                        },
                    ),
                ]
            },
        },
    }
}

fn mix_body(from: BodyPose, to: BodyPose, amount: f32) -> BodyPose {
    let mix = |a, b| a + (b - a) * amount;
    BodyPose {
        x: mix(from.x, to.x),
        y: mix(from.y, to.y),
        scale_x: mix(from.scale_x, to.scale_x),
        scale_y: mix(from.scale_y, to.scale_y),
        morph: mix(from.morph, to.morph),
    }
}

fn mix_motion(from: Motion, to: Motion, amount: f32) -> Motion {
    let mix = |a, b| a + (b - a) * amount;
    Motion {
        body: mix_body(from.body, to.body, amount),
        yaw: mix(from.yaw, to.yaw),
        pitch: mix(from.pitch, to.pitch),
        width: mix(from.width, to.width),
        height: mix(from.height, to.height),
        tilt: mix(from.tilt, to.tilt),
    }
}

fn pose(state: BusinessState, elapsed: f64) -> FaceFrame {
    let motion = clip(state).sample(elapsed);
    let closure = if matches!(
        state,
        BusinessState::Listening | BusinessState::Thinking | BusinessState::Working
    ) {
        blink(elapsed)
    } else {
        0.0
    };
    let (sy, cy) = motion.yaw.sin_cos();
    let (sp, cp) = motion.pitch.sin_cos();
    let eye = |side: f32| {
        // Rotate the sphere anchor and its horizontal/vertical tangent vectors in 3D.
        let nx = side * 0.4;
        let nz = 0.916_515_1;
        let x = cy * nx + sy * nz;
        let z = -sy * nx + cy * nz;
        let ux = (cy * nz - sy * nx) / nz;
        let uy = sp * (sy * nz + cy * nx) / nz;
        let width = motion.width;
        let height = motion.height + (3.0 - motion.height) * closure;
        let a = width * width * ux * ux;
        let b = width * width * ux * uy;
        let d = width * width * uy * uy + height * height * cp * cp;
        // Eigenvectors of the projected tangent ellipse give its axes and angle.
        let difference = ((a - d) * (a - d) + 4.0 * b * b).sqrt();
        let major = ((a + d + difference) * 0.5).sqrt();
        let minor = ((a + d - difference) * 0.5).max(4.0).sqrt();
        let angle = 0.5 * (2.0 * b).atan2(a - d).to_degrees();
        let (width, height, rotation) = if width >= height {
            (major, minor, angle)
        } else {
            (
                minor,
                major,
                if angle < 0.0 {
                    angle + 90.0
                } else {
                    angle - 90.0
                },
            )
        };
        fit_eye(EyePose {
            x: 100.0 * x,
            y: -100.0 * sp * z,
            width,
            height,
            rotation: rotation - side * motion.tilt,
        })
    };
    FaceFrame {
        body: motion.body,
        left_eye: eye(-1.0),
        right_eye: eye(1.0),
    }
}

fn blink(elapsed: f64) -> f32 {
    // Unevenly spaced single and double blinks form one replayable 17-second clip.
    let time = elapsed % 17.0;
    let mut closure: f32 = 0.0;
    for (center, half_width) in [(3.6, 0.12), (7.85, 0.10), (8.12, 0.10), (13.4, 0.13)] {
        let amount = (1.0 - ((time - center) / half_width).abs()).max(0.0) as f32;
        closure = closure.max(ease(amount));
    }
    closure
}

fn fit_eye(mut eye: EyePose) -> EyePose {
    let (sin, cos) = eye.rotation.to_radians().sin_cos();
    let radius = eye.width.min(eye.height) * 0.5;
    let run = (eye.width - eye.height).abs() * 0.5;
    let (dx, dy) = if eye.width >= eye.height {
        (cos, sin)
    } else {
        (-sin, cos)
    };
    // This rectangle lies inside every default-bear contour, including morph extrema.
    let rx = radius + run * dx.abs();
    let ry = radius + run * dy.abs();
    eye.x = eye.x.clamp(-78.0 + rx, 78.0 - rx);
    eye.y = eye.y.clamp(-33.0 + ry, 30.0 - ry);
    eye
}

fn blend(from: FaceFrame, to: FaceFrame, amount: f32) -> FaceFrame {
    let mix = |a, b| a + (b - a) * amount;
    let eye = |a: EyePose, b: EyePose| {
        fit_eye(EyePose {
            x: mix(a.x, b.x),
            y: mix(a.y, b.y),
            width: mix(a.width, b.width),
            height: mix(a.height, b.height),
            rotation: mix(a.rotation, b.rotation),
        })
    };
    FaceFrame {
        body: mix_body(from.body, to.body, amount),
        left_eye: eye(from.left_eye, to.left_eye),
        right_eye: eye(from.right_eye, to.right_eye),
    }
}

#[cfg(test)]
mod tests {
    use super::FaceAnimation;
    use crate::BusinessState;

    #[test]
    fn face_clip_regression_thinking_changes_its_upward_gaze() {
        let animation = FaceAnimation::new(BusinessState::Thinking);
        let mut leftmost = f32::INFINITY;
        let mut rightmost = f32::NEG_INFINITY;
        for step in 20..160 {
            let frame = animation.sample(f64::from(step) * 0.05);
            let gaze = (frame.left_eye.x + frame.right_eye.x) / 2.0;
            leftmost = leftmost.min(gaze);
            rightmost = rightmost.max(gaze);
            assert!(frame.left_eye.y < -3.0 && frame.right_eye.y < -3.0);
        }
        assert!(rightmost - leftmost > 8.0, "thinking must change direction");
    }

    #[test]
    fn face_clip_regression_turn_foreshortens_the_far_eye() {
        let animation = FaceAnimation::new(BusinessState::Connecting);
        let turned = (0..100)
            .map(|step| animation.sample(f64::from(step) * 0.05))
            .find(|frame| (frame.left_eye.x + frame.right_eye.x).abs() > 12.0)
            .expect("connecting searches to either side");
        assert!(
            (turned.left_eye.width - turned.right_eye.width).abs() > 1.0,
            "a spherical turn must foreshorten the two eyes differently"
        );
    }

    #[test]
    fn face_clip_regression_speaking_eyes_pulse_together() {
        let animation = FaceAnimation::new(BusinessState::Speaking);
        let mut shared_pulses = 0;
        for step in 20..120 {
            let first = animation.sample(f64::from(step) * 0.03);
            let next = animation.sample(f64::from(step + 1) * 0.03);
            let left = next.left_eye.height - first.left_eye.height;
            let right = next.right_eye.height - first.right_eye.height;
            shared_pulses += usize::from(left * right > 0.02);
        }
        assert!(shared_pulses > 40, "speech must have a shared pulse");
    }

    const STATES: [BusinessState; 7] = [
        BusinessState::Offline,
        BusinessState::Connecting,
        BusinessState::Listening,
        BusinessState::Thinking,
        BusinessState::Working,
        BusinessState::Speaking,
        BusinessState::Error,
    ];

    fn distance(a: super::FaceFrame, b: super::FaceFrame) -> f32 {
        let mut maximum: f32 = 0.0;
        for (a, b) in [
            (a.body.x, b.body.x),
            (a.body.y, b.body.y),
            (a.body.scale_x, b.body.scale_x),
            (a.body.scale_y, b.body.scale_y),
            (a.body.morph, b.body.morph),
        ] {
            maximum = maximum.max((a - b).abs());
        }
        for (a, b) in [(a.left_eye, b.left_eye), (a.right_eye, b.right_eye)] {
            maximum = maximum.max((a.x - b.x).abs()).max((a.y - b.y).abs());
            // Compare visible contours; swapping capsule axes also rotates them by 90 degrees.
            let support = |eye: super::EyePose, direction: f32| {
                let axis = eye.rotation + if eye.height > eye.width { 90.0 } else { 0.0 };
                eye.width.min(eye.height) * 0.5
                    + (eye.width - eye.height).abs()
                        * 0.5
                        * (axis.to_radians() - direction).cos().abs()
            };
            for direction in [0.0, 0.4, 0.8, 1.2, 1.6, 2.0, 2.4, 2.8] {
                maximum = maximum.max((support(a, direction) - support(b, direction)).abs());
            }
        }
        maximum
    }

    #[test]
    fn clips_are_replayable_finite_and_keep_capsules_inside_the_bear() {
        for state in STATES {
            let animation = FaceAnimation::new(state);
            for step in 0..3400 {
                let time = f64::from(step) * 0.01;
                let frame = animation.sample(time);
                assert_eq!(frame, animation.sample(time));
                assert!(frame.body.x.is_finite() && frame.body.y.is_finite());
                assert!((0.9..=1.1).contains(&frame.body.scale_x));
                assert!((0.9..=1.1).contains(&frame.body.scale_y));
                assert!((-1.0..=1.0).contains(&frame.body.morph));
                for eye in [frame.left_eye, frame.right_eye] {
                    assert!(
                        [eye.x, eye.y, eye.width, eye.height, eye.rotation]
                            .into_iter()
                            .all(f32::is_finite)
                    );
                    assert!((2.0..=55.0).contains(&eye.width));
                    assert!((2.0..=55.0).contains(&eye.height));
                    let radius = eye.width.min(eye.height) * 0.5;
                    let run = (eye.width - eye.height).abs() * 0.5;
                    let direction = (eye.rotation
                        + if eye.height > eye.width { 90.0 } else { 0.0 })
                    .to_radians();
                    let rx = radius + run * direction.cos().abs();
                    let ry = radius + run * direction.sin().abs();
                    assert!(
                        eye.x - rx >= -78.001 && eye.x + rx <= 78.001,
                        "{state:?} at {time}"
                    );
                    assert!(
                        eye.y - ry >= -33.001 && eye.y + ry <= 30.001,
                        "{state:?} at {time}"
                    );
                }
            }
            for time in [f64::MAX, -1.0, f64::NAN, f64::INFINITY] {
                let frame = animation.sample(time);
                assert!(frame.left_eye.x.is_finite() && frame.right_eye.height.is_finite());
            }
        }
    }

    #[test]
    fn clips_have_continuous_loop_and_blink_seams() {
        for state in STATES {
            let animation = FaceAnimation::new(state);
            for step in 1..3400 {
                let time = f64::from(step) * 0.01;
                assert!(
                    distance(
                        animation.sample(time - 0.00001),
                        animation.sample(time + 0.00001)
                    ) < 0.05,
                    "{state:?} at {time}"
                );
            }
        }
    }

    #[test]
    fn interrupted_transitions_start_at_the_actual_frame_and_discard_old_clips() {
        let mut interrupted = FaceAnimation::new(BusinessState::Offline);
        interrupted.set_state(BusinessState::Listening, 1.0);
        let shown = interrupted.sample(1.09);
        interrupted.set_state(BusinessState::Working, 1.09);
        assert_eq!(interrupted.sample(1.09), shown);
        let shown = interrupted.sample(1.15);
        interrupted.set_state(BusinessState::Thinking, 1.15);
        assert_eq!(interrupted.sample(1.15), shown);
        let target = FaceAnimation::new(BusinessState::Thinking);
        assert!(distance(interrupted.sample(2.15), target.sample(1.0)) < 0.001);
        let shown = interrupted.sample(4.0);
        interrupted.set_state(BusinessState::Thinking, 4.0);
        assert_eq!(
            shown,
            interrupted.sample(4.0),
            "same state must not restart its clip"
        );
    }

    #[test]
    fn real_chat_short_working_state_is_visible_before_it_is_interrupted() {
        let mut animation = FaceAnimation::new(BusinessState::Thinking);
        let entered = 3.150;
        let thinking = animation.sample(entered);
        animation.set_state(BusinessState::Working, entered);
        assert_eq!(animation.sample(entered), thinking);

        // A 259 ms tool call must show open, lowered eyes in its first 120 ms.
        for elapsed in [0.10, 0.12, 0.20] {
            let frame = animation.sample(entered + elapsed);
            for (eye, before) in [
                (frame.left_eye, thinking.left_eye),
                (frame.right_eye, thinking.right_eye),
            ] {
                assert!(eye.height > 32.0, "working must visibly open its eyes");
                assert!(eye.y > before.y + 4.0, "working must lower thinking's gaze");
            }
        }

        let finished = entered + 0.259;
        let working = animation.sample(finished);
        animation.set_state(BusinessState::Thinking, finished);
        assert_eq!(animation.sample(finished), working);
        let resumed = animation.sample(finished + 0.12);
        assert!(resumed.left_eye.height < 26.0 && resumed.right_eye.height < 26.0);
        assert!(resumed.left_eye.y < working.left_eye.y - 4.0);
    }

    #[test]
    fn speaking_entry_pulse_is_visible_after_a_state_switch() {
        let mut animation = FaceAnimation::new(BusinessState::Thinking);
        let entered = 3.150;
        animation.set_state(BusinessState::Speaking, entered);
        assert!(
            (12..=25).any(|step| {
                let frame = animation.sample(entered + f64::from(step) * 0.01);
                frame.left_eye.height > 42.0
                    && frame.right_eye.height > 42.0
                    && frame.body.morph > 0.18
            }),
            "speaking must show its opening eye pulse and contour lift"
        );
    }

    #[test]
    fn thinking_is_restrained_while_working_scans_and_pauses() {
        let thinking = FaceAnimation::new(BusinessState::Thinking);
        let working = FaceAnimation::new(BusinessState::Working);
        let think_gaze = |time| {
            let f = thinking.sample(time);
            (f.left_eye.x + f.right_eye.x) * 0.5
        };
        let work_gaze = |time| {
            let f = working.sample(time);
            (f.left_eye.x + f.right_eye.x) * 0.5
        };
        assert!(
            (think_gaze(1.8) - think_gaze(2.8)).abs() < 0.001,
            "thinking holds its upward gaze"
        );
        assert!(
            (work_gaze(1.0) - work_gaze(1.1)).abs() < 0.001,
            "working pauses after a scan"
        );
        assert!((work_gaze(1.0) - work_gaze(1.8)).abs() > 30.0);
        assert!(working.sample(1.0).left_eye.height > thinking.sample(1.0).left_eye.height + 8.0);
        for state in [BusinessState::Listening, BusinessState::Thinking] {
            let animation = FaceAnimation::new(state);
            assert_eq!(
                animation.sample(1.0).body,
                animation.sample(6.0).body,
                "settled body holds while gaze moves"
            );
        }
    }

    #[test]
    fn blink_clip_contains_uneven_single_and_double_blinks() {
        for state in [
            BusinessState::Listening,
            BusinessState::Thinking,
            BusinessState::Working,
        ] {
            let animation = FaceAnimation::new(state);
            for time in [3.6, 7.85, 8.12, 13.4] {
                assert!(animation.sample(time).left_eye.height < 6.0);
            }
            for time in [3.3, 7.98, 9.0, 13.8] {
                assert!(animation.sample(time).left_eye.height > 18.0);
            }
        }
    }

    #[test]
    fn entry_morphs_and_error_shake_finish_with_a_hold() {
        let listening = FaceAnimation::new(BusinessState::Listening);
        let entry = listening.sample(0.25).body;
        assert!(entry.morph > 0.15 && entry.scale_y > entry.scale_x);
        let error = FaceAnimation::new(BusinessState::Error);
        assert!(error.sample(0.12).body.x < -3.0);
        assert!(error.sample(0.25).body.x > 3.0);
        assert!(error.sample(0.7).body.y > 3.0);
        assert_eq!(error.sample(1.0), error.sample(30.0));
        let offline = FaceAnimation::new(BusinessState::Offline);
        assert!(distance(offline.sample(0.6), offline.sample(2.8)) > 1.0);
    }
}
