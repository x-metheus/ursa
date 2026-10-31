//! Deterministic, allocation-free clip playback and spherical eye projection.
use crate::BusinessState;

mod clips;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BodyPose {
    pub x: f32,
    pub y: f32,
    pub scale_x: f32,
    pub scale_y: f32,
    pub morph: f32,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EyePose {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
    pub rotation: f32,
    pub opacity: f32,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FaceFrame {
    pub body: BodyPose,
    pub left_eye: EyePose,
    pub right_eye: EyePose,
}

const H: f32 = 1. / 120.;
const BLINK_DURATION: f64 = 0.24;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Expression {
    Sleepy,
    Searching,
    Attentive,
    Calm,
    Focus,
    Ponder,
    Busy,
    Concentrate,
    Talk,
    Bright,
    Dazed,
    Worried,
}
impl Expression {
    fn shape(self) -> [f32; 4] {
        match self {
            Self::Sleepy => [28., 5., 5., 0.],
            Self::Searching => [28., 26., 26., 0.],
            Self::Attentive => [30., 50., 50., 0.],
            Self::Calm => [28., 44., 44., 0.],
            Self::Focus => [28., 30., 30., 0.],
            Self::Ponder => [28., 26., 40., 0.],
            Self::Busy => [28., 36., 36., 0.],
            Self::Concentrate => [30., 24., 24., 0.],
            Self::Talk => [28., 40., 40., 0.],
            Self::Bright => [30., 34., 34., 0.],
            Self::Dazed => [26., 10., 10., 28.],
            Self::Worried => [26., 18., 18., 16.],
        }
    }
}
fn default_expression(state: BusinessState) -> Expression {
    match state {
        BusinessState::Offline => Expression::Sleepy,
        BusinessState::Connecting => Expression::Searching,
        BusinessState::Listening => Expression::Attentive,
        BusinessState::Thinking => Expression::Focus,
        BusinessState::Working => Expression::Busy,
        BusinessState::Speaking => Expression::Talk,
        BusinessState::Error => Expression::Dazed,
    }
}
fn gain(state: BusinessState) -> f32 {
    match state {
        BusinessState::Offline => 0.,
        BusinessState::Error => 0.3,
        _ => 1.,
    }
}
fn state_index(state: BusinessState) -> usize {
    match state {
        BusinessState::Offline => 0,
        BusinessState::Connecting => 1,
        BusinessState::Listening => 2,
        BusinessState::Thinking => 3,
        BusinessState::Working => 4,
        BusinessState::Speaking => 5,
        BusinessState::Error => 6,
    }
}

#[derive(Clone, Copy)]
struct Key<const N: usize> {
    at: f64,
    value: [f32; N],
}
#[derive(Clone, Copy)]
enum EventKind {
    Blink,
    SlowBlink,
    Expr(Expression),
}
#[derive(Clone, Copy)]
struct Event {
    at: f64,
    kind: EventKind,
}
struct Clip {
    name: &'static str,
    duration: f64,
    head: &'static [Key<3>],
    body: &'static [Key<5>],
    lids: &'static [Key<1>],
    events: &'static [Event],
}
#[derive(Clone, Copy)]
struct TrackPose {
    head: [f32; 3],
    body: BodyPose,
    lids: f32,
}
impl Clip {
    fn sample(&self, time: f64) -> TrackPose {
        let body = sample_track(self.body, time, [0., 0., 1., 1., 0.]);
        TrackPose {
            head: sample_track(self.head, time, [0.; 3]),
            body: BodyPose {
                x: body[0],
                y: body[1],
                scale_x: body[2],
                scale_y: body[3],
                morph: body[4],
            },
            lids: sample_track(self.lids, time, [0.])[0],
        }
    }
    fn sample_with_turn(&self, time: f64, turn: f32) -> TrackPose {
        let mut pose = self.sample(time);
        pose.head[0] *= turn;
        pose.head[2] *= turn.signum();
        pose
    }
}
fn sample_track<const N: usize>(keys: &[Key<N>], time: f64, default: [f32; N]) -> [f32; N] {
    let mut previous = Key {
        at: 0.,
        value: default,
    };
    let mut result = default;
    let mut found = false;
    for key in keys {
        if !found {
            if time < key.at {
                let amount = ease(((time - previous.at) / (key.at - previous.at)) as f32);
                result = mix_array(previous.value, key.value, amount);
                found = true;
            } else {
                result = key.value;
                previous = *key;
            }
        }
    }
    result
}
fn ease(t: f32) -> f32 {
    let t = t.clamp(0., 1.);
    t * t * (3. - 2. * t)
}
fn mix_array<const N: usize>(a: [f32; N], b: [f32; N], t: f32) -> [f32; N] {
    core::array::from_fn(|i| a[i] + (b[i] - a[i]) * t)
}
fn mix_pose(a: TrackPose, b: TrackPose, t: f32) -> TrackPose {
    let mix = |x, y| x + (y - x) * t;
    TrackPose {
        head: mix_array(a.head, b.head, t),
        body: BodyPose {
            x: mix(a.body.x, b.body.x),
            y: mix(a.body.y, b.body.y),
            scale_x: mix(a.body.scale_x, b.body.scale_x),
            scale_y: mix(a.body.scale_y, b.body.scale_y),
            morph: mix(a.body.morph, b.body.morph),
        },
        lids: mix(a.lids, b.lids),
    }
}
fn needs_bridge(a: TrackPose, b: TrackPose) -> bool {
    a.head.iter().zip(b.head).any(|(a, b)| (a - b).abs() >= 3.)
        || (a.body.x - b.body.x).abs() >= 1.
        || (a.body.y - b.body.y).abs() >= 1.
        || (a.body.scale_x - b.body.scale_x).abs() >= 0.01
        || (a.body.scale_y - b.body.scale_y).abs() >= 0.01
        || (a.body.morph - b.body.morph).abs() >= 0.03
        || (a.lids - b.lids).abs() >= 0.05
}

// Uniform x samples of cubic-bezier(0.4, 0, 0.2, 1), solved offline.
#[allow(clippy::excessive_precision)]
const BRIDGE_LUT: [f32; 64] = [
    0.000000000,
    0.000541630,
    0.002237921,
    0.005206991,
    0.009583436,
    0.015520722,
    0.023193662,
    0.032800724,
    0.044565652,
    0.058737493,
    0.075587433,
    0.095399932,
    0.118454394,
    0.144992683,
    0.175168298,
    0.208977521,
    0.246183990,
    0.286264539,
    0.328414503,
    0.371636024,
    0.414889937,
    0.457251740,
    0.498013256,
    0.536710376,
    0.573095227,
    0.607083718,
    0.638701990,
    0.668042887,
    0.695234840,
    0.720421420,
    0.743748802,
    0.765358549,
    0.785383839,
    0.803947776,
    0.821162942,
    0.837131647,
    0.851946536,
    0.865691367,
    0.878441838,
    0.890266392,
    0.901226984,
    0.911379779,
    0.920775783,
    0.929461405,
    0.937478958,
    0.944867098,
    0.951661218,
    0.957893786,
    0.963594651,
    0.968791311,
    0.973509141,
    0.977771610,
    0.981600457,
    0.985015861,
    0.988036582,
    0.990680087,
    0.992962673,
    0.994899563,
    0.996505000,
    0.997792328,
    0.998774071,
    0.999461992,
    0.999867160,
    1.000000000,
];
fn bridge_ease(t: f32) -> f32 {
    let x = t.clamp(0., 1.) * 63.;
    let i = (x as usize).min(62);
    BRIDGE_LUT[i] + (BRIDGE_LUT[i + 1] - BRIDGE_LUT[i]) * (x - i as f32)
}
#[derive(Clone, Copy)]
struct Bridge {
    from: TrackPose,
    to: TrackPose,
    elapsed: f64,
    duration: f64,
    reduced: bool,
}

#[derive(Clone, Copy)]
struct Spring {
    value: f32,
    velocity: f32,
    target: f32,
}
impl Spring {
    fn new(value: f32) -> Self {
        Self {
            value,
            velocity: 0.,
            target: value,
        }
    }
    fn step(&mut self, omega: f32) {
        self.velocity +=
            (-2. * omega * self.velocity - omega * omega * (self.value - self.target)) * H;
        self.value += self.velocity * H;
        if !self.value.is_finite() || !self.velocity.is_finite() {
            self.value = self.target;
            self.velocity = 0.;
        }
    }
}
fn splitmix32(state: &mut u32) -> f32 {
    *state = state.wrapping_add(0x9E37_79B9);
    let mut z = *state;
    z = (z ^ (z >> 16)).wrapping_mul(0x85EB_CA6B);
    z = (z ^ (z >> 13)).wrapping_mul(0xC2B2_AE35);
    // Rounding the largest u32 values to f32 can otherwise produce 1.0.
    ((z ^ (z >> 16)) as f32 / 4_294_967_296.).min(f32::from_bits(0x3f7f_ffff))
}
fn working_turn(clip: &Clip, rng: &mut u32) -> f32 {
    if clip.name != "W_B" {
        return 1.;
    }
    let direction = if splitmix32(rng) < 0.5 { -1. } else { 1. };
    // 65° leaves the far eye hidden even against the ±0.06 rad gaze drift.
    direction * (65. + 3. * splitmix32(rng)) / 62.
}
#[derive(Clone, Copy)]
struct Bag {
    order: [usize; 3],
    index: usize,
    last: usize,
}
impl Bag {
    const EMPTY: Self = Self {
        order: [0, 1, 2],
        index: 3,
        last: 3,
    };
    fn next(&mut self, rng: &mut u32) -> usize {
        if self.index == 3 {
            self.order = [0, 1, 2];
            for i in (1..3).rev() {
                let j = ((splitmix32(rng) * (i + 1) as f32) as usize).min(i);
                self.order.swap(i, j);
            }
            if self.order[0] == self.last {
                self.order.swap(0, 1);
            }
            self.index = 0;
        }
        let result = self.order[self.index];
        self.index += 1;
        self.last = result;
        result
    }
}
#[derive(Clone, Copy)]
struct Blink {
    start: f64,
    duration: f64,
    peak_applied: bool,
}
impl Blink {
    fn scale(self, clock: f64) -> f32 {
        let tau = ((clock - self.start) / self.duration).clamp(0., 1.) as f32;
        if tau < 0.45 {
            1. - 0.94 * ease(tau / 0.45)
        } else {
            let u = (tau - 0.45) / 0.55;
            let open = if u < 0.7 {
                1.06 * (1. - (1. - u / 0.7).powi(2))
            } else {
                1.06 - 0.06 * ease((u - 0.7) / 0.3)
            };
            0.06 + 0.94 * open
        }
    }
}
fn slot_blinks(seed: u32, slot: u32) -> [Option<f64>; 2] {
    let mixed = seed ^ slot.wrapping_mul(0x27D4_EB2F);
    let mut first = mixed;
    let mut second = mixed ^ 0x68E3_1DA4;
    let start = f64::from(slot) * 3.2 + 0.4 + f64::from(splitmix32(&mut first));
    [
        Some(start),
        if splitmix32(&mut second) < 0.15 {
            Some(start + 0.32)
        } else {
            None
        },
    ]
}

/// Stateful playback. State changes take effect on the next `advance` call.
pub struct FaceAnimation {
    state: BusinessState,
    pending_state: Option<BusinessState>,
    seed: u32,
    rng: u32,
    working_rng: u32,
    working_turn: f32,
    bag: [Bag; 7],
    clock: f64,
    schedule_clock: f64,
    clip: &'static Clip,
    clip_time: f64,
    event_index: usize,
    displayed: TrackPose,
    bridge: Option<Bridge>,
    shape: [Spring; 4],
    expression: Expression,
    pending_expression: Option<Expression>,
    gaze_gain: Spring,
    active_blink: Option<Blink>,
    last_blink_start: f64,
    reduced: bool,
    #[cfg(test)]
    scheduled_starts: Vec<f64>,
    #[cfg(test)]
    all_starts: Vec<(f64, f64)>,
    #[cfg(test)]
    iterations: usize,
}
impl FaceAnimation {
    pub fn new(state: BusinessState, seed: u32) -> Self {
        Self::at_clock(state, seed, 0.)
    }
    fn at_clock(state: BusinessState, seed: u32, clock: f64) -> Self {
        let expression = default_expression(state);
        let mut rng = seed;
        let mut bag = [Bag::EMPTY; 7];
        let clip = if state == BusinessState::Error {
            &clips::ERROR_ENTRY
        } else {
            &clips::clips(state)[bag[state_index(state)].next(&mut rng)]
        };
        let clip_time = f64::from(splitmix32(&mut rng)) * clip.duration;
        let mut working_rng = seed ^ 0xA511_E9B3;
        let working_turn = working_turn(clip, &mut working_rng);
        let mut animation = Self {
            state,
            pending_state: None,
            seed,
            rng,
            working_rng,
            working_turn,
            bag,
            clock,
            schedule_clock: clock,
            clip,
            clip_time,
            event_index: 0,
            displayed: clip.sample_with_turn(clip_time, working_turn),
            bridge: None,
            shape: expression.shape().map(Spring::new),
            expression,
            pending_expression: None,
            gaze_gain: Spring::new(gain(state)),
            active_blink: None,
            last_blink_start: f64::NEG_INFINITY,
            reduced: false,
            #[cfg(test)]
            scheduled_starts: Vec::new(),
            #[cfg(test)]
            all_starts: Vec::new(),
            #[cfg(test)]
            iterations: 0,
        };
        // Events before a random starting phase establish expression, without replaying old blinks.
        while animation.event_index < clip.events.len()
            && clip.events[animation.event_index].at <= clip_time
        {
            if let EventKind::Expr(expression) = clip.events[animation.event_index].kind {
                animation.request_expression(expression, clock);
            }
            animation.event_index += 1;
        }
        animation
    }
    #[cfg(test)]
    pub fn with_clock(state: BusinessState, seed: u32, clock: f64) -> Self {
        Self::at_clock(
            state,
            seed,
            if clock.is_finite() { clock.max(0.) } else { 0. },
        )
    }
    pub fn set_state(&mut self, state: BusinessState) {
        if state != self.state {
            self.pending_state = Some(state);
        }
    }
    pub fn blink(&mut self) {
        self.try_blink(self.clock, BLINK_DURATION, false);
    }
    /// Permanently use the lower-cost, 300 ms ease-out bridge for this instance.
    pub fn set_reduced_quality(&mut self) {
        if self.reduced {
            return;
        }
        self.reduced = true;
        if let Some(bridge) = self.bridge {
            self.make_bridge(bridge.to, self.state == BusinessState::Error);
        }
    }
    pub fn advance(&mut self, dt: f32) {
        #[cfg(test)]
        {
            self.iterations = 0;
        }
        let dt = if dt.is_nan() { 0. } else { dt.clamp(0., 0.1) };
        if let Some(state) = self.pending_state.take() {
            self.state = state;
            self.gaze_gain.target = gain(state);
            self.request_expression(default_expression(state), self.clock);
            self.load_clip(state == BusinessState::Error, self.clock);
        }
        // Even a zero advance runs one fixed spring substep, as specified by max(1, ceil(dt/h)).
        let steps = (dt / H).ceil().max(1.) as usize;
        let delta = f64::from(dt) / steps as f64;
        for _ in 0..steps {
            let old_clock = self.clock;
            let next_clock = old_clock + delta;
            self.update_blink(old_clock);
            self.advance_tracks(delta, old_clock);
            self.dispatch_schedule(next_clock);
            self.update_blink(next_clock);
            self.clock = next_clock;
            self.gaze_gain.step(10.);
            for spring in &mut self.shape {
                spring.step(11.);
            }
            #[cfg(test)]
            {
                self.iterations += 5;
            }
        }
    }
    pub fn frame(&self) -> FaceFrame {
        let t = self.clock;
        let tau = core::f64::consts::TAU;
        let dyaw = 0.045 * (tau * t / 9.7).sin() + 0.015 * (tau * t / 4.1 + 1.3).sin();
        let dpitch = 0.035 * (tau * t / 8.3 + 0.7).sin() + 0.010 * (tau * t / 3.3 + 2.1).sin();
        let yaw = self.displayed.head[0].to_radians() + dyaw as f32 * self.gaze_gain.value;
        let pitch = self.displayed.head[1].to_radians() + dpitch as f32 * self.gaze_gain.value;
        let roll = self.displayed.head[2];
        let blink = self.active_blink.map_or(1., |blink| blink.scale(t));
        let k = blink * (1. - 0.58 * self.displayed.lids);
        project(
            self.displayed.body,
            yaw,
            pitch,
            roll,
            self.shape.map(|s| s.value),
            k,
        )
    }
    fn make_bridge(&mut self, target: TrackPose, entering_error: bool) {
        self.bridge = if needs_bridge(self.displayed, target) {
            Some(Bridge {
                from: self.displayed,
                to: target,
                elapsed: 0.,
                duration: if entering_error {
                    0.12
                } else if self.reduced {
                    0.30
                } else {
                    0.35
                },
                reduced: self.reduced,
            })
        } else {
            self.displayed = target;
            None
        };
    }
    fn load_clip(&mut self, entry: bool, at: f64) {
        self.clip = if entry {
            &clips::ERROR_ENTRY
        } else {
            &clips::clips(self.state)[self.bag[state_index(self.state)].next(&mut self.rng)]
        };
        self.working_turn = working_turn(self.clip, &mut self.working_rng);
        self.clip_time = 0.;
        self.event_index = 0;
        let target = self.sample_clip(0.);
        self.make_bridge(target, entry);
        if self.bridge.is_none() {
            self.dispatch_events(0., at);
        }
    }
    fn advance_tracks(&mut self, mut dt: f64, clock: f64) {
        let mut start_clock = clock;
        if let Some(mut bridge) = self.bridge {
            let elapsed = dt.min((bridge.duration - bridge.elapsed).max(0.));
            bridge.elapsed += elapsed;
            let t = (bridge.elapsed / bridge.duration) as f32;
            let amount = if bridge.reduced {
                1. - (1. - t).powi(3)
            } else {
                bridge_ease(t)
            };
            self.displayed = mix_pose(bridge.from, bridge.to, amount);
            dt -= elapsed;
            start_clock += elapsed;
            if bridge.elapsed < bridge.duration {
                self.bridge = Some(bridge);
                return;
            }
            self.displayed = bridge.to;
            self.bridge = None;
            self.dispatch_events(0., start_clock);
        }
        let old = self.clip_time;
        let until_end = self.clip.duration - old;
        let advance = dt.min(until_end);
        self.clip_time = (old + advance).min(self.clip.duration);
        self.dispatch_events(self.clip_time, start_clock - old);
        self.displayed = self.sample_clip(self.clip_time);
        if dt >= until_end {
            // maxAdvance is 0.1s; the shortest clip is 1.2s, so at most one change is possible.
            self.load_clip(false, start_clock + until_end);
            let remaining = dt - until_end;
            if remaining > 0. {
                self.advance_tracks(remaining, start_clock + until_end);
            }
        }
    }
    fn sample_clip(&mut self, time: f64) -> TrackPose {
        #[cfg(test)]
        {
            self.iterations += self.clip.head.len() + self.clip.body.len() + self.clip.lids.len();
        }
        self.clip.sample_with_turn(time, self.working_turn)
    }
    fn dispatch_events(&mut self, through: f64, origin: f64) {
        while self.event_index < self.clip.events.len() {
            let event = self.clip.events[self.event_index];
            if event.at > through {
                break;
            }
            self.event_index += 1;
            let at = origin + event.at;
            self.dispatch_schedule(at);
            self.update_blink(at);
            match event.kind {
                EventKind::Blink => {
                    self.try_blink(at, BLINK_DURATION, false);
                }
                EventKind::SlowBlink => {
                    self.try_blink(at, 0.48, false);
                }
                EventKind::Expr(expression) => self.request_expression(expression, at),
            }
        }
    }
    fn request_expression(&mut self, expression: Expression, at: f64) {
        self.update_blink(at);
        if expression == self.expression {
            self.pending_expression = None;
            return;
        }
        self.pending_expression = Some(expression);
        if self.active_blink.is_none() {
            self.try_blink(at, BLINK_DURATION, true);
        }
    }
    fn update_blink(&mut self, at: f64) {
        if let Some(mut blink) = self.active_blink {
            if !blink.peak_applied && at >= blink.start + 0.45 * blink.duration {
                blink.peak_applied = true;
                if let Some(expression) = self.pending_expression.take() {
                    self.expression = expression;
                    for (spring, target) in self.shape.iter_mut().zip(expression.shape()) {
                        spring.target = target;
                    }
                }
                self.active_blink = Some(blink);
            }
            if at >= blink.start + blink.duration {
                self.active_blink = None;
                if self.pending_expression.is_some() {
                    self.try_blink(blink.start + blink.duration, BLINK_DURATION, true);
                }
            }
        } else if self.pending_expression.is_some() {
            self.try_blink(at, BLINK_DURATION, true);
        }
    }
    fn try_blink(&mut self, at: f64, duration: f64, expression: bool) -> bool {
        if self.active_blink.is_some() || (!expression && at - self.last_blink_start < 0.5) {
            return false;
        }
        // Fixed scheduled slots have priority: defer expression blinks and skip commands that would overlap them.
        if gain(self.state) == 1. {
            let slot = (at / 3.2).floor() as u32;
            for n in [slot, slot.wrapping_add(1)] {
                #[cfg(test)]
                {
                    self.iterations += 2;
                }
                for start in slot_blinks(self.seed, n).into_iter().flatten() {
                    if start < at + duration && start + BLINK_DURATION > at {
                        return false;
                    }
                }
            }
        }
        self.start_blink(at, duration, false);
        true
    }
    fn start_blink(&mut self, at: f64, duration: f64, scheduled: bool) {
        self.active_blink = Some(Blink {
            start: at,
            duration,
            peak_applied: false,
        });
        self.last_blink_start = at;
        #[cfg(test)]
        {
            self.all_starts.push((at, duration));
            if scheduled {
                self.scheduled_starts.push(at);
            }
        }
        #[cfg(not(test))]
        let _ = scheduled;
    }
    fn dispatch_schedule(&mut self, through: f64) {
        let old = self.schedule_clock;
        if through < old {
            return;
        }
        self.schedule_clock = through;
        let slot = (through / 3.2).floor() as u32;
        // Two slots cover a crossed boundary, with a fixed four-start upper bound.
        for n in [slot.checked_sub(1), Some(slot)] {
            let Some(n) = n else {
                continue;
            };
            #[cfg(test)]
            {
                self.iterations += 2;
            }
            for start in slot_blinks(self.seed, n).into_iter().flatten() {
                if start > old && start <= through && gain(self.state) == 1. {
                    self.update_blink(start);
                    if self.active_blink.is_none() {
                        self.start_blink(start, BLINK_DURATION, true);
                    }
                }
            }
        }
    }
    /// Actual scheduled blink starts only; clip/command/expression blinks are excluded.
    #[cfg(test)]
    pub fn blink_starts(&self) -> &[f64] {
        &self.scheduled_starts
    }
    #[cfg(test)]
    pub fn all_blink_starts(&self) -> &[(f64, f64)] {
        &self.all_starts
    }
    #[cfg(test)]
    pub fn iteration_count(&self) -> usize {
        self.iterations
    }
}

fn project(body: BodyPose, yaw: f32, pitch: f32, roll: f32, shape: [f32; 4], k: f32) -> FaceFrame {
    let (sy, cy) = yaw.sin_cos();
    let (sp, cp) = pitch.sin_cos();
    let (sr, cr) = roll.to_radians().sin_cos();
    let eye = |side: f32, height: f32| {
        // Preserve the sphere anchors and tangent-plane projection of the original bear.
        let nx = side * 0.4;
        let nz = 0.916_515_1;
        let x = cy * nx + sy * nz;
        let z = -sy * nx + cy * nz;
        let ux = (cy * nz - sy * nx) / nz;
        let uy = sp * (sy * nz + cy * nx) / nz;
        let width = shape[0];
        let a = width * width * ux * ux;
        let b = width * width * ux * uy * k;
        let d = k * k * (width * width * uy * uy + height * height * cp * cp);
        let difference = ((a - d) * (a - d) + 4. * b * b).sqrt();
        let major = ((a + d + difference) * 0.5).max(4.).sqrt();
        let minor = ((a + d - difference) * 0.5).max(4.).sqrt();
        let angle = 0.5 * (2. * b).atan2(a - d).to_degrees();
        // Preserve width/height semantics near a front-facing eye while the vertical squash crosses unity.
        let (width, height, rotation) = if a >= d {
            (major, minor, angle)
        } else {
            (
                minor,
                major,
                if angle < 0. { angle + 90. } else { angle - 90. },
            )
        };
        let px = 100. * x;
        let py = -100. * sp * z;
        fit_eye(EyePose {
            x: cr * px - sr * py,
            y: sr * px + cr * py,
            width,
            height,
            rotation: rotation - side * shape[3] + roll,
            opacity: ((z - 0.10) / 0.25).clamp(0., 1.),
        })
    };
    FaceFrame {
        body,
        left_eye: eye(-1., shape[1]),
        right_eye: eye(1., shape[2]),
    }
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
    let rx = radius + run * dx.abs();
    let ry = radius + run * dy.abs();
    eye.x = eye.x.clamp(-78. + rx, 78. - rx);
    eye.y = eye.y.clamp(-33. + ry, 30. - ry);
    eye
}

#[cfg(test)]
mod tests;
