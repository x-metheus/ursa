//! 用版本号唤醒线程复查共享状态。

use std::sync::{Condvar, Mutex};
use std::time::Duration;

/// 设备链路等待使用的通知。
pub static NOTIFY: Notify = Notify::new();

/// 可供多个等待者共享的版本通知。
#[derive(Debug)]
pub struct Notify {
    version: Mutex<u64>,
    changed: Condvar,
}

impl Notify {
    const fn new() -> Self {
        Self {
            version: Mutex::new(0),
            changed: Condvar::new(),
        }
    }

    /// 推进版本并唤醒所有等待者。
    pub fn notify(&self) {
        let mut version = self.version.lock().expect("wake version");
        *version = version.wrapping_add(1);
        self.changed.notify_all();
    }

    /// 读取版本以便随后复查状态及等待。
    pub fn version(&self) -> u64 {
        *self.version.lock().expect("wake version")
    }

    /// 等到版本改变或超时，返回观察到的版本。
    pub fn wait(&self, seen: u64, timeout: Duration) -> u64 {
        let version = self.version.lock().expect("wake version");
        let (version, _) = self
            .changed
            .wait_timeout_while(version, timeout, |version| *version == seen)
            .expect("wake version");
        *version
    }
}

#[cfg(test)]
mod tests {
    use super::Notify;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    const DEADLINE: Duration = Duration::from_secs(2);

    #[test]
    fn heartbeat_wait_returns_the_new_version() {
        let notify = Notify::new();
        let seen = notify.version();
        thread::scope(|scope| {
            let (ready, waiting) = mpsc::channel();
            let notify = &notify;
            let waiter = scope.spawn(move || {
                ready.send(()).unwrap();
                notify.wait(seen, DEADLINE)
            });
            waiting.recv_timeout(DEADLINE).unwrap();
            notify.notify();
            assert_eq!(waiter.join().unwrap(), seen + 1);
        });
    }

    #[test]
    fn timeout_returns_the_unchanged_version() {
        let notify = Notify::new();
        let seen = notify.version();
        let timeout = Duration::from_millis(10);
        let started = Instant::now();
        assert_eq!(notify.wait(seen, timeout), seen);
        assert!(started.elapsed() >= timeout);
    }

    #[test]
    fn observes_notifications_between_snapshot_and_wait() {
        let notify = Notify::new();
        let seen = notify.version();
        notify.notify();
        let started = Instant::now();
        assert_eq!(notify.wait(seen, DEADLINE), seen + 1);
        assert!(
            started.elapsed() < DEADLINE,
            "wait missed the published notification"
        );
    }

    #[test]
    fn notification_wakes_all_waiters() {
        let notify = Notify::new();
        let seen = notify.version();
        thread::scope(|scope| {
            let (ready, waiting) = mpsc::channel();
            let (observed, complete) = mpsc::channel();
            for _ in 0..3 {
                let ready = ready.clone();
                let observed = observed.clone();
                let notify = &notify;
                scope.spawn(move || {
                    ready.send(()).unwrap();
                    let started = Instant::now();
                    let version = notify.wait(seen, DEADLINE);
                    observed.send((version, started.elapsed())).unwrap();
                });
            }
            for _ in 0..3 {
                waiting.recv_timeout(DEADLINE).unwrap();
            }
            notify.notify();
            for _ in 0..3 {
                let (version, elapsed) = complete.recv_timeout(DEADLINE).unwrap();
                assert_eq!(version, seen + 1);
                assert!(elapsed < DEADLINE);
            }
        });
    }
}
