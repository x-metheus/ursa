//! 音频、按键和传输适配器共用的设备会话句柄。

use std::sync::Mutex;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::{Session, Uplink, UplinkKind};
use crate::wake::NOTIFY;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);

pub(crate) struct Device {
    session: Mutex<Session>,
    mute: fn() -> u64,
}

impl Device {
    /// 就绪条件无截止时间时，保留一次低频复查。
    pub(crate) const IDLE_WAIT: Duration = Duration::from_secs(30);

    pub(crate) fn new(mute: fn() -> u64) -> Self {
        Self {
            session: Mutex::new(Session::new()),
            mute,
        }
    }

    pub(crate) fn with_session<T>(&self, read: impl FnOnce(&mut Session) -> T) -> T {
        read(&mut self.session.lock().expect("voice session"))
    }

    /// 应用生产者事件，状态变化和唤醒版本一起在会话锁下发布。
    pub(crate) fn update(&self, event: impl FnOnce(&mut Session, fn() -> u64) -> bool) -> bool {
        self.with_session(|session| {
            let changed = event(session, self.mute);
            if changed {
                NOTIFY.notify();
            }
            changed
        })
    }

    #[cfg(target_os = "espidf")]
    pub(crate) fn publish_network_change(&self, publish: impl FnOnce() -> bool) {
        self.update(|_, _| publish());
    }

    pub(crate) fn begin_connection(&self, correlation_id: Uuid) -> u64 {
        self.with_session(|session| {
            let connection = session.begin_connection(correlation_id, self.mute);
            NOTIFY.notify();
            connection
        })
    }

    /// 驱动当前连接的唯一写者，适配器同步完成每一帧的物理写入。
    pub(crate) fn run_link(
        &self,
        connection: u64,
        started: Instant,
        network_ready: impl Fn() -> bool,
        mut send: impl FnMut(Uplink) -> bool,
    ) {
        loop {
            let mut session = self.session.lock().expect("voice session");
            // 版本与谓词在同一把会话锁下读取。所有生产者（包括 Wi-Fi 和地址）
            // 在该锁下发布状态及版本。解锁到等待之间发生的通知会使 wait 立即返回。
            let seen = NOTIFY.version();
            if !session.is_current(connection) || !network_ready() {
                break;
            }
            let timeout = if session.linked {
                Self::IDLE_WAIT
            } else {
                CONNECT_TIMEOUT.saturating_sub(started.elapsed())
            };
            let frame = session.begin_send_milestone(connection);
            drop(session);
            if let Some((frame, milestone)) = frame {
                if !send(frame) {
                    log::error!(
                        "语音上行发送失败 connection={} epoch={} segment={}",
                        milestone.connection,
                        milestone.epoch,
                        milestone.segment.unwrap_or(0),
                    );
                    break;
                }
                let kind = match milestone.kind {
                    UplinkKind::AcquireFloor => "AcquireFloor",
                    UplinkKind::CommitFloor => "CommitFloor",
                    UplinkKind::CancelFloor => "CancelFloor",
                    UplinkKind::PlaybackAck => "PlaybackAck",
                    UplinkKind::Audio => continue,
                };
                log::info!(
                    "上行 {} 已发送 connection={} epoch={} segment={} rx_dropped={} tx_underruns={}",
                    kind,
                    milestone.connection,
                    milestone.epoch,
                    milestone.segment.unwrap_or(0),
                    milestone.rx_dropped,
                    milestone.tx_underruns
                );
            } else if timeout.is_zero() {
                break;
            } else {
                NOTIFY.wait(seen, timeout);
            }
        }
    }
}
