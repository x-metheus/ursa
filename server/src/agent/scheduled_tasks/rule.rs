use std::io;

use chrono::{DateTime, Local, NaiveTime, TimeDelta, TimeZone, Utc};
use chrono_tz::Tz;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Rule {
    /// Run once, this many seconds from acceptance.
    Delay {
        #[schemars(range(min = 1))]
        seconds: u32,
    },
    /// Repeat at this fixed number of seconds from acceptance, including across DST.
    Interval {
        #[schemars(range(min = 1))]
        seconds: u32,
    },
    /// Repeat once a day at this wall-clock time.
    LocalDaily {
        #[schemars(range(max = 23))]
        hour: u8,
        #[schemars(range(max = 59))]
        minute: u8,
        /// Optional IANA zone (e.g. America/New_York). Defaults to the server's local zone.
        timezone: Option<String>,
    },
}

impl Rule {
    pub(super) fn first_after(&self, now: DateTime<Utc>) -> io::Result<DateTime<Utc>> {
        match self {
            Self::Delay { seconds } | Self::Interval { seconds } => {
                if *seconds == 0 {
                    return Err(invalid("seconds must be greater than zero"));
                }
                now.checked_add_signed(TimeDelta::seconds(i64::from(*seconds)))
                    .ok_or_else(out_of_range)
            }
            Self::LocalDaily {
                hour,
                minute,
                timezone,
            } => {
                let time = NaiveTime::from_hms_opt((*hour).into(), (*minute).into(), 0)
                    .ok_or_else(|| invalid("invalid local hour or minute"))?;
                match timezone {
                    Some(name) => {
                        let zone = name
                            .parse::<Tz>()
                            .map_err(|_| invalid("invalid IANA timezone"))?;
                        local_daily(zone, time, now)
                    }
                    None => local_daily(Local, time, now),
                }
            }
        }
    }

    pub(super) fn advance(
        &self,
        due: DateTime<Utc>,
        at_or_after: DateTime<Utc>,
    ) -> io::Result<Option<DateTime<Utc>>> {
        let next = match self {
            Self::Delay { .. } => return Ok(None),
            Self::Interval { seconds } => {
                let period_ms = i64::from(*seconds) * 1_000;
                let elapsed = (at_or_after - due).num_milliseconds();
                let periods = ((elapsed + period_ms - 1) / period_ms).max(1);
                due.checked_add_signed(TimeDelta::milliseconds(periods * period_ms))
                    .ok_or_else(out_of_range)?
            }
            Self::LocalDaily { .. } => {
                // Include a wall-clock trigger exactly at recovery time, but never reuse due.
                let threshold = at_or_after
                    .checked_sub_signed(TimeDelta::milliseconds(1))
                    .unwrap_or(due)
                    .max(due);
                self.first_after(threshold)?
            }
        };
        Ok(Some(next))
    }
}

fn local_daily<T: TimeZone>(
    zone: T,
    time: NaiveTime,
    after: DateTime<Utc>,
) -> io::Result<DateTime<Utc>> {
    let mut day = after.with_timezone(&zone).date_naive();
    loop {
        // A nonexistent wall time skips that date. An ambiguous time runs at its earlier instant.
        if let Some(local) = zone.from_local_datetime(&day.and_time(time)).earliest() {
            let candidate = local.to_utc();
            if candidate > after {
                return Ok(candidate);
            }
        }
        day = day.succ_opt().ok_or_else(out_of_range)?;
    }
}

pub(super) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn out_of_range() -> io::Error {
    invalid("schedule date is out of range")
}
