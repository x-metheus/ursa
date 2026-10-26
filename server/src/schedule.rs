//! Task time rules; timestamps are milliseconds since the Unix epoch.

use chrono::{Datelike, Days, Local, NaiveDate, Offset, TimeZone};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Schedule(Rule);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Rule {
    Once(u64),
    Every(u64),
    Cron(Cron),
}

impl Schedule {
    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        if let Some(span) = text.strip_prefix("in ") {
            return milliseconds(span).map(|span| Self(Rule::Once(span)));
        }
        if let Some(span) = text.strip_prefix("every ") {
            return milliseconds(span).map(|span| Self(Rule::Every(span)));
        }
        Cron::parse(text).map(|cron| Self(Rule::Cron(cron)))
    }

    pub(crate) fn next(&self, previous: Option<u64>, now: u64) -> Option<u64> {
        self.next_in(previous, now, &Local)
    }

    fn next_in<T: TimeZone>(&self, previous: Option<u64>, now: u64, timezone: &T) -> Option<u64> {
        match (&self.0, previous) {
            (Rule::Once(span) | Rule::Every(span), None) => now.checked_add(*span),
            (Rule::Once(_), Some(_)) => None,
            (Rule::Every(span), Some(previous)) => {
                let skipped = now.saturating_sub(previous) / span;
                previous.checked_add(span.checked_mul(skipped.checked_add(1)?)?)
            }
            (Rule::Cron(cron), _) => cron.after(previous.unwrap_or(now).max(now), timezone),
        }
    }
}

fn milliseconds(span: &str) -> Result<u64, String> {
    let span = span.trim();
    let digits = span
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(span.len());
    let (count, unit) = span.split_at(digits);
    let count: u64 = count
        .parse()
        .map_err(|_| format!("`{span}` is not a duration such as 30m"))?;
    let multiplier = match unit.trim() {
        "s" | "sec" | "secs" | "second" | "seconds" => 1_000,
        "m" | "min" | "mins" | "minute" | "minutes" => 60_000,
        "h" | "hour" | "hours" => 3_600_000,
        "d" | "day" | "days" => 86_400_000,
        unit => return Err(format!("`{unit}` is not a duration unit: use s, m, h or d")),
    };
    count
        .checked_mul(multiplier)
        .filter(|span| *span > 0)
        .ok_or_else(|| format!("`{span}` must be a positive, representable duration"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Cron {
    minutes: u64,
    hours: u64,
    days: u64,
    months: u64,
    weekdays: u64,
    either_day: bool,
}

impl Cron {
    fn parse(text: &str) -> Result<Self, String> {
        let mut fields = text.split_whitespace();
        let (Some(minute), Some(hour), Some(day), Some(month), Some(weekday), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return Err(
                "use `in 10m`, `every 30m`, or five cron fields: minute hour day month weekday"
                    .into(),
            );
        };
        let weekdays = field(weekday, 0, 7)?;
        let cron = Self {
            minutes: field(minute, 0, 59)?,
            hours: field(hour, 0, 23)?,
            days: field(day, 1, 31)?,
            months: field(month, 1, 12)?,
            weekdays: (weekdays | (weekdays >> 7)) & 0x7f,
            either_day: day != "*" && weekday != "*",
        };
        // A leap year contains every possible month-day; restricted weekdays use OR.
        let possible = (1..=12).any(|month| {
            has(cron.months, month)
                && (1..=31).any(|day| {
                    NaiveDate::from_ymd_opt(2000, month, day).is_some()
                        && (cron.either_day || has(cron.days, day))
                })
        });
        if !possible {
            return Err(format!("`{text}` has no possible calendar date"));
        }
        Ok(cron)
    }

    fn after<T: TimeZone>(&self, now: u64, timezone: &T) -> Option<u64> {
        let instant = timezone
            .timestamp_millis_opt(i64::try_from(now).ok()?)
            .single()?;
        let start = instant
            .naive_utc()
            .checked_add_offset(instant.offset().fix())?;
        // Gregorian dates and weekdays repeat every 400 years, including century leap rules.
        for offset in 0..146_097 {
            let date = start.date().checked_add_days(Days::new(offset))?;
            if !has(self.months, date.month()) {
                continue;
            }
            let by_day = has(self.days, date.day());
            let by_weekday = has(self.weekdays, date.weekday().num_days_from_sunday());
            let matches = if self.either_day {
                by_day || by_weekday
            } else {
                by_day && by_weekday
            };
            if !matches {
                continue;
            }
            for hour in (0..24).filter(|hour| has(self.hours, *hour)) {
                for minute in (0..60).filter(|minute| has(self.minutes, *minute)) {
                    let at = date.and_hms_opt(hour, minute, 0)?;
                    if at < start {
                        continue;
                    }
                    // Resolve only the earlier occurrence of a fold; gaps have no occurrence.
                    if let Some(at) = timezone.from_local_datetime(&at).earliest() {
                        let Ok(at) = u64::try_from(at.timestamp_millis()) else {
                            continue;
                        };
                        if at > now {
                            return Some(at);
                        }
                    }
                }
            }
        }
        None
    }
}

fn has(set: u64, value: u32) -> bool {
    set & (1u64 << value) != 0
}

fn field(text: &str, low: u32, high: u32) -> Result<u64, String> {
    let mut set = 0;
    for part in text.split(',') {
        let wrong = || format!("`{part}` is not a cron field between {low} and {high}");
        let number = |text: &str| {
            if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(wrong());
            }
            text.parse::<u32>().map_err(|_| wrong())
        };
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => {
                if step.is_empty() || !step.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(wrong());
                }
                (range, step.parse::<usize>().map_err(|_| wrong())?)
            }
            None => (part, 1),
        };
        let (from, to) = match range.split_once('-') {
            _ if range == "*" => (low, high),
            Some((from, to)) => (number(from)?, number(to)?),
            None if part.contains('/') => (number(range)?, high),
            None => {
                let value = number(range)?;
                (value, value)
            }
        };
        if step == 0 || from < low || to > high || from > to {
            return Err(wrong());
        }
        for value in (from..=to).step_by(step) {
            set |= 1u64 << value;
        }
    }
    Ok(set)
}

#[cfg(test)]
mod tests {
    use super::Schedule;

    #[test]
    fn durations_accept_upstream_aliases_and_reject_zero_or_overflow() {
        for (unit, expected) in [
            ("s", 1_000),
            ("sec", 1_000),
            ("secs", 1_000),
            ("second", 1_000),
            ("seconds", 1_000),
            ("m", 60_000),
            ("min", 60_000),
            ("mins", 60_000),
            ("minute", 60_000),
            ("minutes", 60_000),
            ("h", 3_600_000),
            ("hour", 3_600_000),
            ("hours", 3_600_000),
            ("d", 86_400_000),
            ("day", 86_400_000),
            ("days", 86_400_000),
        ] {
            let schedule = Schedule::parse(&format!(" in 1 {unit} ")).unwrap();
            assert_eq!(schedule.next(None, 100), Some(expected + 100));
            assert_eq!(schedule.next(Some(expected + 100), expected + 100), None);
        }
        for text in [
            "in 0s",
            "every 0m",
            "in -1h",
            "in 1.5h",
            "in 1w",
            "in 1",
            "every 18446744073709551615d",
            "in 18446744073709551616s",
        ] {
            assert!(Schedule::parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn intervals_keep_the_original_cadence_and_skip_missed_ticks() {
        let schedule = Schedule::parse("every 30s").unwrap();
        assert_eq!(schedule.next(None, 5_000), Some(35_000));
        assert_eq!(schedule.next(Some(35_000), 110_000), Some(125_000));
        assert_eq!(schedule.next(Some(35_000), 125_000), Some(155_000));
        assert_eq!(schedule.next(Some(35_000), 10_000), Some(65_000));
        assert_eq!(schedule.next(None, u64::MAX), None);
        assert_eq!(schedule.next(Some(u64::MAX - 1), u64::MAX), None);
        assert_eq!(Schedule::parse("in 1s").unwrap().next(None, u64::MAX), None);
    }

    #[test]
    fn cron_ranges_lists_and_steps_match_known_minutes() {
        use chrono::Utc;

        let schedule = Schedule::parse("10-50/20,55 9-10 * * 1-5").unwrap();
        // Monday 2024-01-01 09:11 UTC -> 09:30, then 09:50, then 09:55.
        assert_eq!(
            schedule.next_in(None, 1_704_100_260_000, &Utc),
            Some(1_704_101_400_000)
        );
        assert_eq!(
            schedule.next_in(None, 1_704_101_400_000, &Utc),
            Some(1_704_102_600_000)
        );
        assert_eq!(
            schedule.next_in(None, 1_704_102_600_000, &Utc),
            Some(1_704_102_900_000)
        );
        assert_eq!(
            Schedule::parse("5/20 * * * *")
                .unwrap()
                .next_in(None, 1_704_067_500_000, &Utc),
            Some(1_704_068_700_000)
        );
        for text in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "5-2 * * * *",
            "1,,2 * * * *",
            "*/18446744073709551616 * * * *",
            "0 0 31 2 *",
            "0 0 31 4,6,9,11 *",
            "0 0 30 2 *",
        ] {
            assert!(Schedule::parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn cron_uses_or_for_restricted_days_and_both_sunday_numbers() {
        use chrono::Utc;

        let sunday_zero = Schedule::parse("0 9 * * 0").unwrap();
        let sunday_seven = Schedule::parse("0 9 * * 7").unwrap();
        // Monday Jan 1 -> Sunday Jan 7, 2024 at 09:00 UTC.
        assert_eq!(
            sunday_zero.next_in(None, 1_704_067_200_000, &Utc),
            Some(1_704_618_000_000)
        );
        assert_eq!(
            sunday_seven.next_in(None, 1_704_067_200_000, &Utc),
            Some(1_704_618_000_000)
        );
        let either = Schedule::parse("0 9 13 * 1").unwrap();
        // A Monday which is not the thirteenth, then Saturday the thirteenth.
        assert_eq!(
            either.next_in(None, 1_704_618_000_000, &Utc),
            Some(1_704_704_400_000)
        );
        assert_eq!(
            either.next_in(None, 1_704_877_200_000, &Utc),
            Some(1_705_136_400_000)
        );
        // An impossible month-day is still valid when the weekday can match.
        assert!(Schedule::parse("0 0 31 2 1").is_ok());
    }

    #[test]
    fn cron_handles_leap_dates_month_ends_and_timestamp_limits() {
        use chrono::{FixedOffset, Utc};

        let leap = Schedule::parse("0 0 29 2 *").unwrap();
        assert_eq!(
            leap.next_in(None, 1_709_164_800_000, &Utc),
            Some(1_835_395_200_000)
        );
        // 2096-02-29 -> 2104-02-29: 2100 is not a leap year.
        assert_eq!(
            leap.next_in(None, 3_981_312_000_000, &Utc),
            Some(4_233_686_400_000)
        );
        assert_eq!(
            Schedule::parse("0 0 31 * *")
                .unwrap()
                .next_in(None, 1_706_659_200_000, &Utc),
            Some(1_711_843_200_000)
        );
        let east = FixedOffset::east_opt(19_800).unwrap();
        assert_eq!(
            Schedule::parse("0 9 * * *")
                .unwrap()
                .next_in(None, 1_704_067_200_000, &east),
            Some(1_704_079_800_000)
        );
        let west = FixedOffset::west_opt(18_000).unwrap();
        assert_eq!(
            Schedule::parse("0 18,20 * * *")
                .unwrap()
                .next_in(None, 0, &west),
            Some(3_600_000)
        );
        assert_eq!(leap.next_in(None, u64::MAX, &Utc), None);
        assert_eq!(leap.next_in(None, i64::MAX as u64, &Utc), None);
    }

    #[test]
    fn cron_skips_missing_times_and_runs_repeated_times_only_at_the_earlier_instant() {
        let spring = Schedule::parse("30 2 * * *").unwrap();
        // New York's 2024-03-10 02:30 does not exist; March 11 is EDT.
        assert_eq!(
            spring.next_in(None, 1_710_028_800_000, &NewYork2024),
            Some(1_710_138_600_000)
        );
        let autumn = Schedule::parse("30 1 * * *").unwrap();
        // 01:30 occurs at both 05:30 and 06:30 UTC on November 3.
        assert_eq!(
            autumn.next_in(None, 1_730_592_000_000, &NewYork2024),
            Some(1_730_611_800_000)
        );
        assert_eq!(
            autumn.next_in(Some(1_730_611_800_000), 1_730_611_800_000, &NewYork2024),
            Some(1_730_701_800_000)
        );
        assert_eq!(
            autumn.next_in(None, 1_730_614_500_000, &NewYork2024),
            Some(1_730_701_800_000)
        );
        // Returning to 01:00 after 01:45 must not dispatch the second occurrence.
        assert_eq!(
            Schedule::parse("0 1 * * *")
                .unwrap()
                .next_in(None, 1_730_612_700_000, &NewYork2024),
            Some(1_730_700_000_000)
        );
    }

    // New York's published 2024 transitions, scoped to this fixture, never process-global TZ.
    #[derive(Clone)]
    struct NewYork2024;

    impl chrono::TimeZone for NewYork2024 {
        type Offset = chrono::FixedOffset;

        fn from_offset(_: &Self::Offset) -> Self {
            Self
        }

        fn offset_from_local_date(
            &self,
            date: &chrono::NaiveDate,
        ) -> chrono::LocalResult<Self::Offset> {
            self.offset_from_local_datetime(&date.and_hms_opt(0, 0, 0).unwrap())
        }

        fn offset_from_local_datetime(
            &self,
            at: &chrono::NaiveDateTime,
        ) -> chrono::LocalResult<Self::Offset> {
            let est = chrono::FixedOffset::west_opt(18_000).unwrap();
            let edt = chrono::FixedOffset::west_opt(14_400).unwrap();
            let spring = chrono::NaiveDate::from_ymd_opt(2024, 3, 10).unwrap();
            let autumn = chrono::NaiveDate::from_ymd_opt(2024, 11, 3).unwrap();
            if *at < spring.and_hms_opt(2, 0, 0).unwrap() {
                chrono::LocalResult::Single(est)
            } else if *at < spring.and_hms_opt(3, 0, 0).unwrap() {
                chrono::LocalResult::None
            } else if *at < autumn.and_hms_opt(1, 0, 0).unwrap() {
                chrono::LocalResult::Single(edt)
            } else if *at < autumn.and_hms_opt(2, 0, 0).unwrap() {
                chrono::LocalResult::Ambiguous(edt, est)
            } else {
                chrono::LocalResult::Single(est)
            }
        }

        fn offset_from_utc_date(&self, date: &chrono::NaiveDate) -> Self::Offset {
            self.offset_from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap())
        }

        fn offset_from_utc_datetime(&self, at: &chrono::NaiveDateTime) -> Self::Offset {
            let spring = chrono::NaiveDate::from_ymd_opt(2024, 3, 10)
                .unwrap()
                .and_hms_opt(7, 0, 0)
                .unwrap();
            let autumn = chrono::NaiveDate::from_ymd_opt(2024, 11, 3)
                .unwrap()
                .and_hms_opt(6, 0, 0)
                .unwrap();
            chrono::FixedOffset::west_opt(if *at >= spring && *at < autumn {
                14_400
            } else {
                18_000
            })
            .unwrap()
        }
    }
}
