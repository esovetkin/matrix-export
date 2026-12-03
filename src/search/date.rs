use anyhow::{Context, Result, ensure};
use chrono::{
    DateTime, Datelike, Days, FixedOffset, Local, MappedLocalTime, Months, NaiveDate,
    NaiveDateTime, NaiveTime, Offset, TimeDelta, TimeZone, Timelike,
};

const NANOS_PER_SECOND: u32 = 1_000_000_000;

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct DateRange {
    pub start: Option<i64>,
    pub end: Option<i64>,
}

impl DateRange {
    pub fn parse(input: &str, now: &DateTime<Local>) -> Result<Self> {
        let (since, until) = input
            .split_once("..")
            .map_or((input, input), |(since, until)| {
                (since, if until.trim() == "!" { since } else { until })
            });
        let start = endpoint(since, now, false)?;
        let end = endpoint(until, now, true)?;
        ensure!(
            start.is_some() || end.is_some(),
            "date: needs at least one bound"
        );
        ensure!(
            !matches!((&start, &end), (Some(start), Some(end)) if start >= end),
            "date: range ends before it starts"
        );
        Ok(Self {
            start: start.map(DateBound::ceil_millis),
            end: end.map(DateBound::ceil_millis),
        })
    }

    pub fn is_unbounded(&self) -> bool {
        self.start.is_none() && self.end.is_none()
    }

    pub fn is_empty(&self) -> bool {
        matches!((self.start, self.end), (Some(start), Some(end)) if start >= end)
    }

    pub fn intersect(&mut self, other: Self) {
        self.start = self.start.into_iter().chain(other.start).max();
        self.end = self.end.into_iter().chain(other.end).min();
    }
}

#[derive(Default, PartialEq, Eq, PartialOrd, Ord)]
struct DateBound {
    millis: i64,
    submillis: Vec<u8>,
}

impl DateBound {
    fn ceil_millis(self) -> i64 {
        self.millis + i64::from(!self.submillis.is_empty())
    }
}

enum DateEndpoint<'a> {
    EpochSeconds(i64),
    Iso {
        fraction: &'a [u8],
        millis: i64,
    },
    Calendar {
        text: String,
        zone: Option<FixedOffset>,
    },
}

impl<'a> DateEndpoint<'a> {
    fn parse(input: &'a str) -> Result<Option<Self>> {
        let input = input.trim();
        if input.is_empty() {
            return Ok(None);
        }
        if let Ok(instant) = DateTime::parse_from_rfc3339(input) {
            ensure!(
                instant.timestamp_subsec_nanos() < NANOS_PER_SECOND,
                "date: leap seconds are not supported"
            );
            let fraction = input
                .split_once('.')
                .map_or("", |(_, fraction)| fraction)
                .as_bytes();
            let digits = fraction
                .iter()
                .take_while(|byte| byte.is_ascii_digit())
                .count();
            return Ok(Some(Self::Iso {
                fraction: &fraction[..digits],
                millis: instant.timestamp_millis(),
            }));
        }
        if let Some(seconds) = input.strip_prefix('@') {
            return Ok(Some(Self::EpochSeconds(
                seconds
                    .parse()
                    .with_context(|| format!("invalid date: {input:?}"))?,
            )));
        }
        let text = input.replace('_', " ");
        let (text, zone) = text
            .rsplit_once(char::is_whitespace)
            .and_then(|(text, zone)| Some((text.trim_end(), Some(time_zone(zone)?))))
            .unwrap_or((text.trim(), None));
        Ok(Some(Self::Calendar {
            text: text.to_owned(),
            zone,
        }))
    }

    fn resolve(self, now: &DateTime<Local>, end: bool) -> Option<DateBound> {
        let millis = match self {
            Self::EpochSeconds(seconds) => {
                seconds.checked_add(i64::from(end))?.checked_mul(1000)?
            }
            Self::Iso { fraction, millis } => return Some(iso_bound(fraction, millis, end)),
            Self::Calendar { text, zone } => calendar_bound(&text, zone, now, end)?,
        };
        Some(DateBound {
            millis,
            ..DateBound::default()
        })
    }
}

fn endpoint(input: &str, now: &DateTime<Local>, end: bool) -> Result<Option<DateBound>> {
    DateEndpoint::parse(input)?
        .map(|endpoint| {
            endpoint
                .resolve(now, end)
                .with_context(|| format!("invalid date: {:?}", input.trim()))
        })
        .transpose()
}

fn iso_bound(fraction: &[u8], mut millis: i64, end: bool) -> DateBound {
    let digits = fraction.len();
    if digits <= 3 {
        if end {
            millis += 10_i64.pow(3 - digits as u32);
        }
        return DateBound {
            millis,
            ..DateBound::default()
        };
    }

    let mut submillis = fraction[3..].to_vec();
    if end {
        while submillis.last() == Some(&b'9') {
            submillis.pop();
        }
        if let Some(digit) = submillis.last_mut() {
            *digit += 1;
        } else {
            millis += 1;
        }
    }
    // Normalize trailing zeros so lexicographic ordering compares exact bounds.
    while submillis.last() == Some(&b'0') {
        submillis.pop();
    }
    DateBound { millis, submillis }
}

fn calendar_bound(
    input: &str,
    zone: Option<FixedOffset>,
    now: &DateTime<Local>,
    end: bool,
) -> Option<i64> {
    let reference = zone.map_or_else(
        || now.naive_local(),
        |zone| now.with_timezone(&zone).naive_local(),
    );
    let (stamp, precision) = expression(input, reference)?;
    let boundary = precision.boundary(stamp, end)?;
    let resolve = |stamp, end| {
        zone.as_ref().map_or_else(
            || resolve_local(&Local, stamp, end),
            |zone| resolve_local(zone, stamp, end),
        )
    };
    if precision < Precision::Hour {
        return resolve(boundary, false).or_else(|| {
            // Chrono's UTC offsets are strictly within one day in either direction.
            (1..TimeDelta::days(2).num_seconds()).find_map(|seconds| {
                resolve(
                    boundary.checked_add_signed(TimeDelta::seconds(seconds))?,
                    false,
                )
            })
        });
    }
    let opposite = precision.boundary(stamp, !end)?;
    let width = (boundary - opposite).num_seconds().abs();
    let instant = (0..width).find_map(|skip| {
        let seconds = if end { -1 - skip } else { skip };
        resolve(
            boundary.checked_add_signed(TimeDelta::seconds(seconds))?,
            end,
        )
    })?;
    instant.checked_add(i64::from(end) * 1000)
}

fn time_zone(text: &str) -> Option<FixedOffset> {
    let hours = match text.to_ascii_uppercase().as_str() {
        "Z" | "UTC" | "GMT" | "WET" => 0,
        "CET" | "WAT" => 1,
        "CEST" | "EET" => 2,
        "EEST" => 3,
        _ => {
            if !text.starts_with(['+', '-']) {
                return None;
            }
            let mut parsed = chrono::format::Parsed::new();
            chrono::format::parse(&mut parsed, text, chrono::format::StrftimeItems::new("%#z"))
                .ok()?;
            return parsed.to_fixed_offset().ok();
        }
    };
    FixedOffset::east_opt(hours * 3600)
}

fn resolve_local(zone: &impl TimeZone, stamp: NaiveDateTime, end: bool) -> Option<i64> {
    let candidates = match zone.from_local_datetime(&stamp) {
        MappedLocalTime::Single(instant) => [Some(instant), None],
        MappedLocalTime::Ambiguous(first, second) => [Some(first), Some(second)],
        MappedLocalTime::None => return None,
    };
    candidates
        .into_iter()
        .flatten()
        .filter(|instant| {
            zone.offset_from_utc_datetime(&instant.naive_utc()).fix() == instant.offset().fix()
        })
        .map(|instant| instant.timestamp_millis())
        .reduce(|a, b| if end { a.max(b) } else { a.min(b) })
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Precision {
    Year,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
}

impl Precision {
    fn boundary(self, stamp: NaiveDateTime, end: bool) -> Option<NaiveDateTime> {
        let date = stamp.date();
        let midnight = |date: NaiveDate| date.and_hms_opt(0, 0, 0);
        let start = match self {
            Self::Year => midnight(NaiveDate::from_ymd_opt(date.year(), 1, 1)?),
            Self::Month => midnight(date.with_day(1)?),
            Self::Week => midnight(
                date.checked_sub_days(Days::new(date.weekday().num_days_from_monday().into()))?,
            ),
            Self::Day => midnight(date),
            Self::Hour => date.and_hms_opt(stamp.hour(), 0, 0),
            Self::Minute => date.and_hms_opt(stamp.hour(), stamp.minute(), 0),
            Self::Second => stamp.with_nanosecond(0),
        }?;
        if !end {
            return Some(start);
        }
        match self {
            Self::Year => start.checked_add_months(Months::new(12)),
            Self::Month => start.checked_add_months(Months::new(1)),
            Self::Week => start.checked_add_days(Days::new(7)),
            Self::Day => start.checked_add_days(Days::new(1)),
            Self::Hour => start.checked_add_signed(TimeDelta::hours(1)),
            Self::Minute => start.checked_add_signed(TimeDelta::minutes(1)),
            Self::Second => start.checked_add_signed(TimeDelta::seconds(1)),
        }
    }
}

fn expression(text: &str, now: NaiveDateTime) -> Option<(NaiveDateTime, Precision)> {
    let text = text.trim();
    if let Some(absolute) = absolute(text, now) {
        return Some(absolute);
    }
    if let Some(relative) = relative(text) {
        return Some((relative.apply(now)?, relative.precision));
    }
    for (pos, _) in text.match_indices(char::is_whitespace) {
        if let Some((base, precision)) = absolute(text[..pos].trim_end(), now)
            && let Some(relative) = relative(text[pos..].trim_start())
        {
            return Some((relative.apply(base)?, precision.max(relative.precision)));
        }
    }
    None
}

fn absolute(text: &str, now: NaiveDateTime) -> Option<(NaiveDateTime, Precision)> {
    if text.eq_ignore_ascii_case("now") {
        return Some((now, Precision::Second));
    }
    if let Some((date, precision)) = calendar_date(text, now.date()) {
        return Some((date.and_hms_opt(0, 0, 0)?, precision));
    }
    if let Some((clock, precision)) = clock(text) {
        return Some((now.date().and_time(clock), precision));
    }
    for (pos, _) in text.match_indices([' ', 'T', 't']) {
        if let Some((date, Precision::Day)) = calendar_date(text[..pos].trim_end(), now.date())
            && let Some((clock, precision)) = clock(text[pos + 1..].trim_start())
        {
            return Some((date.and_time(clock), precision));
        }
    }
    None
}

fn clock(text: &str) -> Option<(NaiveTime, Precision)> {
    let text = text.to_ascii_lowercase().replace('.', "");
    let named = match text.as_str() {
        "midnight" => Some(0),
        "noon" => Some(12),
        _ => None,
    };
    if let Some(hour) = named {
        return Some((NaiveTime::from_hms_opt(hour, 0, 0)?, Precision::Hour));
    }
    if let Some((time, pm)) = text
        .strip_suffix("am")
        .map(|time| (time, false))
        .or_else(|| text.strip_suffix("pm").map(|time| (time, true)))
        && let Ok(hour) = time.trim().parse::<u32>()
        && (1..=12).contains(&hour)
    {
        return Some((
            NaiveTime::from_hms_opt(hour % 12 + 12 * u32::from(pm), 0, 0)?,
            Precision::Hour,
        ));
    }
    for (format, precision) in [
        ("%H:%M:%S", Precision::Second),
        ("%H%M%S", Precision::Second),
        ("%H:%M", Precision::Minute),
        ("%I:%M:%S %p", Precision::Second),
        ("%I:%M %p", Precision::Minute),
    ] {
        if let Ok(time) = NaiveTime::parse_from_str(&text, format) {
            return (time.nanosecond() < NANOS_PER_SECOND).then_some((time, precision));
        }
    }
    None
}

fn calendar_date(text: &str, today: NaiveDate) -> Option<(NaiveDate, Precision)> {
    let day = |date| Some((date, Precision::Day));
    match text.to_ascii_lowercase().as_str() {
        "today" => return day(today),
        "yesterday" => return day(today.pred_opt()?),
        _ => {}
    }
    if text.len() == 4 && text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some((
            NaiveDate::from_ymd_opt(text.parse().ok()?, 1, 1)?,
            Precision::Year,
        ));
    }
    for format in [
        "%Y-%m-%d", "%d-%m-%Y", "%m/%d/%Y", "%d.%m.%Y", "%d-%m-%y", "%m/%d/%y", "%d.%m.%y",
        "%Y%m%d",
    ] {
        if (format != "%Y-%m-%d" || text.as_bytes().get(4) == Some(&b'-'))
            && let Ok(date) = NaiveDate::parse_from_str(text, format)
        {
            return day(date);
        }
    }
    for format in ["%Y-%m", "%m-%Y", "%m/%Y"] {
        if text.split(['-', '/']).any(|part| part.len() == 4)
            && let Ok(date) =
                NaiveDate::parse_from_str(&format!("{text}-01"), &format!("{format}-%d"))
        {
            return Some((date, Precision::Month));
        }
    }
    for format in ["%m/%d", "%d.%m", "%d-%m"] {
        if let Ok(date) =
            NaiveDate::parse_from_str(&format!("{text}-{}", today.year()), &format!("{format}-%Y"))
        {
            return day(date);
        }
    }
    let text = text.to_ascii_lowercase();
    let words: Vec<_> = text.split_whitespace().collect();
    let abbreviated = |names: &[&str], word: &str| {
        (word.len() >= 3)
            .then(|| names.iter().position(|name| name.starts_with(word)))
            .flatten()
    };
    const WEEKDAYS: &[&str] = &[
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    ];
    const MONTHS: &[&str] = &[
        "january",
        "february",
        "march",
        "april",
        "may",
        "june",
        "july",
        "august",
        "september",
        "october",
        "november",
        "december",
    ];
    if let [word] = words[..]
        && let Some(weekday) = abbreviated(WEEKDAYS, word)
    {
        return day(today.checked_sub_days(Days::new(
            (u64::from(today.weekday().num_days_from_monday()) + 7 - weekday as u64) % 7,
        ))?);
    }
    let (month_index, month) = words
        .iter()
        .enumerate()
        .find_map(|(i, word)| Some((i, abbreviated(MONTHS, word)? as u32 + 1)))?;
    let other: Vec<_> = words
        .iter()
        .enumerate()
        .filter_map(|(i, &word)| (i != month_index).then_some(word))
        .collect();
    let (date, year, precision) = match other[..] {
        [] => (1, None, Precision::Month),
        [year] if year.len() == 4 && year.bytes().all(|byte| byte.is_ascii_digit()) => {
            (1, Some(year.parse().ok()?), Precision::Month)
        }
        [date] => (ordinal(date)?, None, Precision::Day),
        [date, year] => (ordinal(date)?, Some(year.parse().ok()?), Precision::Day),
        _ => return None,
    };
    let year =
        year.unwrap_or(today.year() - i32::from((month, date) > (today.month(), today.day())));
    Some((NaiveDate::from_ymd_opt(year, month, date)?, precision))
}

fn ordinal(text: &str) -> Option<u32> {
    ["st", "nd", "rd", "th"]
        .iter()
        .find_map(|suffix| text.strip_suffix(suffix))
        .unwrap_or(text)
        .parse()
        .ok()
}

struct Relative {
    months: u32,
    days: u64,
    seconds: i64,
    precision: Precision,
}

impl Relative {
    fn apply(&self, reference: NaiveDateTime) -> Option<NaiveDateTime> {
        reference
            .checked_sub_months(Months::new(self.months))?
            .checked_sub_days(Days::new(self.days))?
            .checked_sub_signed(TimeDelta::try_seconds(self.seconds)?)
    }
}

fn relative(text: &str) -> Option<Relative> {
    let mut parts = Vec::new();
    for word in text
        .split(|c: char| c.is_whitespace() || c == '-')
        .filter(|word| !word.is_empty())
    {
        let mut start = 0;
        for (i, c) in word.char_indices().skip(1) {
            if c.is_ascii_digit() != word.as_bytes()[i - 1].is_ascii_digit() {
                parts.push(&word[start..i]);
                start = i;
            }
        }
        parts.push(&word[start..]);
    }
    if parts
        .last()
        .is_some_and(|word| word.eq_ignore_ascii_case("ago"))
    {
        parts.pop();
    }
    if parts.is_empty() || !parts.len().is_multiple_of(2) {
        return None;
    }
    let mut offset = Relative {
        months: 0,
        days: 0,
        seconds: 0,
        precision: Precision::Year,
    };
    for pair in parts.chunks_exact(2) {
        let amount: u32 =
            pair[0]
                .parse()
                .ok()
                .or_else(|| match pair[0].to_ascii_lowercase().as_str() {
                    "this" => Some(0),
                    "last" | "one" => Some(1),
                    "two" => Some(2),
                    "three" => Some(3),
                    "four" => Some(4),
                    "five" => Some(5),
                    "six" => Some(6),
                    "seven" => Some(7),
                    "eight" => Some(8),
                    "nine" => Some(9),
                    "ten" => Some(10),
                    "dozen" => Some(12),
                    "hundred" => Some(100),
                    _ => None,
                })?;
        let precision = if pair[1] == "M" {
            Precision::Month
        } else {
            match pair[1].to_ascii_lowercase().as_str() {
                "y" | "yr" | "yrs" | "year" | "years" => Precision::Year,
                "mo" | "mon" | "month" | "months" => Precision::Month,
                "w" | "wk" | "week" | "weeks" => Precision::Week,
                "d" | "day" | "days" => Precision::Day,
                "h" | "hr" | "hrs" | "hour" | "hours" => Precision::Hour,
                "m" | "mi" | "min" | "mins" | "minute" | "minutes" => Precision::Minute,
                "s" | "sec" | "secs" | "second" | "seconds" => Precision::Second,
                _ => return None,
            }
        };
        offset.precision = offset.precision.max(precision);
        match precision {
            Precision::Year => {
                offset.months = offset.months.checked_add(amount.checked_mul(12)?)?
            }
            Precision::Month => offset.months = offset.months.checked_add(amount)?,
            Precision::Week => offset.days += u64::from(amount) * 7,
            Precision::Day => offset.days += u64::from(amount),
            Precision::Hour => offset.seconds += i64::from(amount) * 3600,
            Precision::Minute => offset.seconds += i64::from(amount) * 60,
            Precision::Second => offset.seconds += i64::from(amount),
        }
    }
    Some(offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_iso_ranges_before_rounding_to_milliseconds() {
        let now = Local::now();
        for (input, start, end) in [
            ("1969-12-31T23:59:59.9990Z", -1, 0),
            ("1969-12-31T23:59:59.9999Z", 0, 0),
            (
                "1970-01-01T00:00:00.00009Z..1970-01-01T00:00:00.0001Z",
                1,
                1,
            ),
        ] {
            let range = DateRange::parse(input, &now).unwrap();
            assert_eq!(
                (range.start, range.end),
                (Some(start), Some(end)),
                "{input}"
            );
        }
        for input in [
            "1970-01-01T00:00:00.0001Z..1970-01-01T00:00:00.00009Z",
            "1970-01-01T00:00:00.0003Z..1970-01-01T00:00:00.0001Z",
        ] {
            let error = DateRange::parse(input, &now).err().unwrap();
            assert_eq!(
                error.to_string(),
                "date: range ends before it starts",
                "{input}"
            );
        }
    }

    #[test]
    fn rounds_calendar_expressions_and_range_endpoints() {
        let local = |year, month, day, hour, minute, second| {
            Local
                .with_ymd_and_hms(year, month, day, hour, minute, second)
                .single()
                .unwrap()
        };
        let now = local(2026, 8, 20, 17, 42, 55);
        let at = |month, day, hour, minute| {
            Some(local(2026, month, day, hour, minute, 0).timestamp_millis())
        };
        for (expression, start, end) in [
            (
                "2026",
                at(1, 1, 0, 0),
                Some(local(2027, 1, 1, 0, 0, 0).timestamp_millis()),
            ),
            ("2026-08", at(8, 1, 0, 0), at(9, 1, 0, 0)),
            ("2026-08-20", at(8, 20, 0, 0), at(8, 21, 0, 0)),
            ("Aug 20th", at(8, 20, 0, 0), at(8, 21, 0, 0)),
            ("Monday", at(8, 17, 0, 0), at(8, 18, 0, 0)),
            ("yesterday..today", at(8, 19, 0, 0), at(8, 21, 0, 0)),
            ("last week", at(8, 10, 0, 0), at(8, 17, 0, 0)),
            ("two weeks ago..", at(8, 3, 0, 0), None),
            ("..2026-08", None, at(9, 1, 0, 0)),
            ("5M2d", at(3, 18, 0, 0), at(3, 19, 0, 0)),
            ("5pm", at(8, 20, 17, 0), at(8, 20, 18, 0)),
            ("today 17:05..!", at(8, 20, 17, 5), at(8, 20, 17, 6)),
            ("@-1..@0", Some(-1000), Some(1000)),
            ("1970-01-01 02:00 +02:00", Some(0), Some(60_000)),
            ("1970-01-01T00:00:00.001Z", Some(1), Some(2)),
        ] {
            let range = DateRange::parse(expression, &now)
                .unwrap_or_else(|error| panic!("{expression}: {error:#}"));
            assert_eq!((range.start, range.end), (start, end), "{expression}");
        }
        for expression in [
            "..",
            "tomato",
            "2026-02-30",
            "2026-09..2026-08",
            "2026-01..2026-02..",
            "2016-12-31 23:59:60 UTC",
            "2016-12-31 235960",
        ] {
            assert!(DateRange::parse(expression, &now).is_err(), "{expression}");
        }
    }
}
