//! The functions of Redis's expression language: math (T088), strings and dates
//! (T089), `to_number` and `to_str` (T094), with Redis 8.2.3's results, quirks and errors.
//! `case` and `matched_terms` need more than their arguments' values and are in
//! the parent module.
//!
//! Dates are UTC. The calendar is written here (no time crate): `timefmt` and `parsetime`
//! follow C's `strftime` and `strptime` as glibc has them, and `day`, `hour` and `month`
//! rebuild their timestamp the way Redis does, counting every fourth year as a leap year, so
//! after 2100 they drift from the true calendar by a day per century, like Redis.

use super::{format_number, Val};

/// The arguments a function takes, at least and at most, by its lower-cased name.
pub fn arity(name: &str) -> Option<(usize, usize)> {
    Some(match name {
        "abs" | "ceil" | "floor" | "log" | "log2" | "exp" | "sqrt" => (1, 1),
        "upper" | "lower" | "strlen" | "exists" | "to_number" | "to_str" => (1, 1),
        "case" => (3, 3),
        "matched_terms" => (0, 1),
        "startswith" | "contains" => (2, 2),
        "substr" => (3, 3),
        "format" => (1, 65535),
        "split" => (1, 3),
        "timefmt" => (1, 2),
        "parsetime" => (2, 2),
        "day" | "hour" | "minute" | "month" | "dayofweek" | "dayofmonth" | "dayofyear" | "year"
        | "monthofyear" => (1, 1),
        _ => return None,
    })
}

/// Redis's number for a value's type in its `Invalid type` errors.
fn type_code(value: &Val) -> u8 {
    match value {
        Val::Num(_) => 1,
        Val::Text(_) => 3,
        Val::Nil => 4,
        Val::List(_) => 6,
    }
}

/// The text argument `at`, or Redis's error for another type.
fn string<'v>(args: &'v [Val], at: usize, function: &str) -> Result<&'v [u8], String> {
    match &args[at] {
        Val::Text(t) => Ok(t),
        other => Err(format!(
            "Invalid type ({}) for argument {at} in function '{function}'. \
             VALIDATE_ARG__STRING(v, 0) was false.",
            type_code(other)
        )),
    }
}

/// The value as a number, as the expression language converts one (see `expr::number`).
fn number(value: &Val) -> Option<f64> {
    super::number(value)
}

/// A double cast to a C `int` on Redis's machine: truncated, and `INT_MIN` when it does not
/// fit (NaN included).
fn c_int(value: f64) -> i64 {
    if value.is_finite() && value > -2_147_483_649.0 && value < 2_147_483_648.0 {
        value.trunc() as i64
    } else {
        i64::from(i32::MIN)
    }
}

/// A double cast to C's `time_t`: truncated, and the smallest one when it does not fit.
fn c_time(value: f64) -> i64 {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if value.is_finite() && value > -LIMIT && value < LIMIT {
        value.trunc() as i64
    } else {
        i64::MIN
    }
}

/// Calls the function `name` (lower-cased, known to [`arity`]) on its evaluated arguments.
pub fn call(name: &str, args: &[Val]) -> Result<Val, String> {
    let math = |f: fn(f64) -> f64| {
        // A value that is not a number is NaN to a function, without an error.
        let x = number(&args[0]).unwrap_or(f64::NAN);
        let y = f(x);
        Val::Num(if y.is_nan() && !x.is_nan() {
            -f64::NAN
        } else {
            y
        })
    };
    Ok(match name {
        "abs" => math(f64::abs),
        "ceil" => math(f64::ceil),
        "floor" => math(f64::floor),
        "log" => math(f64::ln),
        "log2" => math(f64::log2),
        "exp" => math(f64::exp),
        "sqrt" => math(f64::sqrt),
        "upper" | "lower" => match &args[0] {
            Val::Text(t) if name == "upper" => Val::Text(t.to_ascii_uppercase()),
            Val::Text(t) => Val::Text(t.to_ascii_lowercase()),
            _ => Val::Nil,
        },
        "strlen" => Val::Num(string(args, 0, name)?.len() as f64),
        "startswith" => {
            let (s, prefix) = (string(args, 0, name)?, string(args, 1, name)?);
            flag(s.starts_with(prefix))
        }
        "contains" => {
            let (s, needle) = (string(args, 0, name)?, string(args, 1, name)?);
            // Every place it starts, overlapping ones included.
            let count = if needle.len() > s.len() {
                0
            } else {
                (0..=s.len() - needle.len())
                    .filter(|&i| s[i..].starts_with(needle))
                    .count()
            };
            Val::Num(count as f64)
        }
        "substr" => substr(args)?,
        "format" => format(args)?,
        "split" => split(args)?,
        "exists" => Val::Num(1.0),
        // T094: a number from a value, strictly, as the language converts one.
        "to_number" => match number(&args[0]) {
            Some(n) => Val::Num(n),
            None => {
                let text = match &args[0] {
                    Val::Text(t) => String::from_utf8_lossy(t).into_owned(),
                    _ => "(null)".to_owned(),
                };
                return Err(format!("to_number: cannot convert string '{text}'"));
            }
        },
        // A value as text: a number as Redis prints it, nothing for null or a list.
        "to_str" => Val::Text(match &args[0] {
            Val::Num(n) => format_number(*n).into_bytes(),
            Val::Text(t) => t.clone(),
            Val::Nil | Val::List(_) => Vec::new(),
        }),
        "timefmt" => timefmt(args)?,
        "parsetime" => {
            let (text, pattern) = (string(args, 0, name)?, string(args, 1, name)?);
            match strptime(text, pattern) {
                Some(seconds) => Val::Num(seconds as f64),
                None => Val::Nil,
            }
        }
        _ => date(name, &args[0]),
    })
}

fn flag(b: bool) -> Val {
    Val::Num(if b { 1.0 } else { 0.0 })
}

/// `substr(s, offset, length)`: a negative offset counts from the end, a negative length
/// stops that far before the end; out of range gives `""`.
fn substr(args: &[Val]) -> Result<Val, String> {
    let int = |at: usize| match &args[at] {
        Val::Num(n) => Ok(c_int(*n)),
        other => Err(format!(
            "Invalid type ({}) for argument {at} in function 'substr'. \
             VALIDATE_ARG__TYPE(v, RSValue_Number) was false.",
            type_code(other)
        )),
    };
    let (mut offset, mut len) = (int(1)?, int(2)?);
    let Val::Text(s) = &args[0] else {
        return Err("Invalid type for substr. Expected string".to_owned());
    };
    let size = s.len() as i64;
    if offset < 0 {
        offset += size;
    }
    if offset < 0 || offset >= size {
        return Ok(Val::Text(Vec::new()));
    }
    if len < 0 {
        len += size - offset;
    }
    if len <= 0 {
        return Ok(Val::Text(Vec::new()));
    }
    let end = (offset + len).min(size);
    Ok(Val::Text(s[offset as usize..end as usize].to_vec()))
}

/// `format(fmt, args…)`: `%s` takes the next argument, `%%` is a `%`.
fn format(args: &[Val]) -> Result<Val, String> {
    let pattern = string(args, 0, "format")?;
    let mut rest = args[1..].iter();
    let mut out = Vec::new();
    let mut at = 0;
    while at < pattern.len() {
        let c = pattern[at];
        if c != b'%' {
            out.push(c);
            at += 1;
            continue;
        }
        let Some(&spec) = pattern.get(at + 1) else {
            return Err("Bad format string!".to_owned());
        };
        at += 2;
        if spec == b'%' {
            out.push(b'%');
            continue;
        }
        let Some(arg) = rest.next() else {
            return Err("Not enough arguments for format".to_owned());
        };
        if spec != b's' {
            return Err("Unknown format specifier passed".to_owned());
        }
        match arg {
            Val::Text(t) => out.extend_from_slice(t),
            Val::Num(n) => out.extend_from_slice(format_number(*n).as_bytes()),
            Val::Nil => out.extend_from_slice(b"(null)"),
            Val::List(_) => {}
        }
    }
    Ok(Val::Text(out))
}

/// `split(s, separators = ",", strip = " ")`: the pieces between any of the separators, each
/// stripped of the strip characters at both ends; empty pieces are dropped.
fn split(args: &[Val]) -> Result<Val, String> {
    let s = string(args, 0, "split")?;
    let separators = if args.len() > 1 {
        string(args, 1, "split")?
    } else {
        b","
    };
    let strip = if args.len() > 2 {
        string(args, 2, "split")?
    } else {
        b" "
    };
    let pieces = s
        .split(|b| separators.contains(b))
        .map(|piece| {
            let start = piece
                .iter()
                .position(|b| !strip.contains(b))
                .unwrap_or(piece.len());
            let end = piece
                .iter()
                .rposition(|b| !strip.contains(b))
                .map_or(start, |e| e + 1);
            piece[start..end.max(start)].to_vec()
        })
        .filter(|piece| !piece.is_empty())
        .collect();
    Ok(Val::List(pieces))
}

// ------------------------------------------------------------------ the calendar

/// A moment broken down, as C's `struct tm` (month 0–11, day of the year 0–365, weekday
/// 0–6 from Sunday).
#[derive(Debug, Clone, Copy, PartialEq)]
struct Tm {
    year: i64,
    month: i64,
    day: i64,
    yday: i64,
    wday: i64,
    hour: i64,
    minute: i64,
    second: i64,
}

fn leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// The days before each month of a year that is not a leap year.
const BEFORE: [i64; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];

/// The date of a day counted from 1970-01-01 (Howard Hinnant's algorithm).
fn civil(days: i128) -> (i128, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as i64;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as i64;
    (yoe + era * 400 + i128::from(month <= 2), month, day)
}

/// The day counted from 1970-01-01 of a date (month 1–12; days past the month roll over).
fn days_from_civil(year: i128, month: i128, day: i128) -> i128 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `gmtime`: the UTC breakdown of seconds since the epoch; the year is whatever it is, so
/// callers that need it to fit C's `int` check.
fn gmtime(t: i64) -> (i128, Tm) {
    let t = i128::from(t);
    let days = t.div_euclid(86_400);
    let secs = t.rem_euclid(86_400) as i64;
    let (year, month, day) = civil(days);
    let year64 = year as i64;
    let yday = BEFORE[(month - 1) as usize] + day - 1 + i64::from(month > 2 && leap(year64));
    let tm = Tm {
        year: year64,
        month: month - 1,
        day,
        yday,
        wday: (days + 4).rem_euclid(7) as i64,
        hour: secs / 3600,
        minute: secs % 3600 / 60,
        second: secs % 60,
    };
    (year, tm)
}

/// Redis's rebuilding of a timestamp from a year, a day of the year and a time of day: it
/// counts every fourth year as a leap year.
fn timegm(year: i64, yday: i64, hour: i64, minute: i64, second: i64) -> i64 {
    let days = (year.wrapping_sub(1970))
        .wrapping_mul(365)
        .wrapping_add((year.wrapping_sub(1969)) / 4)
        .wrapping_add(yday);
    days.wrapping_mul(24)
        .wrapping_add(hour)
        .wrapping_mul(60)
        .wrapping_add(minute)
        .wrapping_mul(60)
        .wrapping_add(second)
}

/// `day`, `hour`, `minute`, `month`, `dayofweek`, `dayofmonth`, `dayofyear`, `year` and
/// `monthofyear` of a timestamp; null for one that is not a number or is negative.
fn date(name: &str, value: &Val) -> Val {
    let Some(seconds) = number(value).filter(|s| s.is_nan() || *s >= 0.0) else {
        return Val::Nil;
    };
    let t = c_time(seconds);
    let (year, tm) = gmtime(t);
    // Redis keeps the year in a C `int`.
    let year32 = f64::from(year as i32);
    Val::Num(match name {
        "minute" => (t - t % 60) as f64,
        "hour" => timegm(tm.year, tm.yday, tm.hour, 0, 0) as f64,
        "day" => timegm(tm.year, tm.yday, 0, 0, 0) as f64,
        "month" => timegm(tm.year, tm.yday - (tm.day - 1), 0, 0, 0) as f64,
        "dayofweek" => tm.wday as f64,
        "dayofmonth" => tm.day as f64,
        "dayofyear" => tm.yday as f64,
        "year" => year32,
        _ => tm.month as f64,
    })
}

/// `timefmt(seconds, format = "%FT%TZ")`: null for a value that is not a number, a moment
/// whose year does not fit C's `int`, or an empty result.
fn timefmt(args: &[Val]) -> Result<Val, String> {
    let pattern: &[u8] = match args.get(1) {
        None => b"%FT%TZ",
        Some(Val::Text(t)) => t,
        Some(other) => {
            return Err(format!(
                "Invalid type ({}) for argument 1 in function 'time'. \
                 VALIDATE_ARG__TYPE(v, RSValue_String) was false.",
                type_code(other)
            ))
        }
    };
    let Some(seconds) = number(&args[0]) else {
        return Ok(Val::Nil);
    };
    let t = c_time(seconds);
    let (year, tm) = gmtime(t);
    if year - 1900 >= i128::from(i32::MAX) || year - 1900 < i128::from(i32::MIN) {
        return Ok(Val::Nil);
    }
    let out = strftime(pattern, &tm, t);
    Ok(if out.is_empty() {
        Val::Nil
    } else {
        Val::Text(out)
    })
}

const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

/// The ISO 8601 week-based year and week of a moment.
fn iso_week(tm: &Tm) -> (i64, i64) {
    let wday = (tm.wday + 6) % 7; // Monday 0
    let days_in = |y: i64| if leap(y) { 366 } else { 365 };
    // The Thursday of this week decides its year.
    let thursday = tm.yday - wday + 3;
    if thursday < 0 {
        let year = tm.year - 1;
        let yday = thursday + days_in(year);
        (year, yday / 7 + 1)
    } else if thursday >= days_in(tm.year) {
        (tm.year + 1, 1)
    } else {
        (tm.year, thursday / 7 + 1)
    }
}

/// C's `strftime` in UTC, as glibc writes it: flags `-`, `_`, `0`, `^`, `#`, a width, the
/// `E` and `O` modifiers (ignored), and an unknown conversion written as it is.
fn strftime(pattern: &[u8], tm: &Tm, t: i64) -> Vec<u8> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < pattern.len() {
        if pattern[at] != b'%' {
            out.push(pattern[at]);
            at += 1;
            continue;
        }
        let start = at;
        at += 1;
        let mut pad: Option<u8> = None;
        let (mut upper, mut swap) = (false, false);
        while let Some(&f) = pattern.get(at) {
            match f {
                b'-' | b'_' | b'0' => pad = Some(f),
                b'^' => upper = true,
                b'#' => swap = true,
                _ => break,
            }
            at += 1;
        }
        let mut width = None;
        while let Some(d) = pattern.get(at).filter(|d| d.is_ascii_digit()) {
            width = Some(width.unwrap_or(0) * 10 + usize::from(d - b'0'));
            at += 1;
        }
        while matches!(pattern.get(at), Some(b'E' | b'O')) {
            at += 1;
        }
        let Some(&conv) = pattern.get(at) else {
            out.extend_from_slice(&pattern[start..]);
            break;
        };
        at += 1;
        let hour12 = if tm.hour % 12 == 0 { 12 } else { tm.hour % 12 };
        // A number with its default padding, or text.
        enum Piece {
            Num(i64, usize, u8),
            Text(String),
        }
        let piece = match conv {
            b'a' => Piece::Text(DAYS[tm.wday as usize][..3].to_owned()),
            b'A' => Piece::Text(DAYS[tm.wday as usize].to_owned()),
            b'b' | b'h' => Piece::Text(MONTHS[tm.month as usize][..3].to_owned()),
            b'B' => Piece::Text(MONTHS[tm.month as usize].to_owned()),
            b'c' => Piece::Text(text(&strftime(b"%a %b %e %H:%M:%S %Y", tm, t))),
            b'C' => Piece::Num(tm.year.div_euclid(100), 2, b'0'),
            b'd' => Piece::Num(tm.day, 2, b'0'),
            b'D' | b'x' => Piece::Text(text(&strftime(b"%m/%d/%y", tm, t))),
            b'e' => Piece::Num(tm.day, 2, b' '),
            b'F' => Piece::Text(text(&strftime(b"%Y-%m-%d", tm, t))),
            b'g' => Piece::Num(iso_week(tm).0.rem_euclid(100), 2, b'0'),
            b'G' => Piece::Num(iso_week(tm).0, 1, b'0'),
            b'H' => Piece::Num(tm.hour, 2, b'0'),
            b'I' => Piece::Num(hour12, 2, b'0'),
            b'j' => Piece::Num(tm.yday + 1, 3, b'0'),
            b'k' => Piece::Num(tm.hour, 2, b' '),
            b'l' => Piece::Num(hour12, 2, b' '),
            b'm' => Piece::Num(tm.month + 1, 2, b'0'),
            b'M' => Piece::Num(tm.minute, 2, b'0'),
            b'n' => Piece::Text("\n".to_owned()),
            b'p' => Piece::Text(if tm.hour < 12 { "AM" } else { "PM" }.to_owned()),
            b'P' => Piece::Text(if tm.hour < 12 { "am" } else { "pm" }.to_owned()),
            b'r' => Piece::Text(text(&strftime(b"%I:%M:%S %p", tm, t))),
            b'R' => Piece::Text(text(&strftime(b"%H:%M", tm, t))),
            b's' => Piece::Num(t, 1, b'0'),
            b'S' => Piece::Num(tm.second, 2, b'0'),
            b't' => Piece::Text("\t".to_owned()),
            b'T' | b'X' => Piece::Text(text(&strftime(b"%H:%M:%S", tm, t))),
            b'u' => Piece::Num(if tm.wday == 0 { 7 } else { tm.wday }, 1, b'0'),
            b'U' => Piece::Num((tm.yday + 7 - tm.wday) / 7, 2, b'0'),
            b'V' => Piece::Num(iso_week(tm).1, 2, b'0'),
            b'w' => Piece::Num(tm.wday, 1, b'0'),
            b'W' => Piece::Num((tm.yday + 7 - (tm.wday + 6) % 7) / 7, 2, b'0'),
            b'y' => Piece::Num(tm.year.rem_euclid(100), 2, b'0'),
            b'Y' => Piece::Num(tm.year, 1, b'0'),
            b'z' => Piece::Text("+0000".to_owned()),
            b'Z' => Piece::Text("GMT".to_owned()),
            b'%' => Piece::Text("%".to_owned()),
            _ => {
                out.extend_from_slice(&pattern[start..at]);
                continue;
            }
        };
        match piece {
            Piece::Num(n, digits, fill) => {
                let fill = match pad {
                    Some(b'-') => None,
                    Some(b'_') => Some(b' '),
                    Some(b'0') => Some(b'0'),
                    _ => Some(fill),
                };
                let body = n.unsigned_abs().to_string();
                let want = width.unwrap_or(digits);
                let sign = if n < 0 { "-" } else { "" };
                let short = want.saturating_sub(body.len() + sign.len());
                match fill {
                    None => out.extend_from_slice(format!("{sign}{body}").as_bytes()),
                    Some(b'0') => {
                        out.extend_from_slice(sign.as_bytes());
                        out.extend(std::iter::repeat_n(b'0', short));
                        out.extend_from_slice(body.as_bytes());
                    }
                    Some(c) => {
                        out.extend(std::iter::repeat_n(c, short));
                        out.extend_from_slice(format!("{sign}{body}").as_bytes());
                    }
                }
            }
            Piece::Text(mut s) => {
                if upper || (swap && matches!(conv, b'a' | b'A' | b'b' | b'B' | b'h')) {
                    s = s.to_uppercase();
                } else if swap && matches!(conv, b'p' | b'Z') {
                    s = s.to_lowercase();
                }
                let fill = if pad == Some(b'0') { b'0' } else { b' ' };
                let short = width.unwrap_or(0).saturating_sub(s.len());
                out.extend(std::iter::repeat_n(fill, short));
                out.extend_from_slice(s.as_bytes());
            }
        }
    }
    out
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// C's `strptime` as glibc reads, then `timegm`: fields not given are those of a zeroed
/// `struct tm` (1900, January, day 0), and text after the pattern is ignored. `None` when the
/// text does not match.
fn strptime(input: &[u8], pattern: &[u8]) -> Option<i64> {
    let mut year = 1900i64;
    let mut month = 0i64; // 0–11
    let mut day = 0i64;
    let (mut hour, mut minute, mut second) = (0i64, 0i64, 0i64);
    let mut yday: Option<i64> = None;
    let (mut have_month, mut have_day) = (false, false);
    let mut pm: Option<bool> = None;
    let mut century: Option<i64> = None;
    let mut short_year: Option<i64> = None;
    let mut epoch: Option<i64> = None;
    let mut at = 0;
    let skip_space = |at: &mut usize| {
        while input.get(*at).is_some_and(u8::is_ascii_whitespace) {
            *at += 1;
        }
    };
    // Up to `max` digits, within `lo..=hi`.
    let num = |at: &mut usize, max: usize, lo: i64, hi: i64| -> Option<i64> {
        skip_space(at);
        let start = *at;
        while *at < input.len() && *at - start < max && input[*at].is_ascii_digit() {
            *at += 1;
        }
        if *at == start {
            return None;
        }
        let value: i64 = std::str::from_utf8(&input[start..*at]).ok()?.parse().ok()?;
        (lo..=hi).contains(&value).then_some(value)
    };
    let name = |at: &mut usize, names: &[&str]| -> Option<usize> {
        skip_space(at);
        // The longest name that matches, full or abbreviated, ignoring case.
        let rest = &input[*at..];
        let mut best: Option<(usize, usize)> = None;
        for (i, full) in names.iter().enumerate() {
            for candidate in [*full, &full[..3]] {
                let c = candidate.as_bytes();
                if rest.len() >= c.len()
                    && rest[..c.len()].eq_ignore_ascii_case(c)
                    && best.is_none_or(|(_, len)| c.len() > len)
                {
                    best = Some((i, c.len()));
                }
            }
        }
        let (i, len) = best?;
        *at += len;
        Some(i)
    };
    let mut expanded: Vec<u8> = Vec::new();
    // The composite conversions, written out.
    let mut p = 0;
    while p < pattern.len() {
        if pattern[p] == b'%' {
            let composite: Option<&[u8]> = match pattern.get(p + 1) {
                Some(b'F') => Some(b"%Y-%m-%d"),
                Some(b'T') => Some(b"%H:%M:%S"),
                Some(b'R') => Some(b"%H:%M"),
                Some(b'D') => Some(b"%m/%d/%y"),
                Some(b'r') => Some(b"%I:%M:%S %p"),
                _ => None,
            };
            if let Some(c) = composite {
                expanded.extend_from_slice(c);
                p += 2;
                continue;
            }
            if let Some(&n) = pattern.get(p + 1) {
                expanded.extend_from_slice(&[b'%', n]);
                p += 2;
                continue;
            }
        }
        expanded.push(pattern[p]);
        p += 1;
    }
    let pattern = expanded;
    let mut p = 0;
    while p < pattern.len() {
        let c = pattern[p];
        if c.is_ascii_whitespace() {
            skip_space(&mut at);
            p += 1;
            continue;
        }
        if c != b'%' {
            if input.get(at) != Some(&c) {
                return None;
            }
            at += 1;
            p += 1;
            continue;
        }
        let conv = *pattern.get(p + 1)?;
        p += 2;
        match conv {
            b'%' => {
                skip_space(&mut at);
                if input.get(at) != Some(&b'%') {
                    return None;
                }
                at += 1;
            }
            b'Y' => year = num(&mut at, 4, 0, 9999)?,
            b'C' => century = Some(num(&mut at, 2, 0, 99)?),
            b'y' => short_year = Some(num(&mut at, 2, 0, 99)?),
            b'm' => {
                month = num(&mut at, 2, 1, 12)? - 1;
                have_month = true;
            }
            b'd' | b'e' => {
                day = num(&mut at, 2, 1, 31)?;
                have_day = true;
            }
            b'H' | b'k' => hour = num(&mut at, 2, 0, 23)?,
            b'I' | b'l' => hour = num(&mut at, 2, 1, 12)? % 12,
            b'M' => minute = num(&mut at, 2, 0, 59)?,
            b'S' => second = num(&mut at, 2, 0, 61)?,
            b'j' => yday = Some(num(&mut at, 3, 1, 366)? - 1),
            b'b' | b'B' | b'h' => {
                month = name(&mut at, &MONTHS)? as i64;
                have_month = true;
            }
            b'a' | b'A' => {
                name(&mut at, &DAYS)?;
            }
            b'u' => {
                num(&mut at, 1, 1, 7)?;
            }
            b'w' => {
                num(&mut at, 1, 0, 6)?;
            }
            b'U'..=b'W' => {
                num(&mut at, 2, 0, 53)?;
            }
            b'p' | b'P' => {
                skip_space(&mut at);
                let rest = &input[at..];
                if rest.len() >= 2 && rest[..2].eq_ignore_ascii_case(b"AM") {
                    pm = Some(false);
                } else if rest.len() >= 2 && rest[..2].eq_ignore_ascii_case(b"PM") {
                    pm = Some(true);
                } else {
                    return None;
                }
                at += 2;
            }
            b's' => {
                skip_space(&mut at);
                let start = at;
                while input.get(at).is_some_and(u8::is_ascii_digit) {
                    at += 1;
                }
                // Digits only: glibc takes no sign here.
                epoch = Some(std::str::from_utf8(&input[start..at]).ok()?.parse().ok()?);
            }
            b'n' | b't' => skip_space(&mut at),
            b'z' => {
                skip_space(&mut at);
                if matches!(input.get(at), Some(b'+' | b'-')) {
                    at += 1;
                }
                while input.get(at).is_some_and(u8::is_ascii_digit) {
                    at += 1;
                }
            }
            b'Z' => {
                while input.get(at).is_some_and(|b| b.is_ascii_alphabetic()) {
                    at += 1;
                }
            }
            _ => return None,
        }
    }
    if let Some(seconds) = epoch {
        return Some(seconds);
    }
    if let Some(y) = short_year {
        year = match century {
            Some(c) => c * 100 + y,
            None if y < 69 => 2000 + y,
            None => 1900 + y,
        };
    } else if let Some(c) = century {
        year = c * 100;
    }
    if pm == Some(true) {
        hour += 12;
    }
    // A day of the year gives the month and the day when they are not given. glibc walks its
    // table of month starts (a row for common years, then one for leap years) past the row's
    // end for day 366 of a common year, into the next row, as this does.
    if let Some(yday) = yday {
        const STARTS: [i64; 26] = [
            0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365, // common
            0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335, 366, // leap
        ];
        let row = if leap(year) { 13 } else { 0 };
        let mut t = 0;
        while row + t < STARTS.len() && STARTS[row + t] <= yday {
            t += 1;
        }
        let t = t.max(1);
        if !have_month {
            month = t as i64 - 1;
        }
        if !have_day {
            day = yday - STARTS[(row + t - 1).min(STARTS.len() - 1)] + 1;
        }
    }
    // `timegm` rolls months past December into the next years.
    let (year, month) = (year + month.div_euclid(12), month.rem_euclid(12));
    let days = days_from_civil(i128::from(year), i128::from(month + 1), 1) + i128::from(day - 1);
    let seconds = days * 86_400 + i128::from(hour * 3600 + minute * 60 + second);
    i64::try_from(seconds).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_of(v: Val) -> String {
        match v {
            Val::Num(n) => format_number(n),
            Val::Text(t) => String::from_utf8(t).unwrap(),
            Val::Nil => "nil".to_owned(),
            Val::List(items) => format!(
                "[{}]",
                items
                    .into_iter()
                    .map(|i| String::from_utf8(i).unwrap())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        }
    }

    fn s(text: &str) -> Val {
        Val::Text(text.as_bytes().to_vec())
    }

    fn call_ok(name: &str, args: &[Val]) -> String {
        text_of(call(name, args).unwrap_or_else(|e| panic!("{name}: {e}")))
    }

    #[test]
    fn strings_follow_the_spec() {
        let n = Val::Num;
        for (name, args, want) in [
            ("upper", vec![s("aBc1é")], "ABC1é"),
            ("upper", vec![n(1.0)], "nil"),
            ("strlen", vec![s("é")], "2"),
            ("contains", vec![s("aaa"), s("aa")], "2"),
            ("contains", vec![s("banana"), s("")], "7"),
            ("startswith", vec![s("abc"), s("abcd")], "0"),
            ("substr", vec![s("hello"), n(1.0), n(3.0)], "ell"),
            ("substr", vec![s("hello"), n(-2.0), n(2.0)], "lo"),
            ("substr", vec![s("hello"), n(2.0), n(-1.0)], "ll"),
            ("substr", vec![s("hello"), n(-6.0), n(2.0)], ""),
            ("substr", vec![s("hello"), n(1.0), n(1e10)], ""),
            ("substr", vec![s("hello"), n(1.7), n(2.2)], "el"),
            ("format", vec![s("a%sb%%c%s"), n(1.0), n(2.0)], "a1b%c2"),
            (
                "format",
                vec![s("%s"), n(2f64.powi(62))],
                "4611686018427387904",
            ),
            ("split", vec![s("a, b ,c")], "[a,b,c]"),
            ("split", vec![s("aXbYc"), s("XY"), s(" ")], "[a,b,c]"),
            ("split", vec![s("a,b"), s(","), s("ab")], "[]"),
        ] {
            assert_eq!(call_ok(name, &args), want, "{name}");
        }
        for (name, args, want) in [
            ("strlen", vec![n(1.0)], "Invalid type (1) for argument 0 in function 'strlen'. VALIDATE_ARG__STRING(v, 0) was false."),
            ("substr", vec![n(1.0), s("a"), n(2.0)], "Invalid type (3) for argument 1 in function 'substr'. VALIDATE_ARG__TYPE(v, RSValue_Number) was false."),
            ("substr", vec![Val::Nil, n(0.0), n(2.0)], "Invalid type for substr. Expected string"),
            ("format", vec![s("%")], "Bad format string!"),
            ("format", vec![s("%d")], "Not enough arguments for format"),
            ("format", vec![s("%d"), n(1.0)], "Unknown format specifier passed"),
            ("timefmt", vec![n(1.0), n(2.0)], "Invalid type (1) for argument 1 in function 'time'. VALIDATE_ARG__TYPE(v, RSValue_String) was false."),
        ] {
            assert_eq!(call(name, &args), Err(want.to_owned()), "{name}");
        }
    }

    #[test]
    fn dates_follow_the_spec() {
        let n = Val::Num;
        for (name, args, want) in [
            ("timefmt", vec![n(1_700_000_000.9)], "2023-11-14T22:13:20Z"),
            ("timefmt", vec![n(-1.0)], "1969-12-31T23:59:59Z"),
            ("timefmt", vec![n(-62_167_219_201.0)], "-1-12-31T23:59:59Z"),
            ("timefmt", vec![n(1e20)], "nil"),
            ("timefmt", vec![n(1_700_000_000.0), s("")], "nil"),
            (
                "timefmt",
                vec![n(1_700_000_000.0), s("%c|%D|%r|%e|%j|%U|%W|%V|%G|%u|%Q|%")],
                "Tue Nov 14 22:13:20 2023|11/14/23|10:13:20 PM|14|318|46|46|46|2023|2|%Q|%",
            ),
            (
                "timefmt",
                vec![n(1_700_000_000.0), s("%-d %5Y %_m %0e %^a %#b %Ey %Od")],
                "14 02023 11 14 TUE NOV 23 14",
            ),
            (
                "parsetime",
                vec![s("2023-11-14T22:13:20Z"), s("%FT%TZ")],
                "1700000000",
            ),
            ("parsetime", vec![s("1970"), s("%Y")], "-86400"),
            ("parsetime", vec![s("23"), s("%H")], "-2208992400"),
            (
                "parsetime",
                vec![s("2023-02-30"), s("%Y-%m-%d")],
                "1677715200",
            ),
            ("parsetime", vec![s("2023 318"), s("%Y %j")], "1699920000"),
            ("parsetime", vec![s("2023 366"), s("%Y %j")], "1738281600"),
            ("parsetime", vec![s("-100"), s("%s")], "nil"),
            (
                "parsetime",
                vec![s("10:30 PM"), s("%I:%M %p")],
                "-2208994200",
            ),
            (
                "parsetime",
                vec![s("Tue Nov 14 2023"), s("%a %b %d %Y")],
                "1699920000",
            ),
            ("parsetime", vec![s("12345"), s("%Y")], "-23225961600"),
            ("parsetime", vec![s("68"), s("%y")], "3092515200"),
            ("parsetime", vec![s("2023-13-01"), s("%Y-%m-%d")], "nil"),
            ("parsetime", vec![s("X2023"), s("x%Y")], "nil"),
            ("day", vec![n(1_700_000_000.0)], "1699920000"),
            ("hour", vec![n(1_700_000_000.7)], "1699999200"),
            ("minute", vec![n(1e15)], "999999999999960"),
            ("month", vec![n(1_700_000_000.0)], "1698796800"),
            ("dayofweek", vec![n(1_700_000_000.0)], "2"),
            ("dayofyear", vec![n(1_703_980_800.0)], "364"),
            ("monthofyear", vec![n(1_700_000_000.0)], "10"),
            ("year", vec![s("1700000000")], "2023"),
            ("day", vec![n(-1.0)], "nil"),
            // Redis's own calendar drifts after 2100, and its year wraps in a C int.
            ("day", vec![n(1e15)], "1000020534336000"),
            ("day", vec![n(1e11)], "100002038400"),
            ("year", vec![n(1e17)], "-1126091476"),
            ("year", vec![n(1e20)], "-219246529"),
        ] {
            assert_eq!(call_ok(name, &args), want, "{name}({args:?})");
        }
    }
}
