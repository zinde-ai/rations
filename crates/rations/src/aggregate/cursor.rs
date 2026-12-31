//! The options of a cursor and how RediSearch reads their numbers.

/// The options of a cursor as the wire gives them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// Rows per batch.
    pub count: Option<u32>,
    /// Milliseconds the cursor may stay unread.
    pub max_idle: Option<u32>,
}

/// C's `isspace`.
fn c_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// C's `strtoll(text, &end, 10)` when it reads all of `text`: the value, held at the 64-bit
/// limits when it overflows. `None` when text is left over.
fn strtoll(text: &[u8]) -> Option<i64> {
    let mut at = text.iter().take_while(|b| c_space(**b)).count();
    let negative = match text.get(at) {
        Some(b'-') => {
            at += 1;
            true
        }
        Some(b'+') => {
            at += 1;
            false
        }
        _ => false,
    };
    let digits = &text[at..];
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        // With no digit nothing is read, and the end is the start.
        return (text.is_empty()).then_some(0);
    }
    let mut value: i64 = 0;
    for &byte in digits {
        let digit = i64::from(byte - b'0');
        let next = value.checked_mul(10).and_then(|v| {
            if negative {
                v.checked_sub(digit)
            } else {
                v.checked_add(digit)
            }
        });
        match next {
            Some(next) => value = next,
            None => return Some(if negative { i64::MIN } else { i64::MAX }),
        }
    }
    Some(value)
}

/// The digits after the `0x` of a C hexadecimal float: hexadecimal digits, maybe a `.` and
/// more of them, then maybe `p` and a decimal power of two.
fn hex_float(text: &str) -> Option<f64> {
    let (mantissa, power) = match text.find(['p', 'P']) {
        Some(at) => (&text[..at], Some(&text[at + 1..])),
        None => (text, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let mut value = 0f64;
    for c in whole.chars() {
        value = value * 16.0 + f64::from(c.to_digit(16)?);
    }
    let mut scale = 1.0 / 16.0;
    for c in fraction.chars() {
        value += f64::from(c.to_digit(16)?) * scale;
        scale /= 16.0;
    }
    if let Some(power) = power {
        value *= 2f64.powi(power.parse().ok()?);
    }
    Some(value)
}

/// C's `strtod` when it reads all of `text` and does not overflow: white space, a sign, then
/// a decimal or a `0x` hexadecimal number, `inf` or `nan`. `None` otherwise, and for an
/// infinity (`strtod` gives `HUGE_VAL`, which RediSearch refuses).
fn strtod(text: &[u8]) -> Option<f64> {
    let start = text.iter().take_while(|b| c_space(**b)).count();
    let body = std::str::from_utf8(&text[start..]).ok()?;
    let (negative, unsigned) = match body.as_bytes().first() {
        Some(b'-') => (true, &body[1..]),
        Some(b'+') => (false, &body[1..]),
        _ => (false, body),
    };
    let value = match unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        Some(hex) => hex_float(hex)?,
        // Rust reads the same decimal forms ("5", "5.", ".5", "1e3", "inf", "nan"), and a
        // sign, which must not come twice.
        None if unsigned.starts_with(['+', '-']) => return None,
        None => unsigned.parse::<f64>().ok()?,
    };
    if value.is_infinite() {
        return None;
    }
    Some(if negative { -value } else { value })
}

/// The batch size or idle time of a cursor, read as RediSearch reads a count of at least 1
/// (`AC_GetU32`): an integer as `strtoll` reads it, else a whole number as `strtod` reads it.
/// Why it is not one, in Redis's words, otherwise.
pub fn whole_number(arg: &[u8]) -> Result<u32, &'static str> {
    const PARSE: &str = "Could not convert argument to expected type";
    const BOUNDS: &str = "Value is outside acceptable bounds";
    let n = match strtoll(arg) {
        Some(n) if n != i64::MIN && n != i64::MAX => n,
        _ => {
            let value = strtod(arg).ok_or(PARSE)?;
            // RediSearch reads the double with the same lower bound, and any failure there
            // is a parse error; so is a fraction or a value past 64 bits.
            // NaN is in no range.
            if !(1.0..9_223_372_036_854_775_808.0).contains(&value) || value.fract() != 0.0 {
                return Err(PARSE);
            }
            value as i64
        }
    };
    if n < 1 {
        return Err(BOUNDS);
    }
    u32::try_from(n).map_err(|_| BOUNDS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_read_as_specified() {
        let ok =
            |text: &str| whole_number(text.as_bytes()).unwrap_or_else(|e| panic!("{text}: {e}"));
        for (text, n) in [
            ("5", 5),
            ("+5", 5),
            (" 5", 5),
            ("5.0", 5),
            (" 5.0", 5),
            (".5e1", 5),
            ("1e3", 1000),
            ("0x10", 16),
            ("0x1p2", 4),
            ("4294967295", u32::MAX),
        ] {
            assert_eq!(ok(text), n, "{text}");
        }
        let parse = "Could not convert argument to expected type";
        let bounds = "Value is outside acceptable bounds";
        for (text, why) in [
            ("5 ", parse),
            ("5abc", parse),
            ("1.5", parse),
            ("0.0", parse),
            ("-5.0", parse),
            ("inf", parse),
            ("nan", parse),
            ("1e19", parse),
            ("9223372036854775807", parse),
            ("9223372036854775808", parse),
            ("+-5", parse),
            ("0x", parse),
            ("", bounds),
            ("0", bounds),
            ("-0", bounds),
            ("-1", bounds),
            ("4294967296", bounds),
            ("4294967296.0", bounds),
        ] {
            assert_eq!(whole_number(text.as_bytes()), Err(why), "{text:?}");
        }
    }
}
