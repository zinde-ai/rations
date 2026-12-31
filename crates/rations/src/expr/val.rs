//! The value type of the expression language and the way numbers are printed.

/// A value of a row: a field's value, a group value or a reducer's result.
#[derive(Debug, Clone, PartialEq)]
pub enum Val {
    /// No value.
    Nil,
    /// A number.
    Num(f64),
    /// A byte string.
    Text(Vec<u8>),
    /// A list of byte strings (`TOLIST` and `RANDOM_SAMPLE`).
    List(Vec<Vec<u8>>),
}

impl Val {
    /// The value as a number, if it is one or reads as one (Redis converts strings).
    pub fn number(&self) -> Option<f64> {
        match self {
            Val::Nil => None,
            Val::Num(n) => Some(*n),
            Val::Text(t) => std::str::from_utf8(t).ok()?.trim().parse().ok(),
            Val::List(_) => None,
        }
    }

    /// The value's bytes as a reducer reads them (numbers as Redis prints them).
    pub fn bytes(&self) -> Option<Vec<u8>> {
        match self {
            Val::Nil | Val::List(_) => None,
            Val::Num(n) => Some(format_number(*n).into_bytes()),
            Val::Text(t) => Some(t.clone()),
        }
    }
}

/// A number the way Redis prints one: an integer in full when it is one (and fits 64 bits),
/// else C's `%.12g`.
pub fn format_number(value: f64) -> String {
    // 2^63: the first value past the 64-bit integers.
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if value.fract() == 0.0 && (-LIMIT..LIMIT).contains(&value) {
        return format!("{}", value as i64);
    }
    g(value, 12)
}

/// C's `%.<precision>g` (`precision` significant digits, 1 or more).
pub fn g(value: f64, precision: usize) -> String {
    if value.is_nan() {
        // An invalid operation's NaN is negative on Redis's machine and prints as `-nan`.
        return if value.is_sign_negative() {
            "-nan"
        } else {
            "nan"
        }
        .to_owned();
    }
    if value.is_infinite() {
        return if value < 0.0 { "-inf" } else { "inf" }.to_owned();
    }
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.to_owned();
    }
    let precision = precision.max(1);
    // `precision` significant digits, then the exponent they end up with.
    let scientific = format!("{value:.*e}", precision - 1);
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let strip = |text: &str| -> String {
        if text.contains('.') {
            text.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            text.to_owned()
        }
    };
    let limit = i32::try_from(precision).unwrap_or(i32::MAX);
    if (-4..limit).contains(&exponent) {
        let decimals = usize::try_from(limit - 1 - exponent).unwrap_or(0);
        strip(&format!("{value:.decimals$}"))
    } else {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{}e{sign}{:02}", strip(mantissa), exponent.abs())
    }
}
