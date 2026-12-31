//! Value types shared by every module: compact ids and [`Number`].

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::error::{Error, Result};

/// Id of a record inside one shard. Compact, and reused after the record is deleted
///.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RecordId(pub u32);

/// Id of a field name, shared by all collections of one database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldId(pub u32);

/// Id of a value entry in a shard's dictionary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueId(pub u32);

/// A finite 64-bit floating-point number with a total order.
///
/// `NaN` and `±inf` cannot be represented, and `-0.0` is stored as `0.0`, so `Number`
/// implements [`Eq`], [`Ord`] and [`Hash`] consistently with numeric equality.
/// [`Display`](fmt::Display) gives the canonical text form.
///
/// ```
/// use rations::Number;
///
/// let n = Number::parse(b"10.50")?;
/// assert_eq!(n.to_string(), "10.5");
/// assert_eq!(Number::parse(b"1e1")?, Number::parse(b"10")?);
/// assert!(Number::parse(b"NaN").is_err());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Number(f64);

impl Number {
    /// Wraps a float. Fails with [`Error::InvalidNumber`] if it is `NaN` or infinite.
    /// `-0.0` becomes `0.0`.
    ///
    /// ```
    /// use rations::Number;
    ///
    /// assert_eq!(Number::new(-0.0)?, Number::new(0.0)?);
    /// assert!(Number::new(f64::INFINITY).is_err());
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn new(value: f64) -> Result<Number> {
        if !value.is_finite() {
            return Err(Error::InvalidNumber(value.to_string()));
        }
        // `-0.0 + 0.0 == +0.0`; every other value is unchanged.
        Ok(Number(value + 0.0))
    }

    /// Parses a decimal number such as `10`, `-3.25`, `.5` or `1e-3`.
    ///
    /// Accepts an optional sign, digits with an optional decimal point, and an optional
    /// exponent. Rejects with [`Error::InvalidNumber`] anything else, including
    /// surrounding whitespace, `NaN`, `inf`/`infinity`, and values too large to be
    /// finite (such as `1e400`) and nonzero values too small to represent (such as
    /// `1e-400`, which would round to `0`).
    pub fn parse(bytes: &[u8]) -> Result<Number> {
        let invalid = || Error::InvalidNumber(String::from_utf8_lossy(bytes).into_owned());
        // Allow only the characters of the decimal grammar: this rejects whitespace and
        // the words `nan`, `inf` and `infinity` that `f64::from_str` would accept.
        if !bytes
            .iter()
            .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
        {
            return Err(invalid());
        }
        let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
        let value: f64 = text.parse().map_err(|_| invalid())?;
        // Reject underflow: a nonzero mantissa digit that still rounds to zero.
        let mantissa = text.split(['e', 'E']).next().unwrap_or("");
        if value == 0.0 && mantissa.bytes().any(|b| matches!(b, b'1'..=b'9')) {
            return Err(invalid());
        }
        Number::new(value).map_err(|_| invalid())
    }

    /// The wrapped float. Never `NaN`, infinite or `-0.0`.
    ///
    /// ```
    /// use rations::Number;
    ///
    /// assert_eq!(Number::parse(b"2.5")?.get(), 2.5);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for Number {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Number {}

impl PartialOrd for Number {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Number {
    fn cmp(&self, other: &Self) -> Ordering {
        // No NaN and no -0.0, so the IEEE total order is the numeric order.
        self.0.total_cmp(&other.0)
    }
}

impl Hash for Number {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Equal numbers have equal bits because -0.0 is normalised away.
        self.0.to_bits().hash(state);
    }
}

impl fmt::Display for Number {
    /// The canonical form: the shortest digits that parse back to the same number,
    /// written in plain decimal notation without an exponent, trailing zeros or a
    /// trailing decimal point (`10.50` → `10.5`, `1e1` → `10`). Very large or very
    /// small magnitudes therefore produce long strings (`1e300` is 301 characters).
    ///
    /// Plain `{}` (and so `to_string()`) gives the canonical form; formatting flags
    /// such as width or precision behave exactly as they do for `f64`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::hash_map::DefaultHasher;

    fn canon(input: &str) -> String {
        match Number::parse(input.as_bytes()) {
            Ok(n) => n.to_string(),
            Err(e) => panic!("{input:?} should parse: {e}"),
        }
    }

    #[test]
    fn parse_and_format_table() {
        let cases = [
            // integers
            ("0", "0"),
            ("7", "7"),
            ("-42", "-42"),
            ("+5", "5"),
            ("007", "7"),
            // decimals
            ("10.50", "10.5"),
            ("10.0", "10"),
            ("10.", "10"),
            (".5", "0.5"),
            ("-0.25", "-0.25"),
            ("3.14159", "3.14159"),
            ("0.1", "0.1"),
            // exponents
            ("1e1", "10"),
            ("1E1", "10"),
            ("1e+2", "100"),
            ("2.5e-3", "0.0025"),
            ("-1.5e3", "-1500"),
            // negative zero
            ("-0", "0"),
            ("-0.0", "0"),
            ("-0e5", "0"),
            ("0e-400", "0"),
            ("0.000e-999", "0"),
            // large values round-trip exactly up to 9e15
            ("9e15", "9000000000000000"),
            ("9000000000000000", "9000000000000000"),
            ("-9000000000000000", "-9000000000000000"),
            ("8999999999999999", "8999999999999999"),
            ("1234567890123456", "1234567890123456"),
            ("4503599627370497", "4503599627370497"),
        ];
        for (input, expected) in cases {
            assert_eq!(canon(input), expected, "input {input:?}");
            // The canonical form is a fixed point.
            assert_eq!(canon(expected), expected, "canonical {expected:?}");
        }
    }

    #[test]
    fn large_integers_round_trip_exactly() {
        for i in [
            1_i64,
            999_999_999_999_999,
            8_999_999_999_999_999 / 1000,
            8_999_999_999_999_999,
            9_000_000_000_000_000,
        ] {
            for v in [i, -i] {
                let s = v.to_string();
                let n = Number::parse(s.as_bytes()).map(|n| n.to_string());
                assert_eq!(n.ok().as_deref(), Some(s.as_str()));
            }
        }
    }

    #[test]
    fn parse_rejects_table() {
        let cases: [&[u8]; 31] = [
            b"",
            b" ",
            b" 1",
            b"1 ",
            b"\t1",
            b"1\n",
            b"1 000",
            b"NaN",
            b"nan",
            b"-nan",
            b"inf",
            b"-inf",
            b"+inf",
            b"Infinity",
            b"infinity",
            b"1e400",
            b"-1e400",
            b"1e-400",
            b"-1e-400",
            b"0.0001e-320",
            b"abc",
            b"1a",
            b"0x10",
            b"1_000",
            b"1,5",
            b".",
            b"-",
            b"e5",
            b"1e",
            b"--1",
            b"\xff1",
        ];
        for input in cases {
            match Number::parse(input) {
                Err(Error::InvalidNumber(_)) => {}
                other => panic!("{:?} should be rejected, got {other:?}", input),
            }
        }
    }

    #[test]
    fn smallest_subnormal_is_not_underflow() -> Result<()> {
        // 5e-324 is the smallest positive f64; 3e-324 rounds up to it, not to zero.
        assert_eq!(Number::parse(b"5e-324")?.get(), 5e-324);
        assert_eq!(Number::parse(b"3e-324")?.get(), 5e-324);
        assert_eq!(Number::parse(b"-5e-324")?.get(), -5e-324);
        Ok(())
    }

    #[test]
    fn display_flags_behave_like_f64() -> Result<()> {
        let n = Number::parse(b"10.50")?;
        assert_eq!(format!("{n}"), "10.5");
        assert_eq!(format!("{n:.2}"), format!("{:.2}", 10.5_f64));
        assert_eq!(format!("{n:>6}"), format!("{:>6}", 10.5_f64));
        Ok(())
    }

    #[test]
    fn new_rejects_non_finite() {
        for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(matches!(Number::new(v), Err(Error::InvalidNumber(_))));
        }
    }

    fn hash_of(n: Number) -> u64 {
        let mut h = DefaultHasher::new();
        n.hash(&mut h);
        h.finish()
    }

    #[test]
    fn negative_zero_equals_zero() -> Result<()> {
        let neg = Number::new(-0.0)?;
        let pos = Number::new(0.0)?;
        assert_eq!(neg, pos);
        assert_eq!(neg.cmp(&pos), Ordering::Equal);
        assert_eq!(hash_of(neg), hash_of(pos));
        assert!(neg.get().is_sign_positive());
        assert_eq!(Number::parse(b"-0")?, Number::parse(b"0")?);
        Ok(())
    }

    #[test]
    fn total_order_is_numeric() -> Result<()> {
        let mut v: Vec<Number> = ["10", "9", "-1", "0", "1e1", "-0", "2.5", "-1e300", "1e300"]
            .iter()
            .map(|s| Number::parse(s.as_bytes()))
            .collect::<Result<_>>()?;
        v.sort();
        let out: Vec<f64> = v.iter().map(|n| n.get()).collect();
        assert_eq!(out, [-1e300, -1.0, 0.0, 0.0, 2.5, 9.0, 10.0, 10.0, 1e300]);
        assert_eq!(Number::parse(b"10")?, Number::parse(b"10.0")?);
        assert_eq!(
            hash_of(Number::parse(b"10")?),
            hash_of(Number::parse(b"1e1")?)
        );
        Ok(())
    }

    #[test]
    fn ids_are_copy_and_ordered() {
        let a = RecordId(1);
        let b = a;
        assert_eq!(a, b);
        assert!(FieldId(1) < FieldId(2));
        assert_eq!(ValueId(3).0, 3);
    }
}
