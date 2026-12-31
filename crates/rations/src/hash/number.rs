//! Numbers and patterns as Redis reads them (for `hash_increment`,
//! `hash_increment_float` and `hash_fields_matching`).

/// The significant digits of the smallest number a C `long double` (x87, 64-bit mantissa)
/// cannot hold: its largest value plus half a unit in the last place, about `1.19e4932`.
const LONG_DOUBLE_OVERFLOW: &[u8] = b"1189731495357231765053511589829488667966254005";

/// The significant digits of the largest non-zero number that rounds to zero in a C `long
/// double`: half its smallest subnormal, 2^-16446, about `1.82e-4951`.
const LONG_DOUBLE_UNDERFLOW: &[u8] = b"1822599765941237301264202966809709908199525408";

/// Redis's `string2ll`: optional `-`, digits, no leading zero, fits an `i64`.
pub fn parse_int(arg: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(arg).ok()?;
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
        || text == "-0"
    {
        return None;
    }
    text.parse().ok()
}

/// A number as `hash_increment_float` reads it, like Redis's `string2ld` (C's `strtold`): the whole
/// text, decimal or hexadecimal (`0x1.8p3`), with an optional sign and exponent, or `inf` /
/// `infinity` in any case; no spaces around it, no `nan`, and shorter than 5120 bytes. A number
/// that a C `long double` cannot hold (one that overflows, or a non-zero one that rounds to
/// zero) is refused, as Redis refuses it. Read as a 64-bit float,
/// so a number beyond f64's range but within long double's is infinite (or zero).
pub fn parse_float(text: &[u8]) -> Option<f64> {
    if text.is_empty() || text.len() >= 5120 {
        return None;
    }
    let text = std::str::from_utf8(text).ok()?;
    let (negative, unsigned) = match text.as_bytes()[0] {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    if unsigned.starts_with(['+', '-']) {
        return None;
    }
    let hex = unsigned.len() > 2
        && unsigned
            .as_bytes()
            .get(..2)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"0x"));
    let magnitude = if hex {
        // The two bytes checked are ASCII, so byte 2 is a character boundary.
        parse_hex_float(&unsigned[2..])?
    } else if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        f64::INFINITY
    } else if unsigned
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
        && unsigned.bytes().any(|b| b.is_ascii_digit())
    {
        // Rust's own reader takes the same decimal forms (`5.`, `.5`, `1e+2`); the check above
        // keeps out what it reads and C does not (`nan`, `inf` was handled).
        let value = unsigned.parse::<f64>().ok()?;
        if beyond_long_double(unsigned) {
            return None;
        }
        value
    } else {
        return None;
    };
    Some(if negative { -magnitude } else { magnitude })
}

/// Whether a decimal number (digits, an optional `.`, an optional exponent; as Rust's reader
/// accepted it) is out of a C `long double`'s range: at or above [`LONG_DOUBLE_OVERFLOW`] ×
/// 10^4932, or non-zero and at or below [`LONG_DOUBLE_UNDERFLOW`] × 10^-4951. The thresholds
/// are compared to 46 significant digits.
fn beyond_long_double(text: &str) -> bool {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(at) => (&text[..at], &text[at + 1..]),
        None => (text, ""),
    };
    let exponent: i64 = {
        let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        // Past a billion the exponent is beyond any range anyway.
        let value = digits
            .bytes()
            .try_fold(0i64, |n, d| {
                Some((n * 10 + i64::from(d - b'0')).min(1_000_000_000))
            })
            .unwrap_or(0);
        if exponent.starts_with('-') {
            -value
        } else {
            value
        }
    };
    let whole = mantissa.find('.').unwrap_or(mantissa.len()) as i64;
    let digits: Vec<u8> = mantissa.bytes().filter(|b| *b != b'.').collect();
    let Some(first) = digits.iter().position(|d| *d != b'0') else {
        return false; // zero
    };
    let significant = {
        let rest = &digits[first..];
        let end = rest.iter().rposition(|d| *d != b'0').map_or(0, |at| at + 1);
        &rest[..end]
    };
    // The power of ten of the first significant digit.
    let power = exponent + whole - 1 - first as i64;
    match power {
        p if p > 4932 => true,
        4932 => significant >= LONG_DOUBLE_OVERFLOW,
        p if p < -4951 => true,
        -4951 => significant <= LONG_DOUBLE_UNDERFLOW,
        _ => false,
    }
}

/// The digits after `0x` of a hexadecimal float: hex digits with an optional `.`, at least one
/// digit, then an optional binary exponent `p[+-]digits`. `None` too for a number a C `long
/// double` cannot hold (see [`parse_float`]).
fn parse_hex_float(text: &str) -> Option<f64> {
    let (digits, exponent) = match text.find(['p', 'P']) {
        Some(at) => (&text[..at], Some(&text[at + 1..])),
        None => (text, None),
    };
    let mut mantissa = 0u64;
    // Powers of two to apply: four per digit after the point, or per digit dropped once the
    // mantissa is full.
    let mut shift: i64 = 0;
    let (mut seen_point, mut any, mut dropped) = (false, false, false);
    for c in digits.chars() {
        if c == '.' {
            if seen_point {
                return None;
            }
            seen_point = true;
            continue;
        }
        let d = u64::from(c.to_digit(16)?);
        any = true;
        if mantissa >> 60 == 0 {
            mantissa = mantissa * 16 + d;
            if seen_point {
                shift -= 4;
            }
        } else {
            dropped |= d != 0;
            if !seen_point {
                shift += 4;
            }
        }
    }
    if !any {
        return None;
    }
    if let Some(exponent) = exponent {
        let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value: i64 = digits.parse().unwrap_or(i64::MAX / 4).min(1_000_000);
        shift += if exponent.starts_with('-') {
            -value
        } else {
            value
        };
    }
    if mantissa == 0 {
        return Some(0.0);
    }
    // A dropped non-zero digit is a "sticky" bit: it makes the mantissa round the right way.
    if dropped {
        mantissa |= 1;
    }
    // The power of two of the leading bit; the long double range, as in `beyond_long_double`.
    let top = i64::from(63 - mantissa.leading_zeros()) + shift;
    if !(-16446..16384).contains(&top) || (top == -16446 && mantissa.is_power_of_two()) {
        return None;
    }
    // Past these the result is infinite or zero in f64 anyway (the mantissa is below 2^64),
    // and each half-power stays a normal f64, so the two steps neither over- nor underflow
    // before the end.
    let shift = i32::try_from(shift.clamp(-1200, 1100)).unwrap_or(0);
    let half = shift / 2;
    Some(mantissa as f64 * 2f64.powi(half) * 2f64.powi(shift - half))
}

/// A float as `hash_increment_float` stores and returns it: the shortest decimal text, without an
/// exponent, that reads back as the same number, and `0` for either zero (owner decision,
/// `docs/DECISIONS.md`; Redis prints a C `long double` with `%.17Lf`, trimmed).
pub fn float_text(value: f64) -> String {
    if value == 0.0 {
        return "0".to_owned();
    }
    // Rust's `Display` for floats is the shortest round-trip text and never uses an exponent.
    format!("{value}")
}

/// Redis's glob matching (`stringmatchlen`): `*`, `?`, `[…]` with `^` for not and ranges in
/// either order, `\` to escape; an unclosed `[` runs to the end of the pattern.
pub fn glob(pattern: &[u8], string: &[u8]) -> bool {
    // `KEYS` and `SCAN` take a lone `*` as every key, the empty key included.
    if pattern == b"*" {
        return true;
    }
    // Only the lone `*` above matches an empty string: `**` does not.
    if string.is_empty() {
        return pattern.is_empty();
    }
    let (mut p, mut s) = (0usize, 0usize);
    // What follows the last `*`, and where in the string it was last tried. Going back to an
    // earlier `*` cannot help: the last one already takes any number of bytes.
    let mut star: Option<(usize, usize)> = None;
    while s < string.len() {
        if pattern.get(p) == Some(&b'*') {
            while pattern.get(p) == Some(&b'*') {
                p += 1;
            }
            if p == pattern.len() {
                return true;
            }
            star = Some((p, s));
        } else if let Some(next) = match_one(pattern, p, string[s]) {
            p = next;
            s += 1;
        } else if let Some((after, tried)) = star {
            p = after;
            s = tried + 1;
            star = Some((after, s));
        } else {
            return false;
        }
    }
    // The string is used up. Trying the last `*` further on would leave even fewer bytes.
    pattern[p..].iter().all(|b| *b == b'*')
}

/// Matches the byte `c` with the part of `pattern` at `p` that stands for one byte (not a `*`):
/// where the next part starts, or `None` without a match or at the end of the pattern.
fn match_one(pattern: &[u8], mut p: usize, c: u8) -> Option<usize> {
    // C compares `char`s, signed on Redis's machine.
    let signed = |b: u8| i32::from(b as i8);
    match *pattern.get(p)? {
        b'?' => Some(p + 1),
        b'[' => {
            p += 1;
            let not = pattern.get(p) == Some(&b'^');
            if not {
                p += 1;
            }
            let mut matched = false;
            // An unclosed class ends with the pattern.
            while let Some(&first) = pattern.get(p) {
                let left = pattern.len() - p;
                if first == b'\\' && left >= 2 {
                    matched |= pattern[p + 1] == c;
                    p += 2;
                } else if first == b']' {
                    p += 1;
                    break;
                } else if left >= 3 && pattern[p + 1] == b'-' {
                    let (start, end) = (signed(first), signed(pattern[p + 2]));
                    matched |= (start.min(end)..=start.max(end)).contains(&signed(c));
                    p += 3;
                } else {
                    matched |= first == c;
                    p += 1;
                }
            }
            (matched != not).then_some(p)
        }
        b'\\' if pattern.len() - p >= 2 => (pattern[p + 1] == c).then_some(p + 2),
        literal => (literal == c).then_some(p + 1),
    }
}

/// A small random number generator (SplitMix64) seeded from the process's random state, for
/// `hash_random_fields`'s draws; not for anything secret.
#[derive(Debug)]
pub struct Rng(u64);

impl Rng {
    /// A generator with a fresh seed.
    pub fn new() -> Rng {
        use std::hash::{BuildHasher, Hasher};
        Rng(std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish()
            | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A uniform number below `n` (`n > 0`), by Lemire's multiply-and-shift; its bias is below
    /// 2^-40 for any hash size Rations holds.
    pub fn below(&mut self, n: usize) -> usize {
        ((u128::from(self.next()) * n as u128) >> 64) as usize
    }
}

impl Default for Rng {
    fn default() -> Rng {
        Rng::new()
    }
}

/// The positions `hash_random_fields` returns from `len` fields (`len > 0`, `count != 0`): for a
/// positive count, `min(count, len)` distinct positions, each subset equally likely (a partial
/// Fisher-Yates shuffle); for a negative count, exactly `-count` positions, each drawn
/// uniformly and independently, so they may repeat.
pub fn random_picks(rng: &mut Rng, len: usize, count: i64) -> Vec<usize> {
    if count < 0 {
        let n = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
        return (0..n).map(|_| rng.below(len)).collect();
    }
    let n = usize::try_from(count).map_or(len, |c| c.min(len));
    if n.saturating_mul(4) < len {
        // A few from many: the same shuffle, keeping only the positions it moved, so a small
        // sample of a large hash costs its own size, not the hash's.
        let mut moved: std::collections::HashMap<usize, usize> = std::collections::HashMap::new();
        return (0..n)
            .map(|i| {
                let j = i + rng.below(len - i);
                let at_j = moved.get(&j).copied().unwrap_or(j);
                let at_i = moved.get(&i).copied().unwrap_or(i);
                moved.insert(j, at_i);
                at_j
            })
            .collect();
    }
    let mut positions: Vec<usize> = (0..len).collect();
    for i in 0..n {
        let j = i + rng.below(len - i);
        positions.swap(i, j);
    }
    positions.truncate(n);
    positions
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::Rng;
    use super::*;

    #[test]
    fn integers_and_floats_read_as_specified() {
        assert_eq!(parse_int(b"-12"), Some(-12));
        assert_eq!(parse_int(b"012"), None);
        assert_eq!(parse_int(b"1.5"), None);
        assert_eq!(parse_float(b"1.5e2"), Some(150.0));
        assert_eq!(parse_float(b"0x10"), Some(16.0));
        assert_eq!(parse_float(b"abc"), None);
        assert_eq!(float_text(2.5), "2.5");
        assert_eq!(float_text(3.0), "3");
    }

    #[test]
    fn globs_follow_the_spec() {
        assert!(glob(b"*", b""));
        assert!(glob(b"h?llo", b"hello"));
        assert!(glob(b"h[ae]llo", b"hallo"));
        assert!(!glob(b"h[^e]llo", b"hello"));
        assert!(glob(b"user:*", b"user:42"));
        assert!(!glob(b"user:*", b"order:42"));
        assert!(glob(b"a\\*b", b"a*b"));
        for (pattern, string, want) in [
            ("k?", "k1", true),
            ("k?", "k10", false),
            ("k[0-9]*", "k10", true),
            ("k[^0-9]", "k1", false),
            ("k[^0-9]", "kx", true),
            ("k[!0-9]", "k1", true),
            ("k[!0-9]", "k!", true),
            ("[k-a]?", "h1", true),
            ("k[1-1]0", "k10", true),
            ("k\\*x", "k*x", true),
            ("k\\*x", "kyx", false),
            ("k\\\\x", "k\\x", true),
            ("k[z", "kz", true),
            ("k[z", "k[z", false),
            ("k[", "k", false),
            ("***1", "k1", true),
            ("*", "", true),
            ("", "", true),
            ("", "a", false),
            ("a*", "a", true),
            ("a**b*", "axxbyy", true),
            ("k[\\]]", "k]", true),
            // Measured on Redis: `a-]` is a range that takes the `]`, so the class runs on.
            ("k[a-]*", "k-", false),
            ("k[a-]*", "k^", true),
            ("k[]]", "k]", false),
            ("k[^", "k1", true),
            ("k[x-", "k-", true),
            ("k[\\-]", "k-", true),
            ("\\k1", "k1", true),
            ("[", "", false),
            ("k\\", "k\\", true),
            ("a?b", "a b", true),
            ("**", "", false),
            ("*a", "", false),
        ] {
            assert_eq!(
                glob(pattern.as_bytes(), string.as_bytes()),
                want,
                "{pattern} {string}"
            );
        }
        // Ranges compare signed bytes: 0xff is -1, so it lies between 0x80 and `a`.
        assert!(glob(b"[\x80-a]", b"\xff"));
        assert!(!glob(b"[a-\xff]", b"\x80"));
    }

    #[test]
    fn many_stars_need_no_stack() {
        let run = || {
            let pattern = b"*a".repeat(50_000);
            assert!(glob(&pattern, &b"a".repeat(50_001)));
            assert!(!glob(&pattern, &b"a".repeat(49_999)));
        };
        std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn(run)
            .unwrap()
            .join()
            .unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(20_000))]

        #[test]
        fn globs_match_as_the_recursive_matcher_did(
            pattern in prop::collection::vec(prop::sample::select(&b"ab*?[]^-\\\xe9"[..]), 0..10),
            string in prop::collection::vec(prop::sample::select(&b"ab*?[]^-\\\xe9"[..]), 0..7),
        ) {
            let before = pattern == b"*" || recursive_matches(&pattern, &string, &mut false);
            prop_assert_eq!(glob(&pattern, &string), before);
        }
    }

    /// The matcher as it was with one call per `*`, to compare with.
    fn recursive_matches(pattern: &[u8], string: &[u8], skip_longer: &mut bool) -> bool {
        // C compares `char`s, signed on Redis's machine.
        let signed = |b: u8| i32::from(b as i8);
        let (mut p, mut s) = (0usize, 0usize);
        while p < pattern.len() && s < string.len() {
            match pattern[p] {
                b'*' => {
                    while pattern.get(p + 1) == Some(&b'*') {
                        p += 1;
                    }
                    if p + 1 == pattern.len() {
                        return true;
                    }
                    while s < string.len() {
                        if recursive_matches(&pattern[p + 1..], &string[s..], skip_longer) {
                            return true;
                        }
                        if *skip_longer {
                            return false;
                        }
                        s += 1;
                    }
                    *skip_longer = true;
                    return false;
                }
                b'?' => s += 1,
                b'[' => {
                    p += 1;
                    let not = pattern.get(p) == Some(&b'^');
                    if not {
                        p += 1;
                    }
                    let c = string[s];
                    let mut matched = false;
                    loop {
                        let left = pattern.len().saturating_sub(p);
                        if pattern.get(p) == Some(&b'\\') && left >= 2 {
                            p += 1;
                            matched |= pattern[p] == c;
                        } else if pattern.get(p) == Some(&b']') {
                            break;
                        } else if left == 0 {
                            // Unclosed: the end of the pattern closes it.
                            p -= 1;
                            break;
                        } else if left >= 3 && pattern[p + 1] == b'-' {
                            let (mut start, mut end) = (signed(pattern[p]), signed(pattern[p + 2]));
                            if start > end {
                                std::mem::swap(&mut start, &mut end);
                            }
                            p += 2;
                            matched |= (start..=end).contains(&signed(c));
                        } else {
                            matched |= pattern[p] == c;
                        }
                        p += 1;
                    }
                    if not {
                        matched = !matched;
                    }
                    if !matched {
                        return false;
                    }
                    s += 1;
                }
                first => {
                    let literal = if first == b'\\' && pattern.len() - p >= 2 {
                        p += 1;
                        pattern[p]
                    } else {
                        first
                    };
                    if literal != string[s] {
                        return false;
                    }
                    s += 1;
                }
            }
            p += 1;
            if s == string.len() {
                while pattern.get(p) == Some(&b'*') {
                    p += 1;
                }
                break;
            }
        }
        p >= pattern.len() && s == string.len()
    }

    #[test]
    fn random_picks_are_distinct_for_a_positive_count_and_free_for_a_negative_one() {
        let mut rng = Rng::new();
        let mut picks = random_picks(&mut rng, 10, 4);
        picks.sort_unstable();
        picks.dedup();
        assert_eq!(picks.len(), 4);
        assert_eq!(random_picks(&mut rng, 3, 100).len(), 3);
        assert_eq!(random_picks(&mut rng, 3, -9).len(), 9);
        assert!(random_picks(&mut rng, 3, -9).iter().all(|i| *i < 3));
    }
}
