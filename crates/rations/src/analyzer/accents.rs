use unicode_normalization::char::{decompose_canonical, is_combining_mark};

/// Fold Latin letters without changing other scripts or invalid UTF-8.
pub(crate) fn fold_accents(bytes: &mut Vec<u8>) {
    if bytes.is_ascii() {
        return;
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return;
    };
    let mut folded = String::with_capacity(text.len());
    let mut latin = false;
    for ch in text.chars() {
        if ch.is_ascii() {
            folded.push(ch);
            latin = ch.is_ascii_alphabetic();
        } else if let Some(letters) = expansion(ch) {
            folded.push_str(letters);
            latin = true;
        } else if !is_combining_mark(ch) {
            let mut first = None;
            let mut only_marks = true;
            decompose_canonical(ch, |part| {
                if first.is_none() {
                    first = Some(part);
                } else {
                    only_marks &= is_combining_mark(part);
                }
            });
            // The letter under the marks may be one that is written with others, as in `ǿ`.
            let base = first.filter(|_| only_marks);
            if let Some(letters) = base.and_then(expansion) {
                folded.push_str(letters);
                latin = true;
            } else {
                let base = base.filter(char::is_ascii_alphabetic);
                folded.push(base.unwrap_or(ch));
                latin = base.is_some();
            }
        } else if !latin {
            folded.push(ch);
        }
    }
    *bytes = folded.into_bytes();
}

/// The letters of `text`, each with the marks that follow it: folding each alone gives what folding
/// `text` gives.
pub(super) fn letters(text: &str) -> impl Iterator<Item = &str> {
    let mut rest = text;
    std::iter::from_fn(move || {
        let mut chars = rest.char_indices();
        chars.next()?;
        let end = chars
            .find(|(_, ch)| !is_combining_mark(*ch))
            .map_or(rest.len(), |(at, _)| at);
        let (letter, after) = rest.split_at(end);
        rest = after;
        Some(letter)
    })
}

fn expansion(ch: char) -> Option<&'static str> {
    Some(match ch {
        'ß' => "ss",
        'ẞ' => "SS",
        'æ' => "ae",
        'Æ' => "AE",
        'œ' => "oe",
        'Œ' => "OE",
        'ø' => "o",
        'Ø' => "O",
        'ł' => "l",
        'Ł' => "L",
        'đ' | 'ð' => "d",
        'Đ' | 'Ð' => "D",
        'þ' => "th",
        'Þ' => "TH",
        _ => return None,
    })
}

pub(super) fn may_contain_expansion(text: &[u8]) -> bool {
    text.windows(2).any(|pair| {
        matches!(
            pair,
            b"ss" | b"SS" | b"ae" | b"AE" | b"oe" | b"OE" | b"th" | b"TH"
        )
    })
}
