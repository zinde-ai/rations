//! The languages whose words are stemmed: the one place where a language is added.
//!
//! A language is a variant of [`Language`], its row in [`Language::rules`] (name, stemmer, shortest
//! word that is stemmed, stopwords), its list in `stopwords/`, and its name in
//! [`BUILTIN_NAMES`](super::BUILTIN_NAMES). [`Language::lower`] is its lower case, and
//! [`Language::spelled`] unites a letter it writes in two ways, for the stopwords and the stems.

use std::borrow::Cow;

use rust_stemmers::{Algorithm, Stemmer};

use crate::schema::{self, raw_word_spans, WordSpan};

#[path = "stopwords/arabic.rs"]
mod arabic;
#[path = "stopwords/danish.rs"]
mod danish;
#[path = "stopwords/dutch.rs"]
mod dutch;
#[path = "stopwords/finnish.rs"]
mod finnish;
#[path = "stopwords/french.rs"]
mod french;
#[path = "stopwords/german.rs"]
mod german;
#[path = "stopwords/hungarian.rs"]
mod hungarian;
#[path = "stopwords/italian.rs"]
mod italian;
#[path = "stopwords/norwegian.rs"]
mod norwegian;
#[path = "stopwords/portuguese.rs"]
mod portuguese;
#[path = "stopwords/romanian.rs"]
mod romanian;
#[path = "stopwords/russian.rs"]
mod russian;
#[path = "stopwords/spanish.rs"]
mod spanish;
#[path = "stopwords/swedish.rs"]
mod swedish;
#[path = "stopwords/tamil.rs"]
mod tamil;
#[path = "stopwords/turkish.rs"]
mod turkish;

/// A language with a stemmer and a list of stopwords. Its [name](Language::name) is the name of the
/// built-in [`Analyzer`](super::Analyzer) for texts in it.
///
/// ```
/// use rations::analyzer::{Analyzer, Language};
///
/// assert_eq!(Analyzer::from_name("spanish")?, Analyzer::Stemmed(Language::Spanish));
/// let terms = Analyzer::Stemmed(Language::Spanish).analyze("los zapatos".as_bytes());
/// let texts: Vec<_> = terms.into_iter().map(|term| term.text).collect();
/// assert_eq!(texts, [&b"zapatos"[..], b"+zapat"]);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Language {
    /// English, with the [stopwords](crate::schema::STOPWORDS) of Redis.
    English,
    /// Spanish.
    Spanish,
    /// German.
    German,
    /// French: an article joined with an apostrophe (`l'homme`) is cut off, as it is a stopword.
    French,
    /// Italian, with the articles cut off as in French (`dell'acqua`).
    Italian,
    /// Portuguese.
    Portuguese,
    /// Russian.
    Russian,
    /// Turkish: `I` is the capital of `ı` and `İ` the one of `i`, and an apostrophe ends a word
    /// with all that follows it (`Ankara'da` is `ankara`).
    Turkish,
    /// Arabic.
    Arabic,
    /// Danish.
    Danish,
    /// Dutch.
    Dutch,
    /// Finnish.
    Finnish,
    /// Hungarian.
    Hungarian,
    /// Norwegian.
    Norwegian,
    /// Romanian: `ș` and `ț` count as `ş` and `ţ` in the stopwords and the stems.
    Romanian,
    /// Swedish.
    Swedish,
    /// Tamil.
    Tamil,
}

/// What sets a language apart.
struct Rules {
    name: &'static str,
    stemmer: Algorithm,
    /// Whether a word is long enough to have a stem.
    stems: fn(&str) -> bool,
    /// In lower case and sorted by their bytes, but for English, whose list is older.
    stopwords: &'static [&'static str],
    /// Whether an apostrophe after a word cuts off the ending behind it. The plain one then ends a
    /// word also where it is escaped.
    cuts_endings: bool,
}

/// The rules of a language that needs no more than its stemmer and its list.
fn stemmed(name: &'static str, stemmer: Algorithm, stopwords: &'static [&'static str]) -> Rules {
    Rules {
        name,
        stemmer,
        // Short nouns are found by their longer forms: Turkish `ev` by `evler`, French `an` by `ans`.
        stems: |word| word.chars().nth(1).is_some(),
        stopwords,
        cuts_endings: false,
    }
}

/// What ends a word in every language, besides the separators of [`schema::separates_words`]: the one
/// table of them.
const MARKS: &[&str] = &[
    "?", "¿", "¡", "«", "»", "„", "“", "”", "‘", "‚", "’", "…", "–",
    "—", // Quotes and dashes.
    "\u{a0}", "\u{202f}", // The spaces at which no line breaks.
    "،", "؛", "؟", // Arabic.
];

/// Whether one of the [`MARKS`] starts with a byte: most bytes of a text are told apart by this alone.
const STARTS_MARK: [bool; 256] = {
    let mut starts = [false; 256];
    let mut i = 0;
    while i < MARKS.len() {
        starts[MARKS[i].as_bytes()[0] as usize] = true;
        i += 1;
    }
    starts
};

/// The bytes of the mark that `text` starts with, if it does. The first byte of a mark is no byte
/// inside another character, so a text can be read byte by byte.
#[inline]
pub(crate) fn mark_len(text: &[u8]) -> Option<usize> {
    if !STARTS_MARK[usize::from(*text.first()?)] {
        return None;
    }
    MARKS
        .iter()
        .find(|mark| text.starts_with(mark.as_bytes()))
        .map(|mark| mark.len())
}

impl Language {
    /// Every language, in the order they were added.
    pub const ALL: &'static [Language] = &[
        Language::English,
        Language::Spanish,
        Language::German,
        Language::French,
        Language::Italian,
        Language::Portuguese,
        Language::Russian,
        Language::Turkish,
        Language::Arabic,
        Language::Danish,
        Language::Dutch,
        Language::Finnish,
        Language::Hungarian,
        Language::Norwegian,
        Language::Romanian,
        Language::Swedish,
        Language::Tamil,
    ];

    fn rules(self) -> Rules {
        use Algorithm as A;
        match self {
            Language::English => Rules {
                name: "english",
                stemmer: A::English,
                // Bytes, as Redis counts them (`MIN_STEM_CANDIDATE_LENGTH`).
                stems: |word| word.len() >= 4,
                stopwords: &schema::STOPWORDS,
                cuts_endings: false,
            },
            Language::Spanish => Rules {
                stems: |word| word.chars().nth(2).is_some(),
                ..stemmed("spanish", A::Spanish, spanish::WORDS)
            },
            Language::German => stemmed("german", A::German, german::WORDS),
            Language::French => stemmed("french", A::French, french::WORDS),
            Language::Italian => stemmed("italian", A::Italian, italian::WORDS),
            Language::Portuguese => stemmed("portuguese", A::Portuguese, portuguese::WORDS),
            Language::Russian => stemmed("russian", A::Russian, russian::WORDS),
            Language::Turkish => Rules {
                cuts_endings: true,
                ..stemmed("turkish", A::Turkish, turkish::WORDS)
            },
            Language::Arabic => stemmed("arabic", A::Arabic, arabic::WORDS),
            Language::Danish => stemmed("danish", A::Danish, danish::WORDS),
            Language::Dutch => stemmed("dutch", A::Dutch, dutch::WORDS),
            Language::Finnish => stemmed("finnish", A::Finnish, finnish::WORDS),
            Language::Hungarian => stemmed("hungarian", A::Hungarian, hungarian::WORDS),
            Language::Norwegian => stemmed("norwegian", A::Norwegian, norwegian::WORDS),
            Language::Romanian => stemmed("romanian", A::Romanian, romanian::WORDS),
            Language::Swedish => stemmed("swedish", A::Swedish, swedish::WORDS),
            Language::Tamil => stemmed("tamil", A::Tamil, tamil::WORDS),
        }
    }

    /// The name of the language, which its built-in analyzer has too.
    pub fn name(self) -> &'static str {
        self.rules().name
    }

    /// The language called `name`, as [`name`](Language::name) gives it.
    pub fn from_name(name: &str) -> Option<Language> {
        Language::ALL
            .iter()
            .copied()
            .find(|language| language.name() == name)
    }

    /// Whether `word` is a stopword of the language, in any case (valid UTF-8 only).
    pub(crate) fn is_stopword(self, word: &[u8]) -> bool {
        if self == Language::English {
            return schema::is_stopword(word);
        }
        std::str::from_utf8(word).is_ok_and(|word| {
            let word = self.lower_text(word);
            (self.rules().stopwords)
                .binary_search(&&*self.spelled(&word))
                .is_ok()
        })
    }

    /// `word` as the stopwords and the stemmer of the language write its letters.
    fn spelled(self, word: &str) -> Cow<'_, str> {
        if self == Language::Romanian && word.contains(['ș', 'ț']) {
            return word.replace('ș', "ş").replace('ț', "ţ").into();
        }
        word.into()
    }

    fn lower_text(self, text: &str) -> String {
        if self == Language::Turkish && text.contains(['I', 'İ']) {
            return text.replace('I', "ı").replace('İ', "i").to_lowercase();
        }
        text.to_lowercase()
    }

    /// Lower case as the language has it: Unicode for valid UTF-8, ASCII otherwise.
    pub(crate) fn lower(self, text: &[u8]) -> Vec<u8> {
        match std::str::from_utf8(text) {
            Ok(text) => self.lower_text(text).into_bytes(),
            Err(_) => text.to_ascii_lowercase(),
        }
    }

    /// `+` and the stem of a lower-cased `word`; `None` for one that is too short for the language,
    /// not valid UTF-8, or nothing but endings (Turkish `leri`), which has no stem.
    pub(crate) fn stem_token(self, word: &[u8]) -> Option<Vec<u8>> {
        let rules = self.rules();
        let text = std::str::from_utf8(word)
            .ok()
            .filter(|text| (rules.stems)(text))?;
        let text = self.spelled(text);
        let stem = Stemmer::create(rules.stemmer).stem(&text);
        // English keeps the stems that indexes were made with, an empty one too.
        (self == Language::English || !stem.is_empty()).then(|| [b"+", stem.as_bytes()].concat())
    }

    /// The words of a value as they are written, stopwords too, each with its bytes.
    pub(super) fn cut(self, text: &[u8]) -> Vec<WordSpan> {
        if !self.rules().cuts_endings {
            return raw_word_spans(text);
        }
        self.cut_with(text, raw_word_spans, ending_len)
    }

    /// The parts of one word of a query, whose escapes are undone: only the marks of the language
    /// cut it.
    pub(super) fn cut_word(self, word: &[u8]) -> Vec<WordSpan> {
        let whole = |part: &[u8]| {
            vec![WordSpan {
                position: 0,
                word: part.to_vec(),
                start: 0,
                end: part.len(),
            }]
        };
        self.cut_with(word, whole, <[u8]>::len)
    }

    /// Whether the word at byte `at` of `text` is an ending that the language cuts off: the `da` of
    /// `Ankara'da`.
    pub(crate) fn is_ending(self, text: &[u8], at: usize) -> bool {
        let rules = self.rules();
        let follows_a_word = |apostrophe: &str| {
            text[..at]
                .strip_suffix(apostrophe.as_bytes())
                .map(|before| before.strip_suffix(b"\\").unwrap_or(before))
                .is_some_and(|before| {
                    before.last().is_some_and(|&b| !schema::separates_words(b))
                        && !MARKS.iter().any(|m| before.ends_with(m.as_bytes()))
                })
        };
        rules.cuts_endings && ["'", "’"].into_iter().any(follows_a_word)
    }

    /// What is left of `word`, which starts with an [ending](Language::is_ending), without it: the
    /// `ev` of `da—ev`. `None` when no word is left.
    pub(crate) fn after_ending(self, word: &[u8]) -> Option<&[u8]> {
        self.pieces(word)
            .into_iter()
            .find(|&(from, _)| from > 0 && !self.is_ending(word, from))
            .map(|(from, _)| &word[from..])
    }

    /// Whether `text` holds a mark that ends a word in this language.
    pub(crate) fn has_mark(self, text: &[u8]) -> bool {
        self.pieces(text) != [(0, text.len())]
    }

    /// `text` without the marks at its ends; `None` when nothing is left, or a mark is left inside,
    /// which no word has.
    pub(super) fn within_marks(self, text: &[u8]) -> Option<&[u8]> {
        match self.pieces(text)[..] {
            [(from, to)] => Some(&text[from..to]),
            _ => None,
        }
    }

    /// The words that `split` makes of each piece of `text`, numbered over all of them. An
    /// [ending](Language::is_ending) at the start of a piece is left out, as long as `ending` says.
    fn cut_with(
        self,
        text: &[u8],
        split: impl Fn(&[u8]) -> Vec<WordSpan>,
        ending: impl Fn(&[u8]) -> usize,
    ) -> Vec<WordSpan> {
        let words = self.pieces(text).into_iter().flat_map(|(mut from, to)| {
            if self.is_ending(text, from) {
                from += ending(&text[from..to]);
            }
            let part = Some(&text[from..to]).filter(|part| !part.is_empty());
            let words = part.map(&split).unwrap_or_default();
            words.into_iter().map(move |mut word| {
                word.start += from;
                word.end += from;
                word
            })
        });
        (0u32..)
            .zip(words)
            .map(|(position, word)| WordSpan { position, ..word })
            .collect()
    }

    /// The bytes from and to between the marks of the language, the empty pieces left out.
    fn pieces(self, text: &[u8]) -> Vec<(usize, usize)> {
        let cuts_endings = self.rules().cuts_endings;
        let mark_at = |at: usize| match text[at] {
            b'\'' if cuts_endings => Some(1),
            _ => mark_len(&text[at..]),
        };
        let mut pieces = Vec::new();
        let (mut from, mut at) = (0, 0);
        while at < text.len() {
            match mark_at(at) {
                Some(len) => {
                    pieces.push((from, at));
                    at += len;
                    from = at;
                }
                None => at += 1,
            }
        }
        pieces.push((from, text.len()));
        pieces.retain(|(from, to)| from < to);
        pieces
    }
}

/// The bytes of the word that a value starts with, as [`raw_word_spans`] ends it.
fn ending_len(value: &[u8]) -> usize {
    let mut at = 0;
    while let Some(&byte) = value.get(at) {
        at += match (byte, value.get(at + 1)) {
            (b'\\', Some(&next)) if next == b'\\' || schema::separates_words(next) => 2,
            (b'\\', _) => break,
            _ if schema::separates_words(byte) => break,
            _ => 1,
        };
    }
    at
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzer::dictionary::with_files;
    use crate::analyzer::{Analyzer, Dictionary, BUILTIN_NAMES};

    /// The search in a list needs it in order, and a built-in name is a language, a dictionary or one of
    /// two others.
    #[test]
    fn each_language_has_its_name_and_a_sorted_list() {
        for &language in Language::ALL {
            assert_eq!(Language::from_name(language.name()), Some(language));
            assert!(BUILTIN_NAMES.contains(&language.name()));
            let words = language.rules().stopwords;
            if language != Language::English {
                assert!(words.is_sorted_by(|a, b| a < b), "{language:?}");
            }
            for word in words {
                assert_eq!(**word, language.lower_text(word));
                assert_eq!(**word, language.spelled(word), "{language:?}");
                let capitals = match language {
                    Language::Turkish => word.replace('i', "İ").to_uppercase(),
                    _ => word.to_uppercase(),
                };
                assert!(language.is_stopword(capitals.as_bytes()), "{capitals}");
            }
        }
        let others = Dictionary::ALL.len() + 2;
        assert_eq!(BUILTIN_NAMES.len(), Language::ALL.len() + others);
        assert_eq!(Language::from_name("klingon"), None);
    }

    /// 2 characters, 3 for Spanish, whatever their bytes; 4 bytes for English.
    #[test]
    fn the_shortest_stemmed_word_is_counted_as_the_language_does() {
        let stem = |language: Language, word: &str| {
            language
                .stem_token(word.as_bytes())
                .map(|token| String::from_utf8(token).unwrap())
        };
        for (word, plural) in [("mes", "meses"), ("rey", "reyes"), ("red", "redes")] {
            assert!(stem(Language::Spanish, word).is_some());
            assert_eq!(
                stem(Language::Spanish, word),
                stem(Language::Spanish, plural)
            );
        }
        assert_eq!(stem(Language::Spanish, "té"), None, "3 bytes, 2 characters");
        assert_eq!(stem(Language::English, "red"), None);
        assert!(stem(Language::English, "tés").is_some(), "4 bytes");
        assert_eq!(Language::Spanish.stem_token(b"mes\xFF"), None);
        for (language, word, longer) in [
            (Language::Turkish, "ev", "evler"),
            (Language::Hungarian, "nő", "nők"),
            (Language::French, "an", "ans"),
            (Language::Russian, "ум", "ума"),
        ] {
            assert!(stem(language, word).is_some(), "{word}");
            assert_eq!(stem(language, word), stem(language, longer), "{word}");
        }
        // It has a stem also where the stemmer leaves its other forms apart (`byer`, `fák`).
        assert!(stem(Language::Danish, "by").is_some());
        assert!(stem(Language::Hungarian, "fa").is_some());
        assert_eq!(stem(Language::Russian, "я"), None, "2 bytes, 1 character");
    }

    /// The stemmers cut a word at byte positions, and a wrong one is a panic.
    #[test]
    fn no_stemmer_panics_on_an_odd_word() {
        let odd: Vec<char> =
            "aeiIİıñßçşșțœéø'’+-1\0 \u{301}\u{307}\u{200d}жёыьямиσςάالةوىَـ٣漢😀நம்கள்ு"
                .chars()
                .collect();
        for &language in Language::ALL {
            let words = language.rules().stopwords;
            let mut state = 0x9e37_79b9_7f4a_7c15_u64;
            let mut below = |n: usize| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 20) as usize % n
            };
            for _ in 0..20_000 {
                // Letters and parts of real words: many of these are endings, which the rules read.
                let mut word = String::new();
                for _ in 0..1 + below(6) {
                    if below(2) == 0 {
                        word.push(odd[below(odd.len())]);
                    } else {
                        let real = words[below(words.len())];
                        word.extend(real.chars().skip(below(4)));
                    }
                }
                let token = language.stem_token(&language.lower(word.as_bytes()));
                assert!(
                    language == Language::English || token.as_deref() != Some(b"+"),
                    "{language:?} {word:?}"
                );
            }
        }
    }

    /// An ending is left out up to the end of its word, wherever a value or a query has it.
    #[test]
    fn an_ending_goes_with_its_apostrophe() {
        let texts = |spans: Vec<WordSpan>| -> Vec<String> {
            let text = |span: WordSpan| String::from_utf8(span.word).unwrap();
            spans.into_iter().map(text).collect()
        };
        for (value, expected) in [
            ("Ankara'da ev", &["Ankara", "ev"][..]),
            ("Ankara’da-ev", &["Ankara", "ev"]),
            (r"Ankara\'da ev", &["Ankara", "ev"]),
            (r"Ankara'da\-ki ev", &["Ankara", "ev"]),
            ("a'b'c d'e", &["a", "d"]),
            // A quoted word has no ending.
            ("'Ankara' 'ev'", &["Ankara", "ev"]),
            ("’Ankara’", &["Ankara"]),
            ("«’Ankara»’da", &["Ankara", "da"]),
            ("'", &[]),
            // Another mark ends the ending as well.
            ("Ankara'da—ev", &["Ankara", "ev"]),
            ("“Ankara”’da… ‘ev’", &["Ankara", "da", "ev"]),
            ("Ankara’da\u{a0}ev", &["Ankara", "ev"]),
        ] {
            assert_eq!(
                texts(Language::Turkish.cut(value.as_bytes())),
                expected,
                "{value}"
            );
        }
        let word = |word: &str| texts(Language::Turkish.cut_word(word.as_bytes()));
        assert_eq!(word("Ankara'da"), ["Ankara"]);
        assert_eq!(word("Ankara’da"), ["Ankara"]);
        assert_eq!(texts(Language::German.cut(b"geht's")), ["geht", "s"]);
        for (word, rest) in [
            ("da", None),
            (r"da'ki", None),
            ("da—", None),
            ("da—ev’de", Some("ev’de")),
            ("—ev", Some("ev")),
        ] {
            let rest = rest.map(str::as_bytes);
            assert_eq!(Language::Turkish.after_ending(word.as_bytes()), rest);
        }
    }

    /// Every language cuts at every mark of the table, in a value and in a query word.
    #[test]
    fn every_mark_separates_words() {
        for &language in Language::ALL {
            for mark in MARKS {
                let text = format!("{mark}ab{mark}{mark}cd{mark}");
                let words = |spans: Vec<WordSpan>| -> Vec<Vec<u8>> {
                    spans.into_iter().map(|span| span.word).collect()
                };
                let expected = [b"ab".to_vec(), b"cd".to_vec()];
                assert_eq!(words(language.cut(text.as_bytes())), expected, "{text}");
                assert_eq!(words(language.cut_word(text.as_bytes())), expected);
            }
        }
        // A field without a named analyzer is cut by the schema.
        for mark in MARKS {
            let text = format!("{mark}ab{mark}{mark}cd\\{mark}ef{mark}");
            let spans = schema::word_spans(text.as_bytes(), false);
            let covered: Vec<&str> = spans.iter().map(|s| &text[s.start..s.end]).collect();
            assert_eq!(covered, ["ab", "cd", "ef"], "{text}");
        }
    }

    /// The analyzers with a dictionary leave out the same marks, in a value and around a pattern.
    #[test]
    fn every_mark_separates_the_words_of_a_dictionary() {
        let features = with_files();
        for (dictionary, _) in features.dictionaries() {
            let definition = Analyzer::Dictionary(dictionary).definition();
            let files = features.files_of(&definition);
            for mark in MARKS {
                let text = format!("{mark}北京{mark}{mark}ab{mark}");
                let words: Vec<Vec<u8>> = (dictionary
                    .cut(files.as_deref(), text.as_bytes())
                    .into_iter())
                .map(|word| word.text)
                .collect();
                assert_eq!(words, ["北京".as_bytes(), b"ab"], "{text}");
                assert!(
                    dictionary.drops(files.as_deref(), mark.as_bytes()),
                    "{mark}"
                );
                let pattern = |text: String| {
                    let inner = dictionary.within_marks(text.as_bytes());
                    inner.map(<[u8]>::to_vec)
                };
                assert_eq!(pattern(format!("{mark}ab{mark}")), Some(b"ab".to_vec()));
                assert_eq!(pattern(format!("a{mark}b")), None, "{mark}");
            }
        }
    }

    #[test]
    fn a_word_covers_its_own_bytes_next_to_a_mark() {
        let text = "«Sí», \\¿a\\-b»c".as_bytes();
        let cut: Vec<(u32, String, &str)> = Language::Spanish
            .cut(text)
            .into_iter()
            .map(|span| {
                let covered = std::str::from_utf8(&text[span.start..span.end]).unwrap();
                (
                    span.position,
                    String::from_utf8(span.word).unwrap(),
                    covered,
                )
            })
            .collect();
        let expected = [(0, "Sí", "Sí"), (1, "a-b", "a\\-b"), (2, "c", "c")]
            .map(|(position, word, covered)| (position, word.to_owned(), covered));
        assert_eq!(cut, expected);
        assert!(Language::Spanish.cut_word("¿".as_bytes()).is_empty());
        assert!(Language::Spanish.cut(b"").is_empty());
    }
}
