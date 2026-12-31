//! The dictionaries that are read from files, with `lindera`: IPADIC for `japanese` and ko-dic for
//! `korean`. Their folders are in a directory that the app names
//! ([`Config::dictionary_dir`](crate::db::Config::dictionary_dir)).
//!
//! The big files are mapped, not read, so they must not change while a database is open.

use std::borrow::Cow;
use std::ops::Range;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use lindera::dictionary::core::character_definition::CharacterDefinition;
use lindera::dictionary::core::unknown_dictionary::UnknownDictionary;
use lindera::dictionary::{load_fs_dictionary, Dictionary as Lexicon};
use lindera::mode::{Mode, Penalty};
use lindera::segmenter::Segmenter;
use lindera::token::Token;
use parking_lot::Mutex;

use super::dictionary::{Dictionary, Word};

/// The files of a dictionary, of which `lindera` names none that is missing.
const FILES: [&str; 9] = [
    "metadata.json",
    "char_def.bin",
    "unk.bin",
    "matrix.mtx",
    "dict.trie",
    "dict.valsidx",
    "dict.vals",
    "dict.wordsidx",
    "dict.words",
];

/// The bytes of an entry of `dict.vals`: the number of the word, its cost and its two context ids.
const ENTRY: usize = 10;

/// The dictionaries that are open in this process, so that each is mapped once however many databases
/// use it. One is closed with the last of them.
static OPEN: Mutex<Vec<(Dictionary, PathBuf, Weak<Files>)>> = Mutex::new(Vec::new());

/// A dictionary read from its files, ready to cut texts.
pub(super) struct Files {
    dictionary: Dictionary,
    segmenter: Segmenter,
    /// Cuts a Japanese noun, by itself, into the shorter words in it.
    nouns: Option<Segmenter>,
    /// What it is and where, for a log.
    pub(super) version: String,
    /// Where the details of a word say what it is, and what else is read of them: the base form of a
    /// Japanese word, the parts of a Korean one.
    class: usize,
    other: usize,
}

impl std::fmt::Debug for Files {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Files({})", self.version)
    }
}

impl Files {
    /// The dictionary `dictionary` in the folder `path`, or why there is none, as the end of a
    /// sentence about its analyzer.
    pub(super) fn open(dictionary: Dictionary, path: &Path) -> Result<Arc<Files>, String> {
        if !path.is_dir() {
            return Err(format!(
                "has no dictionary: the folder {} is missing",
                path.display()
            ));
        }
        let unusable = |why: String| {
            format!(
                "has no dictionary: the one in {} cannot be used: {why}",
                path.display()
            )
        };
        // Links and relative paths lead to one folder.
        let place = path.canonicalize().map_err(|e| unusable(e.to_string()))?;
        // Held while it loads, so that two databases that open at once share it too.
        let mut open = OPEN.lock();
        open.retain(|(_, _, files)| files.strong_count() > 0);
        let known = open
            .iter()
            .find(|(of, at, _)| *of == dictionary && *at == place)
            .and_then(|(_, _, files)| files.upgrade());
        if let Some(files) = known {
            return Ok(files);
        }
        // `lindera` indexes some tables of a damaged dictionary without a check.
        let files = catch_unwind(AssertUnwindSafe(|| Files::load(dictionary, path)))
            .unwrap_or_else(|_| Err("it is damaged".to_owned()))
            .map_err(unusable)?;
        let files = Arc::new(files);
        open.push((dictionary, place, Arc::downgrade(&files)));
        Ok(files)
    }

    fn load(dictionary: Dictionary, path: &Path) -> Result<Files, String> {
        if let Some(name) = FILES.iter().find(|name| !path.join(name).is_file()) {
            return Err(format!("its file {name} is missing"));
        }
        // Of these two, the error of `lindera` does not name the file.
        let read = |name: &str| std::fs::read(path.join(name)).map_err(|e| format!("{name}: {e}"));
        if CharacterDefinition::load(&read("char_def.bin")?).is_err() {
            return Err("its file char_def.bin is damaged".to_owned());
        }
        if UnknownDictionary::load(&read("unk.bin")?).is_err() {
            return Err("its file unk.bin is damaged".to_owned());
        }
        let lexicon = load_fs_dictionary(path).map_err(|error| {
            // The error itself names its kind only.
            std::error::Error::source(&error).map_or_else(|| error.to_string(), ToString::to_string)
        })?;
        let schema = &lexicon.metadata.dictionary_schema;
        // The columns after the surface, the two ids and the cost are the details of a word.
        let column = |name: &str| schema.get_field_index(name)?.checked_sub(4);
        let (class, other) = match dictionary {
            Dictionary::Korean => (column("part_of_speech_tag"), column("expression")),
            _ => (column("part_of_speech"), column("base_form")),
        };
        let (Some(class), Some(other)) = (class, other) else {
            return Err(format!(
                "it is {:?}, which is another dictionary",
                lexicon.metadata.name
            ));
        };
        check(&lexicon, path)?;
        let version = format!(
            "lindera {} in {}",
            lexicon.metadata.lindera_version.as_deref().unwrap_or("7"),
            path.display()
        );
        let has_rules = lexicon.metadata.space_penalty.is_some();
        let segmenter = Segmenter::new(Mode::Normal, lexicon, None);
        if has_rules && segmenter.space_penalty_config().is_none() {
            return Err("the rules for spaces in metadata.json are damaged".to_owned());
        }
        let nouns = (dictionary != Dictionary::Korean).then(|| {
            // The copy shares the dictionary.
            let mut nouns = segmenter.clone();
            nouns.mode = Mode::Decompose(Penalty::default());
            nouns
        });
        Ok(Files {
            dictionary,
            segmenter,
            nouns,
            version,
            class,
            other,
        })
    }

    /// The words of `text`, without those that its language has for grammar only.
    pub(super) fn cut(&self, text: &[u8]) -> Vec<Word> {
        let mut words = Vec::new();
        let mut base = 0;
        // Bytes that are no text separate words.
        for chunk in text.utf8_chunks() {
            let text = Part {
                text: chunk.valid(),
                written: &written(chunk.valid()),
                base,
            };
            match self.dictionary {
                Dictionary::Korean => self.cut_korean(&text, &mut words),
                _ => self.cut_japanese(&text, &mut words),
            }
            base += text.text.len() + chunk.invalid().len();
        }
        words
    }

    fn cut_japanese(&self, text: &Part<'_>, words: &mut Vec<Word>) {
        let mut add = |own: Range<usize>, token: &Range<usize>, details: &[&str]| {
            if !is_japanese_grammar(self.class_of(details)) {
                let form = self.other_of(details).trim();
                // A form that is none stands for the word as it is written.
                let form = if form == "*" {
                    text.within(&text.letters(own.clone()))
                } else {
                    form
                };
                push(words, text.word(form, own, token));
            }
        };
        for mut token in tokens(&self.segmenter, text.written) {
            let place = token.byte_start..token.byte_end;
            let details = token.details();
            // By itself, so that its parts are the same whatever stands beside it. In the text, its
            // neighbours would decide whether a name is cut.
            let nouns = self
                .nouns
                .as_ref()
                .filter(|_| self.class_of(&details) == "名詞");
            let written = text.written.get(place.clone()).unwrap_or_default();
            let mut parts = nouns.map_or_else(Vec::new, |nouns| tokens(nouns, written));
            if parts.len() < 2 {
                add(place.clone(), &place, &details);
            } else {
                for part in &mut parts {
                    let own = place.start + part.byte_start..place.start + part.byte_end;
                    add(own, &place, &part.details());
                }
            }
        }
    }

    fn cut_korean(&self, text: &Part<'_>, words: &mut Vec<Word>) {
        let mut tokens = tokens(&self.segmenter, text.written).into_iter().peekable();
        while let Some(mut token) = tokens.next() {
            let after = token.byte_end;
            // A few words of the dictionary end with a space, and one of an unknown script may start with one.
            let place = text.letters(token.byte_start..after);
            let surface = text.within(&place);
            let keeps_stem = tokens.peek_mut().is_some_and(|next| {
                next.byte_start == after
                    && keeps_stem(text.within(&(next.byte_start..next.byte_end)))
                    && self.class_of(&next.details()).starts_with('E')
            });
            let details = token.details();
            let class = self.class_of(&details);
            let mut parts = parts(surface, class, self.other_of(&details));
            let mut stem = None;
            if let [(form, tag)] = &mut parts[..] {
                if keeps_stem && is_verb(tag) && is_changed_stem(surface, form) {
                    *form = surface;
                } else {
                    stem = self.stem_of(text, &place, class);
                }
            }
            // With other letters than the text has, a part cannot be found in it.
            let as_written = parts
                .iter()
                .flat_map(|(form, _)| form.bytes())
                .eq(surface.bytes());
            let before = words.len();
            let mut at = place.start;
            for (form, tag) in parts {
                let own = at..at + form.len();
                at = own.end;
                if !is_korean_grammar(tag) {
                    let own = if as_written { own } else { place.clone() };
                    push(words, text.word(form, own, &place));
                }
            }
            if let Some(stem) = stem {
                let own = place.start..place.start + stem.len();
                let word = text.word(stem, own, &place);
                match words.get(before).map(|noun| noun.position) {
                    // Another reading of the same word, so at the same position.
                    Some(position) => words.extend(word.map(|word| Word { position, ..word })),
                    None => push(words, word),
                }
            }
        }
    }

    /// The stem of the verb whose dictionary form may be the word at `place`, which the dictionary took
    /// for a noun: `오다` is `오` and the ending `다`. Such a form stands alone, and its stem takes other
    /// endings. It may be a noun all the same: `기시다` is a name, and `기시` the stem of a verb.
    fn stem_of<'a>(&self, text: &Part<'a>, place: &Range<usize>, class: &str) -> Option<&'a str> {
        let beside = |c: Option<char>| c.is_some_and(char::is_alphanumeric);
        let stem = text.within(place).strip_suffix('다')?;
        if stem.is_empty()
            || is_verb(class)
            || beside(text.within(&(0..place.start)).chars().next_back())
            || beside(text.within(&(place.end..text.text.len())).chars().next())
        {
            return None;
        }
        let form = format!("{stem}고");
        match &mut tokens(&self.segmenter, &form)[..] {
            [verb, _] if verb.byte_end == stem.len() => {
                let class = self.class_of(&verb.details());
                // Not one with an ending in it, as in `섰다`.
                (is_verb(class) && !class.contains('+')).then_some(stem)
            }
            _ => None,
        }
    }

    /// What kind of word one with these `details` is.
    fn class_of<'a>(&self, details: &[&'a str]) -> &'a str {
        details.get(self.class).copied().unwrap_or_default()
    }

    fn other_of<'a>(&self, details: &[&'a str]) -> &'a str {
        details.get(self.other).copied().unwrap_or("*")
    }
}

/// What `segmenter` cuts `text` into. It fails for no dictionary that was checked and no text.
fn tokens<'a>(segmenter: &'a Segmenter, text: &'a str) -> Vec<Token<'a>> {
    segmenter.segment(Cow::Borrowed(text)).unwrap_or_default()
}

#[cfg(test)]
thread_local! {
    /// How many words of this thread had no range of their own. That is a mistake in this file, which
    /// the range of the whole token would hide from a test.
    static WRONG: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A part of a value that is text, also as it is [`written`] for the dictionary, and where it starts.
struct Part<'a> {
    text: &'a str,
    written: &'a str,
    base: usize,
}

impl<'a> Part<'a> {
    /// The text at `place`; nothing if that is no place in the text.
    fn within(&self, place: &Range<usize>) -> &'a str {
        self.text.get(place.clone()).unwrap_or_default()
    }

    /// `place` without what is no part of the word there: white space at its ends, and the marks that
    /// belong to such a space or to the letter before it. Empty if nothing is left.
    fn letters(&self, place: Range<usize>) -> Range<usize> {
        let covered = self.within(&place);
        let mut word = covered.trim_start_matches(|c: char| c.is_whitespace() || is_combining(c));
        let start = place.start + covered.len() - word.len();
        loop {
            let base = word.trim_end_matches(is_combining);
            if !base.ends_with(char::is_whitespace) {
                return start..start + word.len();
            }
            word = base.trim_end();
        }
    }

    /// The word `form`, if it has a letter or a digit, for the bytes `own` of the token at `token`. The
    /// ranges of all words are made here: if `own` is no place in the text or nothing that can be seen,
    /// the word has the range of the whole token, and without one of that too there is no word.
    fn word(&self, form: &str, own: Range<usize>, token: &Range<usize>) -> Option<Word> {
        let form = form.trim_start_matches(is_combining);
        if !form.contains(char::is_alphanumeric) {
            return None;
        }
        let inside = token.start <= own.start && own.end <= token.end;
        let own = inside.then_some(own).and_then(|own| self.seen(own));
        #[cfg(test)]
        WRONG.with(|wrong| wrong.set(wrong.get() + usize::from(own.is_none())));
        let place = own.or_else(|| self.seen(token.clone()))?;
        Some(Word {
            text: form.as_bytes().to_vec(),
            position: 0,
            start: self.base + place.start,
            end: self.base + place.end,
            whole: true,
        })
    }

    /// The [letters](Part::letters) at `place` with all the marks after them; `None` if there are none.
    fn seen(&self, place: Range<usize>) -> Option<Range<usize>> {
        let word = self.letters(place);
        let after = self.within(&(word.end..self.text.len()));
        let marks = after.len() - after.trim_start_matches(is_combining).len();
        (!word.is_empty()).then(|| word.start..word.end + marks)
    }
}

/// Adds `word` at the next position.
fn push(words: &mut Vec<Word>, word: Option<Word>) {
    let position = words
        .last()
        .map_or(0, |last| last.position.saturating_add(1));
    words.extend(word.map(|word| Word { position, ..word }));
}

/// Whether `c` is drawn on the letter before it: an accent, a Japanese voice mark or the choice of a
/// variant.
fn is_combining(c: char) -> bool {
    matches!(c, '\u{300}'..='\u{36f}' | '\u{3099}' | '\u{309a}' | '\u{fe00}'..='\u{fe0f}'
        | '\u{e0100}'..='\u{e01ef}')
}

/// `text` in the case that the dictionaries write most words with Latin letters in (`Ｔシャツ`), so that
/// the case makes no difference to the cut. Every byte stays where it is: a letter whose capital
/// has another length is left as it is, and so is a mark on a letter: the capital of U+0345 is a letter.
fn written(text: &str) -> String {
    text.chars()
        .map(|letter| {
            if is_combining(letter) {
                return letter;
            }
            let mut upper = letter.to_uppercase();
            match (upper.next(), upper.next()) {
                (Some(capital), None) if capital.len_utf8() == letter.len_utf8() => capital,
                _ => letter,
            }
        })
        .collect()
}

/// Whether IPADIC says that a word is grammar: a particle, an auxiliary verb, a conjunction or a filler. Its
/// symbols are not only marks: letters of a script that it does not know are too.
fn is_japanese_grammar(class: &str) -> bool {
    matches!(class, "助詞" | "助動詞" | "接続詞" | "フィラー")
}

/// Whether ko-dic says that a word is grammar: a particle (`J`), an ending (`E`), a suffix that makes a verb
/// or an adjective, or the copula. Its symbols (`S`) are not only marks: letters of a script that it does
/// not know are too.
fn is_korean_grammar(tag: &str) -> bool {
    matches!(tag, "XSV" | "XSA" | "VCP") || tag.starts_with(['J', 'E'])
}

/// Whether ko-dic says that a word is a verb or an adjective, or starts with one.
fn is_verb(tag: &str) -> bool {
    tag.starts_with("VV") || tag.starts_with("VA") || tag.starts_with("VX")
}

/// A Korean syllable without its last consonant, and the number of that (0: it has none).
fn syllable(letter: char) -> Option<(u32, u32)> {
    let number = u32::from(letter).checked_sub(0xac00)?;
    (number < 11172).then_some((number / 28, number % 28))
}

/// Whether a verb has the letters of its stem before `ending`. A stem changes only before a vowel, `ㄴ`,
/// `ㄹ`, `ㅂ` and `ㅅ`: `들` in `들어요` may be `듣`, but in `들다` and `들고` it is `들`.
fn keeps_stem(ending: &str) -> bool {
    let first = ending.chars().next().and_then(syllable);
    // The numbers of ㄱ, ㄷ, ㅁ and ㅈ.
    first.is_some_and(|(letters, _)| matches!(letters / 21, 0 | 3 | 6 | 12))
}

/// Whether `written` is what a vowel or a soft consonant makes of the verb stem `stem`: without its last
/// consonant (`가` of `갈`), or with `ㄹ` for `ㄷ`, or the other way round. The dictionary has misspelled
/// words too (`깍` for `깎`), which this is not.
fn is_changed_stem(written: &str, stem: &str) -> bool {
    let (mut written, mut stem) = (written.chars(), stem.chars());
    let last = (
        written.next_back().and_then(syllable),
        stem.next_back().and_then(syllable),
    );
    let (Some((letters, end)), Some((of_stem, end_of_stem))) = last else {
        return false;
    };
    let (d, l) = (7, 8);
    letters == of_stem
        && written.as_str() == stem.as_str()
        && (end == 0 || (end, end_of_stem) == (l, d) || (end, end_of_stem) == (d, l))
}

/// The parts of a Korean word and their tags, from an expression such as `도서/NNG/*+관/NNG/*`; the word
/// itself without one.
fn parts<'a>(surface: &'a str, tag: &'a str, expression: &'a str) -> Vec<(&'a str, &'a str)> {
    let parts = expression.split('+').map(|part| {
        let mut columns = part.split('/');
        let form = columns.next().filter(|form| !form.is_empty())?;
        Some((form, columns.next()?))
    });
    let own = || {
        // An `NNG+JKB` that names no parts is what its first part is.
        vec![(surface, tag.split('+').next().unwrap_or_default())]
    };
    parts.collect::<Option<Vec<_>>>().unwrap_or_else(own)
}

/// Refuses a dictionary whose files do not fit together, as one does that was cut short or partly
/// overwritten: `lindera` finds no words where a table leads nowhere, or panics. A value that is
/// replaced by another one that fits as well cannot be seen: a cost, an id, a letter in the trie or the
/// text about a word.
fn check(lexicon: &Lexicon, path: &Path) -> Result<(), String> {
    let damaged = |name: &str| Err(format!("its file {name} is damaged"));
    let read = |name: &str| std::fs::read(path.join(name)).map_err(|e| format!("{name}: {e}"));

    let matrix = &lexicon.connection_cost_matrix;
    // One of the two sides has the right ids, the other the left ids.
    let (rights, lefts) = (matrix.forward_size, matrix.backward_size);
    let costs = rights as usize * lefts as usize;
    let size = std::fs::metadata(path.join("matrix.mtx")).map_or(0, |file| file.len());
    if costs == 0 || matrix.costs().len() != costs || size != 6 + 2 * costs as u64 {
        return damaged("matrix.mtx");
    }
    let fits = |left: u32, right: u32| left < lefts && right < rights;

    let characters = &lexicon.character_definition;
    let categories = characters.category_definitions.len();
    let known = |c: char| {
        let found = characters.lookup_categories(c);
        !found.is_empty() && found.iter().all(|category| category.0 < categories)
    };
    if categories != characters.categories().len() || !('\0'..=char::MAX).all(known) {
        return damaged("char_def.bin");
    }

    let unknown = &lexicon.unknown_dictionary;
    let columns = lexicon.metadata.dictionary_schema.get_custom_fields().len();
    let of_category = |ids: &Vec<u32>| {
        !ids.is_empty() && ids.iter().all(|id| (*id as usize) < unknown.costs.len())
    };
    let word = |id: u32| {
        let details = unknown.word_details(id);
        // IPADIC leaves out the columns that it does not know.
        details.is_some_and(|details| (1..=columns).contains(&details.len()))
    };
    if unknown.category_references.len() != categories
        || !unknown.category_references.iter().all(of_category)
        || !unknown
            .costs
            .iter()
            .all(|entry| fits(entry.left_id(), entry.right_id()))
        || !(0..unknown.costs.len() as u32).all(word)
    {
        return damaged("unk.bin");
    }

    // The details stand one after the other, and there is one place for each word.
    let words = &lexicon.prefix_dictionary;
    let details = words.words_data();
    let mut at = 0usize;
    for place in words.words_idx_data().chunks(4) {
        if number(place) != Some(at) {
            return damaged("dict.wordsidx");
        }
        let end = (details.get(at..).and_then(number)).and_then(|len| (at + 4).checked_add(len));
        let text = end.and_then(|end| std::str::from_utf8(details.get(at + 4..end)?).ok());
        let (Some(end), Some(text)) = (end, text) else {
            return damaged("dict.words");
        };
        if text.split('\0').count() != columns {
            return damaged("dict.words");
        }
        at = end;
    }
    if at != details.len() {
        return damaged("dict.words");
    }

    // Each entry is a word of its own, and the entries of one spelling stand together.
    let entries: &[u8] = &words.vals_data;
    let (mut most_left, mut most_right) = (0, 0);
    let mut seen = vec![false; words.word_count()];
    for entry in entries.chunks(ENTRY) {
        let id = |from: usize| {
            let bytes = entry.get(from..from + 2)?.try_into().ok()?;
            Some(u32::from(u16::from_le_bytes(bytes)))
        };
        let ids = id(6).zip(id(8));
        let word = number(entry).and_then(|word| seen.get_mut(word));
        match (word, ids) {
            (Some(seen), Some((left, right))) if !*seen && fits(left, right) => {
                *seen = true;
                most_left = most_left.max(left as usize);
                most_right = most_right.max(right as usize);
            }
            _ => return damaged("dict.vals"),
        }
    }
    // The table of another dictionary has costs for many more ids. A few may be without a word.
    if costs > 2 * (most_left + 1) * (most_right + 1) {
        return Err("its file matrix.mtx is that of another dictionary".to_owned());
    }
    let runs = read("dict.valsidx")?;
    let runs: Vec<Option<usize>> = runs.chunks(4).map(number).collect();
    if runs.first() != Some(&Some(0))
        || runs.last() != Some(&Some(entries.len() / ENTRY))
        || !runs.is_sorted_by(|a, b| a < b)
    {
        return damaged("dict.valsidx");
    }
    if check_trie(&read("dict.trie")?, runs.len() - 1).is_none() {
        return damaged("dict.trie");
    }
    Ok(())
}

/// The first four bytes as a number.
fn number(bytes: &[u8]) -> Option<usize> {
    let bytes = bytes.get(..4)?.try_into().ok()?;
    usize::try_from(u32::from_le_bytes(bytes)).ok()
}

/// `None` unless every node of the trie hangs on another one and its leaves are the numbers of all
/// `spellings`, each once. The layout is that of `crawdad`: the codes of the characters, the number of
/// codes, and the nodes, each with a base (a leaf: its value) and its parent. A spelling that is the start of
/// longer ones ends in the leaf with the code 0 of its node, which has a flag for that.
fn check_trie(trie: &[u8], spellings: usize) -> Option<()> {
    /// Set in a base that is the value of a leaf.
    const LEAF: usize = 1 << 31;
    /// Set beside the parent of a node in which a spelling ends.
    const ENDS: usize = 1 << 31;
    /// The parent of a node that is not used.
    const UNUSED: usize = LEAF - 1;
    let codes = number(trie)?;
    let after = 4 + codes.checked_mul(4)?;
    let letters = number(trie.get(after..)?)?;
    for code in trie.get(4..after)?.chunks(4) {
        let code = number(code)?;
        if code > letters && code != u32::MAX as usize {
            return None;
        }
    }
    let nodes = trie.get(after + 8..)?;
    let node = |i: usize| {
        let node = nodes.get(i.checked_mul(8)?..)?;
        Some((number(node)?, number(node.get(4..)?)?))
    };
    let mut seen = vec![false; spellings];
    for i in 1..nodes.len() / 8 {
        let (base, parent) = node(i)?;
        let ends = parent & ENDS != 0;
        let parent = parent & UNUSED;
        if parent == UNUSED {
            continue;
        }
        let (above, flag) = node(parent)?;
        if above & LEAF != 0 || above ^ i > letters {
            return None;
        }
        // One without the other would hide a word, or find one where there is none.
        if above == i && (flag & ENDS == 0 || base & LEAF == 0) {
            return None;
        }
        if ends && (base & LEAF != 0 || node(base)?.1 & UNUSED != i) {
            return None;
        }
        if base & LEAF != 0 {
            let seen = seen.get_mut(base & UNUSED)?;
            if std::mem::replace(seen, true) {
                return None;
            }
        }
    }
    seen.into_iter().all(|seen| seen).then_some(())
}

#[cfg(test)]
mod tests {
    use super::super::dictionary::with_files;
    use super::super::{Analyzer, CompiledAnalyzer, QueryWord};
    use super::*;

    fn ready(dictionary: Dictionary) -> CompiledAnalyzer {
        let definition = Analyzer::Dictionary(dictionary).definition();
        CompiledAnalyzer::new_in(definition, &with_files()).unwrap()
    }

    /// The terms of `text`, each with the characters it covers.
    fn terms(analyzer: &CompiledAnalyzer, text: &str) -> Vec<(String, String)> {
        let terms = analyzer.analyze(text.as_bytes());
        let words = terms.chunk_by(|a, b| a.position == b.position);
        for (n, word) in words.enumerate() {
            assert_eq!(word[0].position as usize, n, "{text}");
        }
        assert_eq!(WRONG.get(), 0, "{text}: a word has no range of its own");
        terms
            .into_iter()
            .map(|term| {
                let covered = text[term.start..term.end].to_owned();
                (String::from_utf8(term.text).unwrap(), covered)
            })
            .collect()
    }

    fn pairs(of: &[(&str, &str)]) -> Vec<(String, String)> {
        of.iter()
            .map(|(term, covered)| ((*term).to_owned(), (*covered).to_owned()))
            .collect()
    }

    /// Texts and words that hold nothing but what is left out.
    fn leaves_out(analyzer: &CompiledAnalyzer, texts: &[&str]) {
        for text in texts {
            assert_eq!(terms(analyzer, text), [], "{text}");
            let dropped = analyzer.query_word(text.as_bytes(), false) == QueryWord::Dropped;
            assert_eq!(dropped, !text.is_empty(), "{text}");
        }
    }

    #[cfg(feature = "japanese")]
    #[test]
    fn japanese_terms_are_base_forms() {
        let japanese = ready(Dictionary::Japanese);
        for (text, expected) in [
            (
                "東京都に住んでいます。",
                &[
                    ("東京", "東京"),
                    ("都", "都"),
                    ("住む", "住ん"),
                    ("いる", "い"),
                ][..],
            ),
            (
                "えーと、しかし本を読まなかったCD-ROM！",
                &[("本", "本"), ("読む", "読ま"), ("cd", "CD"), ("rom", "ROM")],
            ),
            // Letters in full width stay what they are; the case makes no difference.
            ("Ｔシャツ", &[("ｔシャツ", "Ｔシャツ")]),
            ("ｔシャツ", &[("ｔシャツ", "ｔシャツ")]),
            (
                "iPhone 15é",
                &[("iphone", "iPhone"), ("15", "15"), ("é", "é")],
            ),
            // A single letter is a symbol to the dictionary, but a word.
            ("Ａ", &[("ａ", "Ａ")]),
        ] {
            assert_eq!(terms(&japanese, text), pairs(expected), "{text}");
        }
        // A name has the same parts by itself and in a sentence, whatever stands beside it.
        for name in [
            "秋葉原",
            "長谷川",
            "五十嵐",
            "吉祥寺",
            "東京都",
            "関西国際空港",
        ] {
            let alone = terms(&japanese, name);
            for (before, after) in [
                ("昨日は", "で会いました"),
                ("", "の駅"),
                ("新しい", "を見た"),
            ] {
                let found = terms(&japanese, &format!("{before}{name}{after}"));
                let same = found.windows(alone.len()).any(|part| part == alone);
                assert!(same, "{name}: {alone:?} in {found:?}");
            }
        }
        // A voice mark or an accent of its own belongs to the letter before it, whatever that is.
        for (text, expected) in [
            ("か\u{3099}っこう", &[("っこう", "っこう")][..]),
            ("テ\u{3099}", &[("テ", "テ\u{3099}")]),
            ("葛\u{e0100}城", &[("葛", "葛\u{e0100}"), ("城", "城")]),
            (
                "e\u{301}te\u{301}",
                &[("e", "e\u{301}"), ("te", "te\u{301}")],
            ),
        ] {
            assert_eq!(terms(&japanese, text), pairs(expected), "{text}");
        }
        leaves_out(
            &japanese,
            &["は", "です", "。、", "😀", "しかし", "　", " ", ""],
        );
        // Bytes that are no text separate words, and the ranges after them are right.
        let found = japanese.analyze(b"\xe6\x9c\xac\xff\xfe\xe6\x9c\xac\xe6");
        let places: Vec<_> = found.iter().map(|t| (t.position, t.start, t.end)).collect();
        assert_eq!(places, [(0, 0, 3), (1, 5, 8)]);
    }

    #[cfg(feature = "korean")]
    #[test]
    fn korean_terms_are_the_parts_of_words() {
        let korean = ready(Dictionary::Korean);
        for (text, expected) in [
            (
                "학교에서 친구를 만났습니다.",
                &[("학교", "학교"), ("친구", "친구"), ("만나", "만났")][..],
            ),
            ("도서관은", &[("도서", "도서"), ("관", "관")]),
            ("나의 책입니다", &[("나", "나"), ("책", "책")]),
            ("예쁜 꽃", &[("예쁘", "예쁜"), ("꽃", "꽃")]),
            ("공부했다", &[("공부", "공부")]),
            (
                "Wi-Fi 15 漢字",
                &[("wi", "Wi"), ("fi", "Fi"), ("15", "15"), ("漢字", "漢字")],
            ),
        ] {
            assert_eq!(terms(&korean, text), pairs(expected), "{text}");
        }
        leaves_out(&korean, &["에서", "를", "습니다", ".", "😀", " ", ""]);
    }

    /// A dictionary form gives the stem that the other forms of the word have, also where the dictionary takes
    /// it for a noun (`오다`) or for a form of another verb (`가다` of `갈다`).
    #[cfg(feature = "korean")]
    #[test]
    fn a_korean_dictionary_form_gives_the_stem() {
        let korean = ready(Dictionary::Korean);
        let mut wrong = Vec::new();
        for (form, readings, texts) in [
            (
                "가다",
                &["가"][..],
                &["갔다", "간다", "가고", "가던", "가면"][..],
            ),
            ("오다", &["오다", "오"], &["왔다", "온다", "오고", "오지"]),
            ("듣다", &["듣"], &["들었다", "들어요", "듣고", "듣지"]),
            ("쓰다", &["쓰"], &["썼다", "쓴다", "쓰고", "쓰지"]),
            ("사다", &["사"], &["샀다", "산다", "사던"]),
            ("살다", &["살"], &["살았다", "살고", "살면"]),
            ("주다", &["주다", "주"], &["줬다", "준다", "주고"]),
            ("두다", &["두다", "두"], &["두었다", "둔다", "두고"]),
            ("자다", &["자다", "자"], &["잤다"]),
            ("서다", &["서다", "서"], &["서고"]),
            ("들다", &["들"], &["들고", "들지"]),
            ("먹다", &["먹"], &["먹었다", "먹는다", "먹고"]),
            ("보다", &["보"], &["보았다", "본다", "보고"]),
            ("만나다", &["만나"], &["만났습니다", "만난다", "만나고"]),
            ("읽다", &["읽"], &["읽었다", "읽고"]),
            ("만들다", &["만들"], &["만들었다", "만든다", "만들고"]),
            ("예쁘다", &["예쁘"], &["예뻤다", "예쁜"]),
            // The dictionary writes these another way, in every form.
            ("재미있다", &["재밌"], &["재미있었다", "재미있는"]),
            ("밟다", &["밝"], &["밟았다", "밟고"]),
        ] {
            // No other reading than these, and in the other forms the stem alone, which is the last.
            let stem = &readings[readings.len() - 1..];
            let others = texts.iter().map(|text| (text, stem));
            for (text, expected) in std::iter::once((&form, readings)).chain(others) {
                let found = terms(&korean, text);
                let found: Vec<&str> = found.iter().map(|(term, _)| term.as_str()).collect();
                if found != expected {
                    wrong.push(format!("{form}: {text} is {found:?}, not {expected:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // It covers the stem only, and marks beside it change nothing. The noun is there too, at the
        // same position: it may be one after all.
        for (text, expected) in [
            ("(오다)", &[("오다", "오다"), ("오", "오")][..]),
            (
                "\u{3000}기시다 학교",
                &[("기시다", "기시다"), ("기시", "기시"), ("학교", "학교")],
            ),
            ("기시다", &[("기시다", "기시다"), ("기시", "기시")]),
        ] {
            assert_eq!(terms(&korean, text), pairs(expected), "{text}");
            let positions = korean.analyze(text.as_bytes());
            let places: Vec<_> = positions.iter().map(|term| term.position).collect();
            assert_eq!(places, [0, 0, 1][..places.len()], "{text}");
        }
        // These are nouns: no verb has what is before `다` as its stem.
        for noun in ["바다", "소다", "수다"] {
            assert_eq!(terms(&korean, noun), pairs(&[(noun, noun)]));
        }
    }

    /// White space of any kind, signs, numbers and marks: a word has its own bytes and no others.
    #[test]
    fn a_range_is_exactly_that_of_the_word() {
        const SPACES: [&str; 8] = [
            "", " ", "\u{3000}", "\u{a0}", "\u{2003}", "\u{2028}", "\u{85}", "\t\n",
        ];
        const WORDS: [&str; 15] = [
            "½", "²", "¾", "ª", "º", "①", "々", "〇", "ⓐ", "ท", "ا", "학교", "東京", "x", "7",
        ];
        for (dictionary, _) in with_files().dictionaries() {
            if dictionary == Dictionary::Chinese {
                continue;
            }
            let analyzer = ready(dictionary);
            for word in WORDS {
                let one = [(word.to_owned(), word.to_owned())];
                assert_eq!(terms(&analyzer, word), one, "{dictionary:?}");
                for before in SPACES {
                    for after in SPACES {
                        let text = format!("{before}{word}{after}");
                        assert_eq!(terms(&analyzer, &text), one, "{dictionary:?}: {text:?}");
                        // A mark after the space is not one of the word.
                        let marked = format!("{text}\u{301}");
                        let covered = &terms(&analyzer, &marked)[0].1;
                        let own = if after.is_empty() {
                            format!("{word}\u{301}")
                        } else {
                            word.to_owned()
                        };
                        assert_eq!(*covered, own, "{dictionary:?}: {marked:?}");
                    }
                }
            }
            let found = terms(&analyzer, "학교\u{3000}½ 도서");
            assert_eq!(found[1], ("½".to_owned(), "½".to_owned()));
            // The capital of this mark is a letter, but it is a mark.
            assert_eq!(terms(&analyzer, "\u{345}"), []);
            let covered = &terms(&analyzer, "x\u{345}")[0].1;
            assert_eq!(covered, "x\u{345}");
        }
    }

    #[cfg(feature = "japanese")]
    #[test]
    fn a_mark_after_the_space_in_a_token_is_not_of_the_word() {
        let japanese = ready(Dictionary::Japanese);
        let found = terms(&japanese, "ルーマニア\u{3000}\u{301}");
        assert_eq!(found, pairs(&[("ルーマニア", "ルーマニア")]));
    }

    /// Whatever a dictionary says, a range is one of whole characters.
    #[test]
    fn a_wrong_range_becomes_that_of_the_token() {
        let part = Part {
            text: " 학교½\u{301} ",
            written: " 학교½\u{301} ",
            base: 10,
        };
        let token = 1..9;
        let places = 0..part.text.len() + 3;
        for (start, end) in places
            .clone()
            .flat_map(|a| places.clone().map(move |b| (a, b)))
        {
            let word = part.word("x", start..end, &token).unwrap();
            let (from, to) = (word.start - 10, word.end - 10);
            assert!(from < to && part.text.get(from..to).is_some());
            let right = (1..9).contains(&start) && start < end && end <= 9;
            if !right || part.text.get(start..end).is_none() {
                assert_eq!((from, to), (1, 11), "{start}..{end}");
            }
        }
        for token in [0..1, 9..11, 2..3, 5..90] {
            assert!(part.word("x", token.clone(), &token).is_none(), "{token:?}");
        }
        assert!(WRONG.get() > 0);
    }

    /// Two databases that open one folder have one dictionary, which goes with the last of them.
    #[test]
    fn a_folder_is_opened_once() {
        let all = [Dictionary::Japanese, Dictionary::Korean].map(Analyzer::Dictionary);
        for definition in all.map(|analyzer| analyzer.definition()) {
            let Some(one) = with_files().files_of(&definition) else {
                continue;
            };
            let other = with_files().files_of(&definition).unwrap();
            assert!(Arc::ptr_eq(&one, &other));
        }
    }

    /// A text without a break takes time in proportion to its length.
    #[test]
    fn a_long_text_is_cut_in_time() {
        let start = std::time::Instant::now();
        let features = with_files();
        for (dictionary, _) in features.dictionaries() {
            let analyzer = ready(dictionary);
            for piece in [
                "東京都に住む",
                "漢",
                "あ",
                "ー",
                "a",
                "a1",
                "Ａ",
                "학교",
                "가",
                "😀",
                "は",
            ] {
                let text = piece.repeat(200_000 / piece.len());
                let found = analyzer.analyze(text.as_bytes());
                assert!(found.iter().all(|t| text.get(t.start..t.end).is_some()));
            }
        }
        let taken = start.elapsed();
        assert!(taken.as_secs() < 60, "{taken:?}");
    }
}
