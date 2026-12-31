//! The analyzers that cut a text into words with a dictionary, for the languages that put no spaces
//! between words or hang particles on them: the one place where one is added.
//!
//! A dictionary is a variant of [`Dictionary`], and its name is in
//! [`BUILTIN_NAMES`](super::BUILTIN_NAMES). Its code is behind a Cargo feature, so a build may lack it:
//! [`Features`] says what a database can use, and every error about a missing one is made there. The
//! words of `chinese` are in the build; those of the others are read from files.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

#[cfg(any(feature = "japanese", feature = "korean"))]
pub(super) use super::files::Files;
use super::{AnalyzerDef, Tokenizer};
use crate::error::{Error, Result};

/// The version of the library, and so of its dictionary, that `Cargo.lock` holds. Another one may
/// have other words with capital letters: see `CAPITALS`.
#[cfg(feature = "chinese")]
const JIEBA: &str = "jieba-rs 0.12.1";

/// A dictionary that cuts a text into words. Its [name](Dictionary::name) is the name of the built-in
/// [`Analyzer`](super::Analyzer) that uses it.
///
/// ```
/// use rations::analyzer::{Analyzer, Dictionary, Tokenizer};
///
/// let chinese = Analyzer::Dictionary(Dictionary::Chinese);
/// assert_eq!(chinese.name(), "chinese");
/// assert_eq!(chinese.definition().tokenizer, Tokenizer::Dictionary(Dictionary::Chinese));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Dictionary {
    /// Chinese, with `jieba-rs` and the dictionary in it: the words, the shorter words inside a long
    /// one, and neither particles nor punctuation. It needs the Cargo feature `chinese`.
    Chinese,
    /// Japanese, with `lindera` and the IPADIC dictionary: the base form of each word, without
    /// particles, auxiliary verbs, conjunctions and punctuation. It needs the Cargo feature `japanese`
    /// and the folder `lindera-ipadic` in [`Config::dictionary_dir`](crate::db::Config::dictionary_dir).
    Japanese,
    /// Korean, with `lindera` and the ko-dic dictionary: the parts of each word, without particles,
    /// endings and punctuation. It needs the Cargo feature `korean` and the folder `lindera-ko-dic` in
    /// [`Config::dictionary_dir`](crate::db::Config::dictionary_dir).
    Korean,
}

/// A dictionary read from files, of which this build has none.
#[cfg(not(any(feature = "japanese", feature = "korean")))]
#[derive(Debug)]
pub(super) enum Files {}

#[cfg(not(any(feature = "japanese", feature = "korean")))]
impl Files {
    fn cut(&self, _: &[u8]) -> Vec<Word> {
        match *self {}
    }
}

/// A word a dictionary finds in a text.
pub(super) struct Word {
    pub(super) text: Vec<u8>,
    /// Counted over the words that are not inside another; one inside has that of the long word, and the
    /// second reading of a Korean word that of the first.
    pub(super) position: u32,
    pub(super) start: usize,
    pub(super) end: usize,
    /// `false` for a word inside a longer one.
    pub(super) whole: bool,
}

impl Dictionary {
    /// Every dictionary, in the order they were added.
    pub const ALL: &'static [Dictionary] = &[
        Dictionary::Chinese,
        Dictionary::Japanese,
        Dictionary::Korean,
    ];

    /// The name of the dictionary, which its built-in analyzer and its Cargo feature have too.
    pub fn name(self) -> &'static str {
        match self {
            Dictionary::Chinese => "chinese",
            Dictionary::Japanese => "japanese",
            Dictionary::Korean => "korean",
        }
    }

    /// The folder of its files in the directory that the app names; `None` for one that is built in.
    fn folder(self) -> Option<&'static str> {
        match self {
            Dictionary::Chinese => None,
            Dictionary::Japanese => Some("lindera-ipadic"),
            Dictionary::Korean => Some("lindera-ko-dic"),
        }
    }

    /// Whether this build has its code.
    fn is_built(self) -> bool {
        match self {
            Dictionary::Chinese => cfg!(feature = "chinese"),
            Dictionary::Japanese => cfg!(feature = "japanese"),
            Dictionary::Korean => cfg!(feature = "korean"),
        }
    }

    /// The dictionary called `name`, as [`name`](Dictionary::name) gives it.
    pub fn from_name(name: &str) -> Option<Dictionary> {
        Dictionary::ALL.iter().copied().find(|d| d.name() == name)
    }

    /// The words of `text`, those inside a longer one before it; none in a build without the
    /// dictionary, in which no index has it, and none without the `files` of one that is read from files.
    pub(super) fn cut(self, files: Option<&Files>, text: &[u8]) -> Vec<Word> {
        match self {
            #[cfg(feature = "chinese")]
            Dictionary::Chinese => chinese::cut(text),
            #[cfg(not(feature = "chinese"))]
            Dictionary::Chinese => {
                let _ = text;
                Vec::new()
            }
            Dictionary::Japanese | Dictionary::Korean => {
                files.map_or_else(Vec::new, |files| files.cut(text))
            }
        }
    }

    /// Whether `word`, one of a query, has no word in it: only particles and marks. Bytes that are no
    /// text are not that: no document has them.
    pub(super) fn drops(self, files: Option<&Files>, word: &[u8]) -> bool {
        !word.is_empty() && std::str::from_utf8(word).is_ok() && self.cut(files, word).is_empty()
    }

    /// `text` of a pattern without the marks at its ends; `None` when nothing is left, or one is left
    /// inside, which no word has. An ASCII mark other than `?` may be part of a word (`c++`).
    pub(super) fn within_marks(self, text: &[u8]) -> Option<&[u8]> {
        let mark = |c: char| c == '?' || (!c.is_ascii() && !c.is_alphanumeric());
        let text = std::str::from_utf8(text).ok()?.trim_matches(mark);
        (!text.is_empty() && !text.contains(mark)).then_some(text.as_bytes())
    }
}

/// What the analyzers of a database can use: the dictionaries of this build, and those of them that
/// are files in the directory it is given. A test takes them away with [`none`](Features::none).
///
/// A clone shares the dictionaries that were read.
#[doc(hidden)]
#[derive(Clone, Debug, Default)]
pub struct Features {
    /// Whether what this build has is taken away.
    none: bool,
    /// The directory with the folders of the dictionaries.
    dir: Option<PathBuf>,
    /// Those that were read, in the order of [`Dictionary::ALL`]: each is read when it is first asked
    /// for. One that cannot be read is tried again the next time.
    read: Arc<[OnceLock<Arc<Files>>; Dictionary::ALL.len()]>,
}

impl Features {
    /// Those of a build without any Cargo feature.
    pub fn none() -> Features {
        Features {
            none: true,
            ..Features::default()
        }
    }

    /// The same with the dictionaries in `dir`.
    pub fn with_dictionaries(&self, dir: Option<&Path>) -> Features {
        Features {
            none: self.none,
            dir: dir.map(Path::to_owned),
            read: Arc::default(),
        }
    }

    /// Each dictionary there is, with the version of what cuts the text, or why it cannot be used. One
    /// that is a file is left out without a directory.
    pub fn dictionaries(&self) -> Vec<(Dictionary, std::result::Result<String, String>)> {
        let there = |dictionary: &Dictionary| {
            self.has_built(*dictionary) && (dictionary.folder().is_none() || self.dir.is_some())
        };
        let version = |dictionary| match self.files(dictionary) {
            #[cfg(any(feature = "japanese", feature = "korean"))]
            Ok(Some(files)) => Ok(files.version.clone()),
            #[cfg(feature = "chinese")]
            Ok(_) => Ok(JIEBA.to_owned()),
            #[cfg(not(feature = "chinese"))]
            Ok(_) => Ok(String::new()),
            Err(why) => Err(why),
        };
        let all = Dictionary::ALL.iter().copied().filter(there);
        all.map(|dictionary| (dictionary, version(dictionary)))
            .collect()
    }

    /// Whether this build has `dictionary`.
    fn has_built(&self, dictionary: Dictionary) -> bool {
        !self.none && dictionary.is_built()
    }

    /// The files of `dictionary`, `None` for one that is built in; else why it cannot be used, as the
    /// end of a sentence about its analyzer.
    fn files(&self, dictionary: Dictionary) -> std::result::Result<Option<Arc<Files>>, String> {
        let name = dictionary.name();
        if !self.has_built(dictionary) {
            return Err(format!(
                "is not in this build: it needs the Cargo feature `{name}` of rations"
            ));
        }
        let Some(folder) = dictionary.folder() else {
            return Ok(None);
        };
        let Some(dir) = &self.dir else {
            return Err(format!(
                "has no dictionary: name the directory that holds the folder {folder} \
                 (`dictionary_dir` of `Config`, `--dictionary-dir` of the server)"
            ));
        };
        let place = Dictionary::ALL.iter().position(|d| *d == dictionary);
        let read = place.and_then(|place| self.read.get(place));
        if let Some(files) = read.and_then(OnceLock::get) {
            return Ok(Some(Arc::clone(files)));
        }
        let files = open(dictionary, &dir.join(folder))?;
        Ok(Some(match read {
            Some(read) => Arc::clone(read.get_or_init(|| files)),
            None => files,
        }))
    }

    /// The files that `definition` runs with; `None` if it needs none, or cannot run here.
    pub(super) fn files_of(&self, definition: &AnalyzerDef) -> Option<Arc<Files>> {
        match definition.tokenizer {
            Tokenizer::Dictionary(dictionary) => self.files(dictionary).ok()?,
            _ => None,
        }
    }

    /// The dictionary of `definition` that cannot be used, and why.
    pub(crate) fn missing(&self, definition: &AnalyzerDef) -> Option<(Dictionary, String)> {
        match definition.tokenizer {
            Tokenizer::Dictionary(dictionary) => Some((dictionary, self.files(dictionary).err()?)),
            _ => None,
        }
    }

    /// Refuses `definition` in a call if it cannot run here.
    pub fn check(&self, definition: &AnalyzerDef) -> Result<()> {
        match self.missing(definition) {
            None => Ok(()),
            Some((dictionary, why)) => Err(Error::InvalidArgument(format!(
                "the analyzer {:?} {why}",
                dictionary.name()
            ))),
        }
    }

    /// Refuses `definition` in a call if this build lacks its dictionary, wherever the files are.
    pub(crate) fn check_built(&self, definition: &AnalyzerDef) -> Result<()> {
        match definition.tokenizer {
            Tokenizer::Dictionary(dictionary) if !self.has_built(dictionary) => {
                self.check(definition)
            }
            _ => Ok(()),
        }
    }

    /// Refuses `definition`, which the stored index `index` has, if it cannot run here.
    pub(crate) fn check_stored(&self, index: &str, definition: &AnalyzerDef) -> Result<()> {
        match self.missing(definition) {
            None => Ok(()),
            Some((dictionary, why)) => Err(Error::MissingAnalyzer {
                index: index.to_owned(),
                analyzer: dictionary.name().to_owned(),
                why,
            }),
        }
    }
}

/// The dictionary `dictionary` in the folder `path`, or why there is none.
#[cfg(any(feature = "japanese", feature = "korean"))]
fn open(dictionary: Dictionary, path: &Path) -> std::result::Result<Arc<Files>, String> {
    Files::open(dictionary, path)
}

#[cfg(not(any(feature = "japanese", feature = "korean")))]
fn open(_: Dictionary, _: &Path) -> std::result::Result<Arc<Files>, String> {
    Err("is not in this build".to_owned())
}

#[cfg(feature = "chinese")]
mod chinese {
    use std::sync::OnceLock;

    use jieba_rs::Jieba;
    use regex::Regex;

    use super::Word;

    /// The words of the dictionary that it has with ASCII capitals only.
    pub(super) const CAPITALS: &[&str] = &[
        "AA制",
        "AB型",
        "AT&T",
        "A型",
        "A座",
        "A股",
        "A轮",
        "BB机",
        "BP机",
        "B型",
        "B座",
        "B股",
        "B超",
        "B轮",
        "CALL机",
        "CD机",
        "CD盒",
        "C座",
        "C盘",
        "C语言",
        "D座",
        "D版",
        "D盘",
        "E化",
        "E座",
        "E盘",
        "E通",
        "F座",
        "F盘",
        "G盘",
        "H盘",
        "H股",
        "IC卡",
        "IP卡",
        "IP地址",
        "IP电话",
        "I盘",
        "K党",
        "K歌之王",
        "N年",
        "O型",
        "PC机",
        "PH值",
        "QQ号",
        "Q版",
        "RSS订阅",
        "SIM卡",
        "T台",
        "T型台",
        "T恤",
        "T恤衫",
        "T盘",
        "U盘",
        "VISA卡",
        "X光",
        "X光线",
        "X射线",
        "Z盘",
        "大S",
        "小S",
        "阿Q",
    ];

    /// What cuts a text.
    struct Cutter {
        jieba: Jieba,
        /// Finds the [`CAPITALS`] in a text in lower case. Their letters are never a part of a longer
        /// Latin word: `android版` has no `D版` in it.
        capitals: Option<Regex>,
    }

    impl Cutter {
        fn new() -> Cutter {
            let edge = |c: Option<char>| match c {
                Some(c) if c.is_ascii_alphanumeric() => r"(?-u:\b)",
                _ => "",
            };
            let word = |word: &&str| {
                let (first, last) = (edge(word.chars().next()), edge(word.chars().last()));
                format!("{first}{}{last}", regex::escape(&word.to_ascii_lowercase()))
            };
            let words: Vec<String> = CAPITALS.iter().map(word).collect();
            Cutter {
                jieba: Jieba::new(),
                capitals: Regex::new(&words.join("|")).ok(),
            }
        }

        /// `text` as the dictionary writes it, in whatever case it is: in lower case but for the
        /// [`CAPITALS`]. Every byte stays where it is. They are not given to the dictionary in lower
        /// case, because it would cut them out of longer Latin words.
        fn written(&self, text: &str) -> String {
            let lower = text.to_ascii_lowercase();
            let Some(capitals) = &self.capitals else {
                return lower;
            };
            capitals
                .replace_all(&lower, |found: &regex::Captures<'_>| {
                    let word = CAPITALS.iter().find(|w| w.eq_ignore_ascii_case(&found[0]));
                    word.map_or_else(|| found[0].to_owned(), |w| (*w).to_owned())
                })
                .into_owned()
        }
    }

    /// Whether a word is a particle, which says nothing about a text. The dictionary also tags some
    /// longer words so that are none (`丟了`, lost), so only one character is.
    fn is_particle(word: &str, tag: &str) -> bool {
        (tag == "y" || tag.starts_with('u')) && word.chars().nth(1).is_none()
    }

    pub(super) fn cut(text: &[u8]) -> Vec<Word> {
        // Loaded once, when the first text is cut: that takes about 0.1 s.
        static CUTTER: OnceLock<Cutter> = OnceLock::new();
        let cutter = CUTTER.get_or_init(Cutter::new);
        let mut words = Vec::new();
        let (mut base, mut position) = (0, 0);
        // Bytes that are no text separate words.
        for chunk in text.utf8_chunks() {
            let part = chunk.valid();
            let written = cutter.written(part);
            // Both find new words, so both cut the long ones alike.
            let mut short = cutter
                .jieba
                .cut_for_search(&written, true)
                .into_iter()
                .peekable();
            for long in cutter.jieba.tag(&written, true) {
                let kept =
                    long.word.contains(char::is_alphanumeric) && !is_particle(long.word, long.tag);
                while let Some(word) = short.next_if(|word| word.byte_end <= long.byte_end) {
                    if kept {
                        words.push(Word {
                            text: part.as_bytes()[word.byte_start..word.byte_end].to_vec(),
                            position,
                            start: base + word.byte_start,
                            end: base + word.byte_end,
                            whole: word.word.len() == long.word.len(),
                        });
                    }
                }
                position += u32::from(kept);
            }
            base += part.len() + chunk.invalid().len();
        }
        words
    }
}

/// What this build has, with the dictionaries that are files, which are downloaded if they are missing.
#[cfg(test)]
pub(super) fn with_files() -> Features {
    if !cfg!(any(feature = "japanese", feature = "korean")) {
        return Features::default();
    }
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    let dir = DIR.get_or_init(|| {
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/dictionary.sh");
        let run = std::process::Command::new(script).output().unwrap();
        let error = String::from_utf8_lossy(&run.stderr);
        assert!(run.status.success(), "{error}");
        String::from_utf8(run.stdout).unwrap().trim().into()
    });
    Features::default().with_dictionaries(Some(dir))
}

#[cfg(all(test, feature = "chinese"))]
mod tests {
    use super::*;

    /// What a pod logs is what is built in.
    #[test]
    fn the_version_is_that_of_the_lock_file() {
        let lock = include_str!("../../../../Cargo.lock").replace("\r\n", "\n");
        let (name, version) = JIEBA.split_once(' ').unwrap();
        assert!(lock.contains(&format!("name = \"{name}\"\nversion = \"{version}\"\n")));
        assert_eq!(
            Features::default().dictionaries(),
            [(Dictionary::Chinese, Ok(JIEBA.to_owned()))]
        );
        assert_eq!(Features::none().dictionaries(), []);
    }

    fn words(text: &str) -> Vec<String> {
        let words = Dictionary::Chinese.cut(None, text.as_bytes()).into_iter();
        words
            .filter(|word| word.whole)
            .map(|word| String::from_utf8(word.text).unwrap())
            .collect()
    }

    /// Each is one word in any case, and the list has none that the dictionary knows in lower case.
    #[test]
    fn a_word_with_capitals_is_one_word_in_any_case() {
        let jieba = jieba_rs::Jieba::new();
        for word in chinese::CAPITALS {
            let lower = word.to_ascii_lowercase();
            assert!(jieba.has_word(word) && !jieba.has_word(&lower), "{word}");
            for text in [(*word).to_owned(), lower, word.to_ascii_uppercase()] {
                assert_eq!(words(&text), [text.as_str()]);
            }
        }
    }

    /// The letters of such a word are not cut out of a longer Latin word, in any case.
    #[test]
    fn a_latin_word_stays_whole_before_a_chinese_one() {
        for (text, latin) in [
            ("Android版", "Android"),
            ("HD版", "HD"),
            ("basic语言", "basic"),
            ("VIP卡", "VIP"),
        ] {
            for text in [text.to_owned(), text.to_lowercase(), text.to_uppercase()] {
                assert_eq!(words(&text)[0], text[..latin.len()], "{text}");
            }
        }
        assert_eq!(words("大Steve"), ["大", "Steve"]);
        // Of two such words that share their letters, the dictionary takes the same in any case.
        assert_eq!(words("阿q版").concat(), "阿q版");
        assert_eq!(words("阿q版").len(), words("阿Q版").len());
    }
}
