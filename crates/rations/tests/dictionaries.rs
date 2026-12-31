//! The dictionaries of `japanese` and `korean`, which are files that the app adds: without one, with a
//! damaged or another one, over a snapshot, and the script that downloads them.
#![cfg(all(feature = "japanese", feature = "korean"))]

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use common::{dictionaries, keys, put};
use lindera::dictionary::{DictionaryBuilder, Metadata};
use rations::analyzer::AnalyzerRef;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::Error;

const IPADIC: &str = "lindera-ipadic";
const KO_DIC: &str = "lindera-ko-dic";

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

/// A new folder of the test `name`.
fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-dict-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// An engine whose dictionaries are in `dir`.
fn engine(dir: Option<&Path>) -> Rations {
    Rations::new(Config {
        dictionary_dir: dir.map(Path::to_owned),
        ..Config::default()
    })
}

fn index(analyzer: &str) -> IndexDefinition {
    let field = IndexField::text("t").analyzer(analyzer);
    IndexDefinition::new("shop").prefix("d:").field(field)
}

/// The error of an index, a terms call and a stored analyzer that need the dictionary: all say the same.
fn refused(dir: Option<&Path>, analyzer: &str) -> String {
    let engine = engine(dir);
    let error = engine.create_index(&index(analyzer)).unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)), "{error}");
    let named = AnalyzerRef::Builtin(analyzer.to_owned());
    let analyzed = engine.analyze(named, "本".as_bytes()).unwrap_err();
    assert_eq!(analyzed.to_string(), error.to_string());
    assert!(engine.list_indexes().unwrap().is_empty());
    error.to_string()
}

#[test]
fn japanese_without_a_directory_is_refused() {
    for (analyzer, folder) in [("japanese", IPADIC), ("korean", KO_DIC)] {
        let error = refused(None, analyzer);
        for part in [analyzer, folder, "`dictionary_dir`", "`--dictionary-dir`"] {
            assert!(error.contains(part), "{part} is not in: {error}");
        }
    }
}

#[test]
fn a_missing_dictionary_folder_is_named() {
    let dir = scratch("missing");
    let error = refused(Some(&dir), "japanese");
    let path = dir.join(IPADIC).display().to_string();
    assert!(
        error.contains(&path) && error.contains("missing"),
        "{error}"
    );
    fs::remove_dir_all(dir).unwrap();
}

/// A folder `name` in `dir` with the files of the dictionary `of`, but for `changed`.
fn copy_but(dir: &Path, name: &str, of: &str, changed: &str) -> PathBuf {
    let folder = dir.join(name);
    let _ = fs::remove_dir_all(&folder);
    fs::create_dir_all(&folder).unwrap();
    for file in FILES.iter().filter(|file| **file != changed) {
        let from = dictionaries().join(of).join(file);
        // A link is enough, and the folders may be on two disks.
        if fs::hard_link(&from, folder.join(file)).is_err() {
            fs::copy(&from, folder.join(file)).unwrap();
        }
    }
    folder
}

/// Every file of the dictionary `folder` missing, cut short and overwritten in the ways of `kinds`: an
/// error that names the path.
fn damage(analyzer: &str, folder: &str, kinds: &[&str]) {
    let dir = scratch(analyzer);
    let check = |file: &str, what: &str| {
        let error = engine(Some(&dir)).create_index(&index(analyzer));
        let error = error.unwrap_err().to_string();
        let path = dir.join(folder).display().to_string();
        assert!(error.contains(&path), "{file} {what}: {error}");
        assert!(!error.contains("missing") || what == "missing", "{error}");
        assert!(!error.contains("0x"), "an address says nothing: {error}");
    };
    for file in FILES {
        let copy = copy_but(&dir, folder, folder, file);
        check(file, "missing");
        let good = fs::read(dictionaries().join(folder).join(file)).unwrap();
        let half = good.len() / 2;
        let part = (good.len() / 8).min(4096);
        for (what, bytes) in [
            ("empty", Vec::new()),
            ("half", good[..half].to_vec()),
            ("without its end", good[..good.len() - 1].to_vec()),
            ("longer", [&good[..], b"\0\0\0\0"].concat()),
            ("zeros", vec![0; good.len()]),
            ("another head", [&[0xff; 64][..], &good[64..]].concat()),
            (
                "another middle",
                [&good[..half], &vec![0xa5; part][..], &good[half + part..]].concat(),
            ),
        ] {
            // A cost may be any number.
            if !kinds.contains(&what) || (file, what) == ("matrix.mtx", "another middle") {
                continue;
            }
            fs::write(copy.join(file), bytes).unwrap();
            check(file, what);
        }
    }
    // Whole again, it is read, also by an engine that was refused.
    let late = engine(Some(&dir));
    fs::remove_dir_all(dir.join(folder)).unwrap();
    assert!(late.create_index(&index(analyzer)).is_err());
    copy_but(&dir, folder, folder, "");
    late.create_index(&index(analyzer)).unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_damaged_dictionary_is_an_error() {
    let kinds = [
        "empty",
        "half",
        "without its end",
        "longer",
        "zeros",
        "another head",
        "another middle",
    ];
    damage("japanese", IPADIC, &kinds);

    // Of another format, and another dictionary.
    let dir = scratch("format");
    let copy = copy_but(&dir, IPADIC, IPADIC, "metadata.json");
    let metadata = fs::read_to_string(dictionaries().join(IPADIC).join("metadata.json")).unwrap();
    let older = metadata.replace("\"format_version\": 3", "\"format_version\": 2");
    assert_ne!(older, metadata);
    fs::write(copy.join("metadata.json"), older).unwrap();
    let error = refused(Some(&dir), "japanese");
    let path = copy.display().to_string();
    assert!(
        error.contains(&path) && error.contains("format version 2"),
        "{error}"
    );
    copy_but(&dir, IPADIC, KO_DIC, "");
    let error = refused(Some(&dir), "japanese");
    assert!(
        error.contains(&path) && error.contains("another dictionary"),
        "{error}"
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_missing_or_damaged_korean_dictionary_is_an_error() {
    let dir = scratch("missing-ko");
    let error = refused(Some(&dir), "korean");
    let path = dir.join(KO_DIC).display().to_string();
    assert!(
        error.contains(&path) && error.contains("missing"),
        "{error}"
    );
    fs::remove_dir_all(dir).unwrap();
    // The files are checked as those of the other dictionary are.
    damage("korean", KO_DIC, &["half", "zeros"]);
}

/// The flag that says that a word ends in a node of the trie, where longer words go on: without it, or with
/// one too many, the file is refused.
#[test]
fn a_word_that_does_not_end_is_seen() {
    const FLAG: u8 = 0x80;
    let dir = scratch("trie");
    let copy = copy_but(&dir, IPADIC, IPADIC, "dict.trie");
    let good = fs::read(dictionaries().join(IPADIC).join("dict.trie")).unwrap();
    // The codes of the letters, their number and that of the nodes are before the nodes of 8 bytes.
    let codes = u32::from_le_bytes(good[..4].try_into().unwrap()) as usize;
    let nodes = 4 + 4 * codes + 8;
    let last = |n: usize| nodes + 8 * n + 7;
    let (mut set, mut clear) = (Vec::new(), Vec::new());
    for n in 1..(good.len() - nodes) / 8 {
        let is_leaf = good[last(n) - 4] & FLAG != 0;
        let is_used = good[last(n) - 3..=last(n)] != [0xff, 0xff, 0xff, 0x7f];
        match good[last(n)] & FLAG {
            0 if is_used && !is_leaf => clear.push(n),
            0 => {}
            _ => set.push(n),
        }
    }
    for nodes in [&set, &clear] {
        assert!(nodes.len() > 1000);
        for n in [nodes[0], nodes[nodes.len() / 2], nodes[nodes.len() - 1]] {
            let mut bytes = good.clone();
            bytes[last(n)] ^= FLAG;
            fs::write(copy.join("dict.trie"), bytes).unwrap();
            let error = engine(Some(&dir)).create_index(&index("japanese"));
            let error = error.unwrap_err().to_string();
            assert!(error.contains("dict.trie is damaged"), "{n}: {error}");
        }
    }
    fs::remove_dir_all(dir).unwrap();
}

/// A byte that is another one in the middle of a file is an error or makes other words, but no panic.
#[test]
fn no_single_byte_makes_a_panic() {
    let dir = scratch("byte");
    let text = "東京都に住んでいます。Ｔシャツ、iPhone 15 é 😀 학교".repeat(3);
    for file in ["char_def.bin", "unk.bin", "metadata.json"] {
        let copy = copy_but(&dir, IPADIC, IPADIC, file);
        let good = fs::read(dictionaries().join(IPADIC).join(file)).unwrap();
        for n in 0..12 {
            let mut bytes = good.clone();
            let at = (n * 7919 + n * n) % bytes.len().min(4000);
            bytes[at] ^= 1 << (n % 8);
            fs::write(copy.join(file), bytes).unwrap();
            let named = AnalyzerRef::Builtin("japanese".to_owned());
            let _ = engine(Some(&dir)).analyze(named, text.as_bytes());
        }
    }
    fs::remove_dir_all(dir).unwrap();
}

/// A configuration that keeps its snapshots in `dir`.
fn stored(dir: &Path, dictionary_dir: Option<PathBuf>) -> Config {
    Config {
        snapshot_dir: Some(dir.to_owned()),
        snapshot_interval: None,
        dictionary_dir,
        ..Config::default()
    }
}

#[test]
fn a_snapshot_without_its_dictionary_does_not_open() {
    let dir = scratch("snapshot");
    let engine = Rations::over(Database::open(stored(&dir, Some(dictionaries()))).unwrap());
    put(&engine, "d:1", &[("t", "東京都に住んでいます")]);
    engine.db().snapshot().unwrap();
    engine.create_index(&index("japanese")).unwrap();
    engine.db().snapshot().unwrap();
    // Closing it would write a snapshot too.
    std::mem::forget(engine);
    let snapshots = || fs::read_dir(&dir).unwrap().count();
    assert_eq!(snapshots(), 2, "an older one without the index");

    let empty = scratch("snapshot-empty");
    let folder = empty.join(IPADIC).display().to_string();
    for (dictionary_dir, part) in [
        (None, "dictionary_dir"),
        (Some(empty.clone()), folder.as_str()),
    ] {
        let error = Database::open(stored(&dir, dictionary_dir)).unwrap_err();
        assert!(matches!(error, Error::MissingAnalyzer { .. }), "{error}");
        let text = error.to_string();
        for part in ["\"shop\"", "\"japanese\"", part] {
            assert!(text.contains(part), "{part} is not in: {text}");
        }
    }
    assert_eq!(snapshots(), 2);

    let engine = Rations::over(Database::open(stored(&dir, Some(dictionaries()))).unwrap());
    let found = engine.search("shop", "東京", &SearchOptions::new());
    assert_eq!(keys(&found.unwrap()), ["d:1"]);
    drop(engine);
    for dir in [dir, empty] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// A dictionary in `dir` that has the one word 東京都 beside the particle に.
fn tiny_dictionary(dir: &Path) {
    let source = dir.join("source");
    fs::create_dir_all(&source).unwrap();
    let write = |name: &str, text: &str| fs::write(source.join(name), text).unwrap();
    write(
        "words.csv",
        "東京都,0,0,-20000,名詞,固有名詞,地域,一般,*,*,東京都,トウキョウト,トーキョート\n\
         に,0,0,0,助詞,格助詞,一般,*,*,*,に,ニ,ニ\n",
    );
    write(
        "char.def",
        "DEFAULT 0 1 0\nSPACE 0 1 0\nKANJI 0 0 2\nHIRAGANA 0 1 2\n\n0x0020 SPACE\n\
         0x3041..0x309F HIRAGANA\n0x4E00..0x9FA5 KANJI\n",
    );
    let unknown = ["DEFAULT", "SPACE", "KANJI", "HIRAGANA"];
    let unknown = unknown.map(|c| format!("{c},0,0,10000,名詞,一般,*,*,*,*,*,*,*\n"));
    write("unk.def", &unknown.concat());
    write("matrix.def", "1 1\n0 0 0\n");
    let metadata = fs::read(dictionaries().join(IPADIC).join("metadata.json")).unwrap();
    let builder = DictionaryBuilder::new(Metadata::load(&metadata).unwrap());
    builder
        .build_dictionary(&source, &dir.join(IPADIC))
        .unwrap();
}

#[test]
fn another_dictionary_version_rebuilds_the_index() {
    let (dir, other) = (scratch("version"), scratch("version-other"));
    tiny_dictionary(&other);
    let engine = Rations::over(Database::open(stored(&dir, Some(dictionaries()))).unwrap());
    engine.create_index(&index("japanese")).unwrap();
    put(&engine, "d:1", &[("t", "東京都に住む")]);
    let found = |engine: &Rations, query: &str| {
        let page = engine.search("shop", query, &SearchOptions::new());
        !keys(&page.unwrap()).is_empty()
    };
    assert!(found(&engine, "東京") && found(&engine, "東京都"));
    engine.db().close();

    // Both are open in this process, and neither takes the words of the other.
    let with_other = Rations::over(Database::open(stored(&dir, Some(other.clone()))).unwrap());
    assert!(!found(&with_other, "東京") && found(&with_other, "東京都"));
    put(&with_other, "d:2", &[("t", "東京に")]);
    assert!(found(&with_other, "東京"));
    assert!(found(&engine, "東京"));
    with_other.db().close();
    for dir in [dir, other] {
        fs::remove_dir_all(dir).unwrap();
    }
}

/// Runs the script for `name` with the releases at `base`, into `dir`.
fn script(name: &str, base: &Path, dir: &Path) -> Command {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/dictionary.sh");
    let mut command = Command::new(path);
    command
        .arg(name)
        .env("DICTIONARIES", dir)
        .env("DICTIONARY_BASE", format!("file://{}", base.display()))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    command
}

fn told(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// The version of the dictionaries, which is the name of the directory that holds them.
fn version() -> String {
    let dir = dictionaries();
    dir.file_name().unwrap().to_str().unwrap().to_owned()
}

#[test]
fn the_download_script_is_safe_to_call_at_once() {
    let (dir, base) = (scratch("script"), scratch("script-base"));
    let release = base.join(format!("v{}", version()));
    fs::create_dir_all(&release).unwrap();
    let zip = format!("{IPADIC}-{}.zip", version());
    // The script keeps what it downloaded.
    fs::copy(dictionaries().join(&zip), release.join(&zip)).unwrap();

    let runs: Vec<_> = (0..5)
        .map(|_| script("ipadic", &base, &dir).spawn().unwrap())
        .collect();
    for run in runs {
        let output = run.wait_with_output().unwrap();
        assert!(output.status.success(), "{}", told(&output));
        // Whole as soon as one of them is done, whatever the others do.
        let top = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
        let made = engine(Some(&top)).create_index(&index("japanese"));
        assert!(made.is_ok(), "{made:?}");
    }
    let top = dir.join(version());
    let mut left: Vec<_> = fs::read_dir(&top)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(left, [IPADIC.to_owned(), zip]);
    assert!(!top.join(IPADIC).join(IPADIC).exists());

    // What is there is not downloaded again.
    fs::remove_dir_all(&base).unwrap();
    let again = script("ipadic", &base, &dir).output().unwrap();
    assert!(again.status.success(), "{}", told(&again));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_download_script_refuses_another_checksum() {
    let (dir, base) = (scratch("checksum"), scratch("checksum-base"));
    let release = base.join(format!("v{}", version()));
    fs::create_dir_all(&release).unwrap();
    let zip = format!("{IPADIC}-{}.zip", version());
    let mut bytes = fs::read(dictionaries().join(&zip)).unwrap();
    // Still a zip that unpacks.
    bytes.push(0);
    fs::write(release.join(&zip), bytes).unwrap();
    let output = script("ipadic", &base, &dir).output().unwrap();
    assert!(!output.status.success());
    assert!(told(&output).contains("SHA-256"), "{}", told(&output));
    assert!(output.stdout.is_empty());
    let left = fs::read_dir(dir.join(version())).unwrap().count();
    assert_eq!(left, 0, "nothing of it stays");
    for dir in [dir, base] {
        fs::remove_dir_all(dir).unwrap();
    }
}
