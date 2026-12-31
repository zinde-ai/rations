//! The error texts of the typed calls: collects the status of each refused call and checks that
//! no text names a command or an option word.

use tonic::{Code, Response, Status};

/// The words written in capitals an error text may hold: names of reducers and scorers (a typed
/// option takes them so), abbreviations, and the word that says which kind of failure it is. Any
/// other word in capitals is read as a command or option word.
const CAPITALS: [&str; 5] = ["FIRST_VALUE", "QUANTILE", "TFIDF", "UTF", "WRONGTYPE"];

/// The names of hash, key and suggestion commands, in any case, and the word for what they are.
const COMMANDS: [&str; 20] = [
    "hset",
    "hget",
    "hmget",
    "hgetall",
    "hdel",
    "hsetnx",
    "hexists",
    "hlen",
    "hstrlen",
    "hkeys",
    "hvals",
    "hincrby",
    "hincrbyfloat",
    "hrandfield",
    "hscan",
    "expireat",
    "pttl",
    "sugadd",
    "sugget",
    "command",
];

/// The command or option words of `text`.
fn command_words(text: &str) -> Vec<String> {
    text.split(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '.')))
        .map(|word| word.trim_matches('.'))
        .filter(|word| {
            let capitals = word.len() > 1
                && word.starts_with(|c: char| c.is_ascii_uppercase())
                && !word.contains(|c: char| c.is_lowercase());
            (capitals && !CAPITALS.contains(word))
                || COMMANDS.contains(&word.to_lowercase().as_str())
        })
        .map(str::to_owned)
        .collect()
}

/// The calls a pod refused: what each asked for and the text it got.
#[derive(Default)]
pub struct Refused(Vec<(String, String)>);

impl Refused {
    /// Keeps the text of `result`, which must be an error with the status `code`.
    pub fn add<T>(&mut self, what: &str, code: Code, result: Result<Response<T>, Status>) {
        let Err(status) = result else {
            panic!("{what} is not refused");
        };
        assert_eq!(status.code(), code, "{what}: {}", status.message());
        assert!(!status.message().is_empty(), "{what} has no text");
        self.0.push((what.to_owned(), status.message().to_owned()));
    }

    /// Fails with every text that has a command or option word.
    pub fn check(&self) {
        // The check sees what it must refuse.
        assert_eq!(
            command_words("ERR wrong number of arguments for 'hset' command"),
            ["ERR", "hset", "command"]
        );
        let bad: Vec<String> = self
            .0
            .iter()
            .filter(|(_, text)| !command_words(text).is_empty())
            .map(|(what, text)| format!("{what}: {text}"))
            .collect();
        assert!(bad.is_empty(), "{bad:#?}");
    }
}
