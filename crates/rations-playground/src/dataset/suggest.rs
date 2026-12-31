//! Suggests an index field for every column of a parsed text, the column that names the documents,
//! and a name for the dataset. Pure functions over [`Parsed`].
//!
//! The type of a column, the first rule that fits:
//!
//! 1. A value is a nested object: **not indexed**, a text field with `no_index`, so the schema can
//!    be used as it is and the value is only stored.
//! 2. A value is a list: **tag** (the values are joined with commas, a tag field's separator).
//! 3. Every value is a finite decimal number: **numeric**. If one of them has a leading zero, such
//!    as `007`, the column holds codes and not amounts: **tag**.
//! 4. No value is longer than [`SHORT_CHARS`] characters, and on average each different value is
//!    there at least [`REPEATS`] times: **tag**.
//! 5. Else, and for a column without values: **text**.
//!
//! Numeric and tag fields are sortable. Every value of the text counts, not a sample of them,
//! because a hash with a value that its numeric field cannot read is not indexed at all.

use std::collections::HashSet;

use serde::Serialize;

use super::parse::{CellKind, Parsed};
use crate::lab::index::FieldJson;

/// The most characters a value of a "short and repeated" tag column has.
pub const SHORT_CHARS: usize = 40;
/// How often each different value of a "short and repeated" tag column is there on average, at
/// least.
pub const REPEATS: usize = 2;
/// The names of a column that can name the documents, the preferred one first.
pub const ID_COLUMNS: [&str; 3] = ["id", "_id", "key"];

/// A suggested index field and why it has its type.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SuggestedField {
    /// The field, as `POST /api/lab/indexes` takes it.
    #[serde(flatten)]
    pub field: FieldJson,
    /// The reason in one line.
    pub reason: String,
}

/// What the values of one column have in common.
struct Column<'a> {
    values: usize,
    nested: bool,
    list: bool,
    numbers: bool,
    leading_zero: bool,
    short: bool,
    /// The different values; not kept up once a value is not short.
    distinct: HashSet<&'a str>,
}

impl<'a> Column<'a> {
    fn new() -> Self {
        Self {
            values: 0,
            nested: false,
            list: false,
            numbers: true,
            leading_zero: false,
            short: true,
            distinct: HashSet::new(),
        }
    }

    fn add(&mut self, text: &'a str, kind: CellKind) {
        self.values += 1;
        self.nested |= kind == CellKind::Nested;
        self.list |= kind == CellKind::List;
        self.numbers = self.numbers && is_number(text);
        self.leading_zero |= has_leading_zero(text);
        self.short = self.short && text.chars().nth(SHORT_CHARS).is_none();
        if self.short {
            self.distinct.insert(text);
        }
    }

    /// The type and the reason; no type means "not indexed".
    fn suggest(&self) -> (Option<&'static str>, String) {
        let distinct = self.distinct.len();
        if self.values == 0 {
            (Some("text"), "no values".into())
        } else if self.nested {
            (None, "not indexed: nested objects".into())
        } else if self.list {
            (Some("tag"), "lists of values".into())
        } else if self.numbers && self.leading_zero {
            (Some("tag"), "numbers with leading zeros".into())
        } else if self.numbers {
            (Some("numeric"), "every value is a number".into())
        } else if !self.short {
            (
                Some("text"),
                format!("values longer than {SHORT_CHARS} characters"),
            )
        } else if distinct * REPEATS <= self.values {
            (
                Some("tag"),
                format!(
                    "short values that repeat ({distinct} different in {})",
                    self.values
                ),
            )
        } else {
            (Some("text"), "values that rarely repeat".into())
        }
    }
}

/// Whether `text` is a finite decimal number that a numeric field takes.
fn is_number(text: &str) -> bool {
    // Rust also reads `inf` and `nan`.
    let decimal = text
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'));
    // The engine refuses a number that is not zero but too small for a float (`1e-400`).
    let digits = text.split(['e', 'E']).next().unwrap_or("");
    let is_zero = !digits.bytes().any(|b| matches!(b, b'1'..=b'9'));
    decimal
        && text
            .parse::<f64>()
            .is_ok_and(|n| n.is_finite() && (n != 0.0 || is_zero))
}

/// Whether a number starts with a zero that another digit follows (`007`, not `0.7`).
fn has_leading_zero(text: &str) -> bool {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text).as_bytes();
    matches!(digits, [b'0', next, ..] if next.is_ascii_digit())
}

/// A field for every column, in the order of [`Parsed::columns`].
pub fn fields(parsed: &Parsed) -> Vec<SuggestedField> {
    let mut columns: Vec<Column<'_>> = parsed.columns.iter().map(|_| Column::new()).collect();
    for cell in parsed.rows.iter().flat_map(|row| &row.cells) {
        columns[cell.column].add(&cell.text, cell.kind);
    }
    parsed
        .columns
        .iter()
        .zip(&columns)
        .map(|(name, column)| {
            let (kind, reason) = column.suggest();
            SuggestedField {
                field: FieldJson {
                    name: name.clone(),
                    kind: Some(kind.unwrap_or("text").to_owned()),
                    sortable: matches!(kind, Some("numeric" | "tag")),
                    no_index: kind.is_none(),
                    ..FieldJson::default()
                },
                reason,
            }
        })
        .collect()
}

/// The column whose values can name the documents: the first of [`ID_COLUMNS`] that has a plain,
/// non-empty value in every row, each value once. `None` means the row number names them.
pub fn id_column(parsed: &Parsed) -> Option<&str> {
    let unique = |column: usize| {
        let mut seen = HashSet::new();
        parsed.rows.iter().all(|row| {
            row.cells
                .iter()
                .find(|cell| cell.column == column)
                .is_some_and(|cell| {
                    cell.kind == CellKind::Plain
                        && !cell.text.is_empty()
                        && seen.insert(cell.text.as_str())
                })
        })
    };
    if parsed.rows.is_empty() {
        return None;
    }
    ID_COLUMNS.into_iter().find(|name| {
        let column = parsed.columns.iter().position(|column| column == name);
        column.is_some_and(unique)
    })
}

/// A dataset name from a file name: without directories and extension, in lower case, and `_` for
/// everything that is not a letter or a digit. `None` if nothing is left.
///
/// ```
/// use rations_playground::dataset::suggest::dataset_name;
///
/// assert_eq!(dataset_name("Top Movies (2024).csv").as_deref(), Some("top_movies_2024"));
/// assert_eq!(dataset_name(".csv"), None);
/// ```
pub fn dataset_name(file_name: &str) -> Option<String> {
    let base = file_name.rsplit(['/', '\\']).next().unwrap_or_default();
    let stem = base.rsplit_once('.').map_or(base, |(stem, _)| stem);
    let words: Vec<String> = stem
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
        .collect();
    (!words.is_empty()).then(|| words.join("_"))
}

#[cfg(test)]
mod tests {
    use super::super::parse::{parse, Format};
    use super::*;

    /// `(type, reason)` for a column with these JSON values.
    fn suggested(values: &[&str]) -> (String, String) {
        let lines: Vec<String> = values.iter().map(|v| format!("{{\"c\": {v}}}")).collect();
        let parsed = parse(Format::JsonLines, &lines.join("\n")).unwrap();
        assert_eq!(parsed.error_count, 0, "{:?}", parsed.errors);
        let mut fields = fields(&parsed);
        assert_eq!(fields.len(), 1);
        let SuggestedField { field, reason } = fields.remove(0);
        assert_eq!(field.name, "c");
        let kind = field.kind.unwrap();
        assert_eq!(field.sortable, kind != "text", "{values:?}");
        assert_eq!(field.no_index, reason.starts_with("not indexed"));
        (kind, reason)
    }

    #[test]
    fn types_follow_the_rules() {
        let long = format!("\"{}\"", "x".repeat(SHORT_CHARS + 1));
        let limit = format!("\"{}\"", "é".repeat(SHORT_CHARS));
        let (long, limit) = (long.as_str(), limit.as_str());
        for (values, kind, reason) in [
            // Numbers, also written as text, and with missing values between them.
            (
                &["1", "-2.5", "\"3e2\"", "null", "0", "0.5"][..],
                "numeric",
                "every value",
            ),
            (&["\"+5\"", "\".5\"", "\"-0.5\""], "numeric", "every value"),
            // Not finite, or not a number for the engine.
            (&["1", "1e999"], "text", "values that rarely"),
            (&["1", "\"inf\""], "text", "values that rarely"),
            (&["1", "\"nan\""], "text", "values that rarely"),
            (&["1", "\" 2\""], "text", "values that rarely"),
            (&["1", "\"\""], "text", "values that rarely"),
            // Zip codes.
            (
                &["\"01234\"", "\"90210\"", "\"10001\""],
                "tag",
                "numbers with leading zeros",
            ),
            (&["\"007\""], "tag", "numbers with leading zeros"),
            (&["\"-01\"", "5"], "tag", "numbers with leading zeros"),
            // Lists, also of numbers and next to a plain value.
            (&["[\"a\", \"b\"]", "[\"c\"]"], "tag", "lists"),
            (&["[1]", "[2]"], "tag", "lists"),
            (&["\"a\"", "[\"b\", \"c\"]"], "tag", "lists"),
            // Short and repeated: on average twice, up to the longest short value.
            (
                &["\"a\"", "\"a\"", "\"b\"", "\"b\""],
                "tag",
                "short values that repeat (2 different in 4)",
            ),
            (&["\"a\"", "\"a\"", "\"b\""], "text", "values that rarely"),
            (&["true", "false", "true", "true"], "tag", "short values"),
            (&[limit, limit], "tag", "short values"),
            // Long text, repeated or not.
            (&[long, long], "text", "values longer than 40"),
            (
                &["\"a\"", "\"a\"", "\"a\"", long],
                "text",
                "values longer than 40",
            ),
            // Mixed numbers and words follow the rules for words.
            (&["1", "\"n/a\"", "1", "\"n/a\""], "tag", "short values"),
            (&["1", "2", "\"n/a\""], "text", "values that rarely"),
            (&["\"007\"", "\"x\"", "\"y\""], "text", "values that rarely"),
            // One nested object is enough.
            (&["{\"a\": 1}", "1"], "text", "not indexed: nested"),
            (&["[[1]]", "[2]"], "text", "not indexed: nested"),
            (&["null"], "text", "no values"),
        ] {
            let (got, why) = suggested(values);
            assert_eq!(got, kind, "{values:?}: {why}");
            assert!(why.starts_with(reason), "{values:?}: {why}");
        }
    }

    #[test]
    fn the_id_column_is_named_so_and_unique() {
        let id = |text: &str| {
            let parsed = parse(Format::Auto, text).unwrap();
            id_column(&parsed).map(str::to_owned)
        };
        assert_eq!(id("name,id\na,1\nb,2").as_deref(), Some("id"));
        assert_eq!(id("key,_id\na,1\nb,2").as_deref(), Some("_id"));
        // `id` repeats, so the next name is taken.
        assert_eq!(id("id,key\n1,a\n1,b").as_deref(), Some("key"));
        for none in [
            "name\na\nb",
            "ID,x\n1,2",
            "id,x\n1,2\n,3",
            "id\n",
            "{\"id\": 1}\n{\"id\": \"1\"}",
            "{\"id\": \"\"}",
            "{\"id\": {\"$oid\": 1}}",
            "{\"id\": [1]}",
        ] {
            assert_eq!(id(none), None, "{none}");
        }
    }

    #[test]
    fn dataset_names_come_from_the_file() {
        for (file, name) in [
            ("movies.csv", Some("movies")),
            ("C:\\data\\My Movies-2.JSON", Some("my_movies_2")),
            ("/tmp/a.b/Été", Some("été")),
            ("a:b*.jsonl", Some("a_b")),
            ("--.csv", None),
            ("", None),
        ] {
            assert_eq!(dataset_name(file).as_deref(), name, "{file}");
        }
    }
}
