//! Reads rows out of pasted or uploaded text: CSV, a JSON array of objects, or JSON lines (one
//! object per line). Pure functions; [`super::import`] has the routes.
//!
//! A bad row becomes a [`RowError`] with the number of the line it starts on, and the other rows
//! are kept. Only a text that cannot be read at all is an error of [`parse`]: an empty text, a CSV
//! header with an empty or repeated name or a broken quote, and [`Format::Json`] without a `[`.
//! Lines count from 1, header and blank lines included. A byte order mark at the start is ignored.
//!
//! [`Format::Auto`] looks at the first character that is not white space: `[` is a JSON array, `{`
//! is JSON lines, anything else is CSV.
//!
//! # Names
//!
//! White space (and a byte order mark) around a CSV header name or a JSON field name is not part of
//! it, as in the index form of the page. Two names that differ only in it are the same name.
//!
//! # Values
//!
//! Every value becomes text:
//!
//! | In the text | Value |
//! |---|---|
//! | CSV cell | the cell as written, spaces included; an empty cell is left out |
//! | JSON string | the string, also when it is empty |
//! | JSON number, `true`, `false` | as written (`1.50` stays `1.50`) |
//! | list of plain values | the values joined with commas; its nulls are left out |
//! | nested object, list with a list or an object in it | its JSON without white space |
//! | `null`, a list without values | left out |
//!
//! # CSV
//!
//! The first line that is not blank is the header. The separator is a comma; a line ends with LF or
//! CRLF. A cell that starts with `"` may hold commas, line breaks and doubled quotes (`""` is one
//! quote); a quote later in a cell is an ordinary character. Blank lines are skipped. Bad rows
//! are: another number of cells than the header, text behind a closing quote, and a quote that is
//! never closed (reading goes on at the next line).
//!
//! # JSON
//!
//! If an object names a field twice, the last value counts. An object with an empty field name is a
//! bad row. In an array with broken JSON the reader looks for the end of the broken element and
//! goes on behind it.

use std::collections::{HashMap, HashSet};
use std::fmt;

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// The most errors [`Parsed::errors`] lists; [`Parsed::error_count`] counts them all.
pub const MAX_ERRORS: usize = 100;

const UNCLOSED: &str = "a quote is not closed";
const BEHIND_QUOTE: &str = "text behind a closing quote";

/// How a text is written; in JSON `"auto"`, `"csv"`, `"json"` or `"json_lines"`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// Look at the text (see the module docs).
    #[default]
    Auto,
    /// Comma-separated values with a header line.
    Csv,
    /// One JSON array of objects.
    Json,
    /// One JSON object per line.
    JsonLines,
}

/// What a value was before it became text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellKind {
    /// A CSV cell, or a JSON string, number or boolean.
    Plain,
    /// A JSON list of plain values.
    List,
    /// A JSON object, or a list that holds a list or an object.
    Nested,
}

/// One value of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cell {
    /// Its column, an index into [`Parsed::columns`].
    pub column: usize,
    /// The value as text.
    pub text: String,
    /// What it was.
    pub kind: CellKind,
}

/// One good row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    /// The line it starts on, from 1.
    pub line: usize,
    /// Its number among the rows, from 1. Bad rows count too, so mending one does not change the
    /// numbers of the others.
    pub number: usize,
    /// The values it has, each column at most once; none for a row without values.
    pub cells: Vec<Cell>,
}

/// A row that could not be read, or the reason a whole text could not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RowError {
    /// The line the row starts on, from 1.
    pub line: usize,
    /// What is wrong with it.
    pub reason: String,
}

impl fmt::Display for RowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}: {}", self.line, self.reason)
    }
}

impl std::error::Error for RowError {}

/// What [`parse`] read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    /// How the text was read; never [`Format::Auto`].
    pub format: Format,
    /// The column names: the CSV header, or the JSON field names in the order they first appear.
    /// A column can be without any value.
    pub columns: Vec<String>,
    /// The good rows, in order.
    pub rows: Vec<Row>,
    /// The first [`MAX_ERRORS`] bad rows, in order.
    pub errors: Vec<RowError>,
    /// How many bad rows there are.
    pub error_count: usize,
}

impl Parsed {
    fn new(format: Format, columns: Vec<String>) -> Self {
        Self {
            format,
            columns,
            rows: Vec::new(),
            errors: Vec::new(),
            error_count: 0,
        }
    }

    fn fail(&mut self, line: usize, reason: impl Into<String>) {
        self.error_count += 1;
        if self.errors.len() < MAX_ERRORS {
            self.errors.push(RowError {
                line,
                reason: reason.into(),
            });
        }
    }
}

/// Reads `text` (see the module docs).
///
/// # Errors
///
/// The text as a whole cannot be read. A bad row is not an error: see [`Parsed::errors`].
///
/// ```
/// use rations_playground::dataset::parse::{parse, Format};
///
/// let parsed = parse(Format::Auto, "id,title\n1,Alien\n2\n3,\"Up, up\"\n").unwrap();
/// assert_eq!(parsed.format, Format::Csv);
/// assert_eq!(parsed.columns, ["id", "title"]);
/// assert_eq!(parsed.rows[1].cells[1].text, "Up, up");
/// assert_eq!(parsed.errors[0].line, 3);
/// ```
pub fn parse(format: Format, text: &str) -> Result<Parsed, RowError> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let first = text.trim_start().chars().next();
    match (format, first) {
        (_, None) => Err(RowError {
            line: 1,
            reason: "the text is empty".into(),
        }),
        (Format::Json, _) | (Format::Auto, Some('[')) => json_array(text),
        (Format::JsonLines, _) | (Format::Auto, Some('{')) => Ok(json_lines(text)),
        (Format::Csv | Format::Auto, _) => csv(text),
    }
}

/// A column name without what surrounds it. It takes away all that `trim` of JavaScript does, so
/// the page, which trims the names of index fields, never has another name than the documents.
fn trim_name(name: &str) -> &str {
    name.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}')
}

// ------------------------------------------------------------------- CSV

/// One CSV record.
struct Record {
    line: usize,
    cells: Vec<String>,
    problem: Option<&'static str>,
    /// Nothing at all on the line.
    blank: bool,
}

/// Cuts a CSV text into records.
struct Records<'a> {
    text: &'a str,
    at: usize,
    line: usize,
    /// A quote was open at the end of the text. Every later line was then read inside a quote
    /// without that quote ever closing, so a later record whose quote is open at the end of its
    /// line never closes either: looking at one line is enough. This keeps the work linear.
    unclosed: bool,
}

impl Records<'_> {
    /// The end of the line that `at` is on: its LF, or the end of the text.
    fn line_end(&self, at: usize) -> usize {
        self.text[at..]
            .find('\n')
            .map_or(self.text.len(), |n| at + n)
    }

    /// Reads a quoted cell; `at` is behind the opening quote, and ends behind the closing one.
    /// `None` if there is no closing quote.
    fn quoted(&mut self) -> Option<String> {
        let mut cell = String::new();
        loop {
            let rest = &self.text[self.at..];
            // Stops at the LF instead of looking for the end of the line first: that would read
            // the rest of a long line again for every quote on it.
            let len = if self.unclosed {
                rest.find(['"', '\n'])
                    .filter(|&n| rest[n..].starts_with('"'))?
            } else {
                rest.find('"')?
            };
            let part = &rest[..len];
            cell.push_str(part);
            self.line += part.matches('\n').count();
            self.at += part.len() + 1;
            if !self.text[self.at..].starts_with('"') {
                return Some(cell);
            }
            cell.push('"');
            self.at += 1;
        }
    }
}

impl Iterator for Records<'_> {
    type Item = Record;

    fn next(&mut self) -> Option<Record> {
        if self.at == self.text.len() {
            return None;
        }
        let (start, line) = (self.at, self.line);
        let mut cells = Vec::new();
        let mut problem = None;
        let mut any_quote = false;
        loop {
            let quoted = if self.text[self.at..].starts_with('"') {
                any_quote = true;
                self.at += 1;
                let Some(cell) = self.quoted() else {
                    self.unclosed = true;
                    self.at = (self.line_end(start) + 1).min(self.text.len());
                    self.line = line + 1;
                    return Some(Record {
                        line,
                        cells,
                        problem: Some(UNCLOSED),
                        blank: false,
                    });
                };
                Some(cell)
            } else {
                None
            };
            // The rest of the cell: all of it, or what stands behind a closing quote.
            let rest = &self.text[self.at..];
            let len = rest.find([',', '\n']).unwrap_or(rest.len());
            let separator = rest[len..].chars().next();
            let mut cell = &rest[..len];
            if separator == Some('\n') {
                cell = cell.strip_suffix('\r').unwrap_or(cell);
            }
            match quoted {
                Some(quoted) => {
                    if !cell.is_empty() {
                        problem = Some(BEHIND_QUOTE);
                    }
                    cells.push(quoted);
                }
                None => cells.push(cell.to_owned()),
            }
            self.at += len + separator.map_or(0, char::len_utf8);
            match separator {
                Some(',') => {}
                Some(_) => {
                    self.line += 1;
                    break;
                }
                None => break,
            }
        }
        let blank = !any_quote && cells.len() == 1 && cells[0].is_empty();
        Some(Record {
            line,
            cells,
            problem,
            blank,
        })
    }
}

fn csv(text: &str) -> Result<Parsed, RowError> {
    let mut records = Records {
        text,
        at: 0,
        line: 1,
        unclosed: false,
    }
    .filter(|record| !record.blank);
    let mut header = records.next().ok_or_else(|| RowError {
        line: 1,
        reason: "the text is empty".into(),
    })?;
    for name in &mut header.cells {
        *name = trim_name(name).to_owned();
    }
    check_header(&header).map_err(|reason| RowError {
        line: header.line,
        reason: format!("the header is not usable: {reason}"),
    })?;
    let mut out = Parsed::new(Format::Csv, header.cells);
    for (index, record) in records.enumerate() {
        let (want, have) = (out.columns.len(), record.cells.len());
        if let Some(problem) = record.problem {
            out.fail(record.line, problem);
        } else if have != want {
            out.fail(
                record.line,
                format!("the row has {have} cells, the header has {want}"),
            );
        } else {
            let cells = record.cells.into_iter().enumerate();
            out.rows.push(Row {
                line: record.line,
                number: index + 1,
                cells: cells
                    .filter(|(_, text)| !text.is_empty())
                    .map(|(column, text)| Cell {
                        column,
                        text,
                        kind: CellKind::Plain,
                    })
                    .collect(),
            });
        }
    }
    Ok(out)
}

fn check_header(header: &Record) -> Result<(), String> {
    if let Some(problem) = header.problem {
        return Err(problem.into());
    }
    let mut seen = HashSet::new();
    for (index, name) in header.cells.iter().enumerate() {
        if name.is_empty() {
            return Err(format!("column {} has no name", index + 1));
        }
        if !seen.insert(name) {
            return Err(format!("the name {name:?} is there twice"));
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ JSON

/// The fields of a JSON object in their order, the values not read yet.
struct Fields<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;

        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = Fields<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Fields<'de>, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Fields(fields))
            }
        }

        deserializer.deserialize_map(FieldsVisitor)
    }
}

/// Collects JSON objects as rows and gives every field name its column.
struct Objects {
    out: Parsed,
    columns: HashMap<String, usize>,
    /// For each column, the number of the last row that has it.
    last_row: Vec<usize>,
    /// How many rows there were, bad ones included.
    count: usize,
}

impl Objects {
    fn new(format: Format) -> Self {
        Self {
            out: Parsed::new(format, Vec::new()),
            columns: HashMap::new(),
            last_row: Vec::new(),
            count: 0,
        }
    }

    /// Adds the row written as `json`, which starts on `line`.
    fn add(&mut self, line: usize, json: &str) {
        self.count += 1;
        match read_object(line, json) {
            Ok(fields) => {
                let fields: Vec<(usize, Value)> = fields
                    .into_iter()
                    .map(|(name, value)| (self.column(name), value))
                    .collect();
                let mut cells = Vec::with_capacity(fields.len());
                // From the back, because the last value of a repeated name counts, also a null.
                for (column, value) in fields.into_iter().rev() {
                    let repeated = self.last_row[column] == self.count;
                    self.last_row[column] = self.count;
                    if let (false, Some((text, kind))) = (repeated, value) {
                        cells.push(Cell { column, text, kind });
                    }
                }
                cells.reverse();
                self.out.rows.push(Row {
                    line,
                    number: self.count,
                    cells,
                });
            }
            Err(reason) => self.out.fail(line, reason),
        }
    }

    fn column(&mut self, name: String) -> usize {
        if let Some(&column) = self.columns.get(&name) {
            return column;
        }
        let column = self.out.columns.len();
        self.out.columns.push(name.clone());
        self.last_row.push(0);
        self.columns.insert(name, column);
        column
    }
}

/// A value as text with its kind; `None` for one that is left out.
type Value = Option<(String, CellKind)>;

fn read_object(line: usize, json: &str) -> Result<Vec<(String, Value)>, String> {
    let bad = |e: serde_json::Error| bad_json(line, &e);
    if json.is_empty() {
        return Err("bad JSON: a value is missing between the commas".into());
    }
    if !json.starts_with('{') {
        // Broken JSON is called that; other values are only the wrong kind.
        serde_json::from_str::<&RawValue>(json).map_err(bad)?;
        return Err("the row is not a JSON object".into());
    }
    let Fields(fields) = serde_json::from_str(json).map_err(bad)?;
    fields
        .into_iter()
        .map(|(name, value)| {
            let name = trim_name(&name).to_owned();
            if name.is_empty() {
                return Err("a field has no name".into());
            }
            // The position in such an error is the one in the value, so it is left out.
            let value = read_value(value.get())
                .map_err(|e| format!("bad JSON: {}", without_position(&e)))?;
            Ok((name, value))
        })
        .collect()
}

/// The text of a serde_json error without its position.
fn without_position(error: &serde_json::Error) -> String {
    let text = error.to_string();
    let position = format!(" at line {} column {}", error.line(), error.column());
    text.strip_suffix(&position).unwrap_or(&text).to_owned()
}

/// Names an error in a row that starts on `line`, with the line of the text the error is on if
/// that is another one.
fn bad_json(line: usize, error: &serde_json::Error) -> String {
    let text = without_position(error);
    if error.line() > 1 {
        format!("bad JSON: {text} (on line {})", line + error.line() - 1)
    } else {
        format!("bad JSON: {text}")
    }
}

fn read_value(json: &str) -> Result<Value, serde_json::Error> {
    let nested = || Some((without_space(json), CellKind::Nested));
    Ok(match json.as_bytes().first() {
        Some(b'{') => nested(),
        Some(b'[') => {
            let items: Vec<&RawValue> = serde_json::from_str(json)?;
            if items.iter().any(|item| item.get().starts_with(['[', '{'])) {
                return Ok(nested());
            }
            let mut texts = Vec::with_capacity(items.len());
            for item in items {
                texts.extend(read_plain(item.get())?);
            }
            (!texts.is_empty()).then(|| (texts.join(","), CellKind::List))
        }
        _ => read_plain(json)?.map(|text| (text, CellKind::Plain)),
    })
}

/// A string, number or boolean as text; `None` for null.
fn read_plain(json: &str) -> Result<Option<String>, serde_json::Error> {
    Ok(match json.as_bytes().first() {
        Some(b'"') => Some(serde_json::from_str(json)?),
        Some(b'n') => None,
        _ => Some(json.to_owned()),
    })
}

/// Valid JSON without the white space between its parts.
fn without_space(json: &str) -> String {
    let mut out = String::with_capacity(json.len());
    let (mut in_string, mut escaped) = (false, false);
    for c in json.chars() {
        if in_string {
            in_string = escaped || c != '"';
            escaped = !escaped && c == '\\';
        } else if c == '"' {
            in_string = true;
        } else if c.is_ascii_whitespace() {
            continue;
        }
        out.push(c);
    }
    out
}

fn json_lines(text: &str) -> Parsed {
    let mut objects = Objects::new(Format::JsonLines);
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if !line.is_empty() {
            objects.add(index + 1, line);
        }
    }
    objects.out
}

fn json_array(text: &str) -> Result<Parsed, RowError> {
    let newlines = |s: &str| s.matches('\n').count();
    let body = text.trim_start();
    let mut line = 1 + newlines(&text[..text.len() - body.len()]);
    let Some(mut rest) = body.strip_prefix('[') else {
        return Err(RowError {
            line,
            reason: "the text is not a JSON array".into(),
        });
    };
    let mut objects = Objects::new(Format::Json);
    loop {
        let element = rest.trim_start();
        line += newlines(&rest[..rest.len() - element.len()]);
        let len = element_len(element);
        let (json, end) = (element[..len].trim_end(), element[len..].chars().next());
        // `[]` has no element, and a text that stops behind a comma has no further one.
        let nothing =
            json.is_empty() && (end.is_none() || (end == Some(']') && objects.count == 0));
        if !nothing {
            objects.add(line, json);
        }
        line += newlines(&element[..len]);
        rest = element[len..].get(1..).unwrap_or_default();
        match end {
            Some(',') => {}
            Some(_) => break,
            None => {
                objects.out.fail(line, "the JSON array is not closed");
                break;
            }
        }
    }
    let behind = rest.trim_start();
    if !behind.is_empty() {
        line += newlines(&rest[..rest.len() - behind.len()]);
        objects
            .out
            .fail(line, "text behind the end of the JSON array");
    }
    Ok(objects.out)
}

/// The length of the array element at the start of `text`: up to the comma or `]` behind it, or
/// all of `text`. Broken JSON is cut as well as it can be: a string ends at the end of its line at
/// the latest, a closing bracket also closes what was opened inside its pair, and one that nothing
/// opened is skipped.
fn element_len(text: &str) -> usize {
    // The brackets that are open, and how many of them are `{` and `[`.
    let mut open = Vec::new();
    let (mut braces, mut brackets) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for (at, byte) in text.bytes().enumerate() {
        if in_string {
            in_string = byte != b'\n' && (escaped || byte != b'"');
            escaped = !escaped && byte == b'\\';
            continue;
        }
        let opener = match byte {
            b'"' => {
                (in_string, escaped) = (true, false);
                continue;
            }
            b'{' | b'[' => {
                open.push(byte);
                *(if byte == b'{' {
                    &mut braces
                } else {
                    &mut brackets
                }) += 1;
                continue;
            }
            b',' | b']' if open.is_empty() => return at,
            b'}' if braces > 0 => b'{',
            b']' if brackets > 0 => b'[',
            _ => continue,
        };
        while let Some(last) = open.pop() {
            *(if last == b'{' {
                &mut braces
            } else {
                &mut brackets
            }) -= 1;
            if last == opener {
                break;
            }
        }
    }
    text.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(format: Format, text: &str) -> Parsed {
        parse(format, text).unwrap()
    }

    /// The rows as `column=text` lists.
    fn rows(parsed: &Parsed) -> Vec<Vec<String>> {
        let cell = |c: &Cell| format!("{}={}", parsed.columns[c.column], c.text);
        let row = |r: &Row| r.cells.iter().map(cell).collect();
        parsed.rows.iter().map(row).collect()
    }

    fn errors(parsed: &Parsed) -> Vec<(usize, &str)> {
        assert_eq!(parsed.error_count, parsed.errors.len());
        let errors = parsed.errors.iter();
        errors.map(|e| (e.line, e.reason.as_str())).collect()
    }

    /// The rows of a CSV text without errors.
    fn csv_rows(text: &str) -> Vec<Vec<String>> {
        let parsed = read(Format::Csv, text);
        assert_eq!(errors(&parsed), [], "{text:?}");
        rows(&parsed)
    }

    #[test]
    fn csv_quotes_hold_commas_quotes_and_line_breaks() {
        assert_eq!(csv_rows("a,b\n\"x\",y"), [["a=x", "b=y"]]);
        assert_eq!(csv_rows("a,b\n\"x, y\",z\n"), [["a=x, y", "b=z"]]);
        assert_eq!(
            csv_rows("a,b\n\"say \"\"hi\"\"\",\"\"\"\"\n"),
            [["a=say \"hi\"", "b=\""]]
        );
        assert_eq!(
            csv_rows("a,b\n\"one\ntwo\r\n\nthree\",z\n1,2"),
            [["a=one\ntwo\r\n\nthree", "b=z"], ["a=1", "b=2"]]
        );
        // A quote that does not start the cell is an ordinary character.
        assert_eq!(
            csv_rows("a,b\n5\" disk, \"x\"\n"),
            [["a=5\" disk", "b= \"x\""]]
        );
        // The header can be quoted too.
        assert_eq!(csv_rows("\"a,\nb\",c\n1,2"), [["a,\nb=1", "c=2"]]);
    }

    #[test]
    fn csv_line_ends_and_byte_order_mark() {
        let want = [["a=1", "b=2"], ["a=3", "b=4"]];
        assert_eq!(csv_rows("a,b\n1,2\n3,4"), want);
        assert_eq!(csv_rows("a,b\r\n1,2\r\n3,4\r\n"), want);
        assert_eq!(csv_rows("\u{feff}a,b\r\n1,\"2\"\r\n\r\n3,4\n\n"), want);
        assert_eq!(csv_rows("\u{feff}\"a\",b\n1,2\n3,4"), want);
    }

    #[test]
    fn csv_empty_cells_are_left_out() {
        assert_eq!(
            csv_rows("a,b,c\n,x,\n\"\",, \n,,\n"),
            [vec!["b=x"], vec!["c= "], vec![]]
        );
        assert_eq!(csv_rows("a,b\n1,"), [["a=1"]]);
        // Only a header: columns, but no rows.
        let parsed = read(Format::Csv, "a,b\n");
        assert_eq!((parsed.columns.len(), parsed.rows.len()), (2, 0));
    }

    #[test]
    fn csv_header_names_must_be_there_and_unique() {
        let error = |text| parse(Format::Csv, text).unwrap_err().to_string();
        assert_eq!(
            error("a,,c\n1,2,3"),
            "line 1: the header is not usable: column 2 has no name"
        );
        assert_eq!(
            error("\n\na,b,a\n1,2,3"),
            "line 3: the header is not usable: the name \"a\" is there twice"
        );
        assert!(error("a,\" \"\n").ends_with("column 2 has no name"));
        assert!(error("a,\"b\n1,2").ends_with(UNCLOSED));
        assert!(error("\"a\"x,b\n1,2").ends_with(BEHIND_QUOTE));
        for empty in ["", "\u{feff}", " \r\n\n"] {
            assert_eq!(error(empty), "line 1: the text is empty");
        }
    }

    #[test]
    fn names_are_trimmed_and_values_are_not() {
        assert_eq!(
            csv_rows("id, title\t,\" n \"\n1, x ,2"),
            [["id=1", "title= x ", "n=2"]]
        );
        assert_eq!(csv_rows("a,\u{a0}b\u{feff}\r\n1,2"), [["a=1", "b=2"]]);
        let error = parse(Format::Csv, "a, a\n1,2").unwrap_err().to_string();
        assert!(error.ends_with("the name \"a\" is there twice"), "{error}");

        // In JSON the last of two values counts, also when only the space around the name differs.
        let parsed = read(
            Format::JsonLines,
            "{\" a\": \" x \"}\n{\"a\": 1, \"a \": 2}\n{\" \": 1}",
        );
        assert_eq!(parsed.columns, ["a"]);
        assert_eq!(rows(&parsed), [["a= x "], ["a=2"]]);
        assert_eq!(errors(&parsed), [(3, "a field has no name")]);
    }

    #[test]
    fn csv_bad_rows_leave_the_others() {
        let parsed = read(Format::Csv, "a,b\n1\n1,2,3\n\"x\"y,2\n\"open,2\n7,8\n");
        assert_eq!(
            errors(&parsed),
            [
                (2, "the row has 1 cells, the header has 2"),
                (3, "the row has 3 cells, the header has 2"),
                (4, BEHIND_QUOTE),
                (5, UNCLOSED),
            ]
        );
        assert_eq!(rows(&parsed), [["a=7", "b=8"]]);
        // Bad rows count in the row number.
        assert_eq!((parsed.rows[0].line, parsed.rows[0].number), (6, 5));
    }

    #[test]
    fn csv_with_many_unclosed_quotes_is_read_in_one_pass() {
        // Read from any of these lines, a quote is open up to the end of the text. Looking for
        // its end from each line anew would take hours.
        let text = format!("a,b\n{}", "x\",\"\n".repeat(400_000));
        let parsed = read(Format::Csv, &text);
        assert_eq!(parsed.rows.len() + parsed.error_count, 400_000);
        assert_eq!(parsed.errors.len(), MAX_ERRORS);
        assert_eq!(parsed.errors[99].line, 101);

        // One long line behind an unclosed quote: a cell of doubled quotes, then many cells.
        const N: usize = 4_000_000;
        let parsed = read(Format::Csv, &format!("a\n\"\n{}", "\"".repeat(N)));
        assert_eq!(parsed.error_count, 1);
        assert_eq!(parsed.errors[0].line, 2);
        assert_eq!(parsed.errors[0].reason, "a quote is not closed");
        assert_eq!(parsed.rows.len(), 1);
        assert_eq!(parsed.rows[0].line, 3);
        let text = &parsed.rows[0].cells[0].text;
        assert_eq!(text.len(), N / 2 - 1);
        assert!(text.bytes().all(|b| b == b'"'));

        let parsed = read(Format::Csv, &format!("a\n\"\n{}", "\"\",".repeat(N / 4)));
        assert_eq!(parsed.rows.len(), 0);
        let lines: Vec<_> = parsed.errors.iter().map(|e| e.line).collect();
        assert_eq!(lines, [2, 3]);
    }

    #[test]
    fn json_array_of_objects() {
        let text = r#" [ {"id": 1, "t": "a, \"b\" \u00e9]"},
            {"t": "x", "new": true} , {} ]
        "#;
        let parsed = read(Format::Auto, text);
        assert_eq!(parsed.format, Format::Json);
        assert_eq!(errors(&parsed), []);
        assert_eq!(parsed.columns, ["id", "t", "new"]);
        assert_eq!(
            rows(&parsed),
            [
                vec!["id=1", "t=a, \"b\" é]"],
                vec!["t=x", "new=true"],
                vec![]
            ]
        );
        assert_eq!(read(Format::Json, "[ ]").rows, []);
        let error = parse(Format::Json, "\n{\"a\": 1}").unwrap_err();
        assert_eq!(error.to_string(), "line 2: the text is not a JSON array");
    }

    #[test]
    fn json_lines_of_objects() {
        let parsed = read(Format::Auto, "\u{feff}{\"a\": 1}\r\n\n  {\"b\": \"x\"}  \n");
        assert_eq!(parsed.format, Format::JsonLines);
        assert_eq!(errors(&parsed), []);
        assert_eq!(rows(&parsed), [["a=1"], ["b=x"]]);
        assert_eq!((parsed.rows[1].line, parsed.rows[1].number), (3, 2));
    }

    #[test]
    fn json_values_become_text() {
        let text = r#"{"big": 12345678901234567890123, "f": 1.50, "e": -1E+2, "no": false, "nil": null,
            "empty": "", "list": ["a", 1.0, null, true, "b c"], "none": [], "nulls": [null],
            "deep": { "x" : [ 1, "a \" b" ] }, "mixed": [ 1, {"y": 2} ], "twice": 1, "twice": 2}"#;
        let parsed = read(Format::Json, &format!("[{text}]"));
        assert_eq!(
            rows(&parsed)[0],
            [
                "big=12345678901234567890123",
                "f=1.50",
                "e=-1E+2",
                "no=false",
                "empty=",
                "list=a,1.0,true,b c",
                r#"deep={"x":[1,"a \" b"]}"#,
                r#"mixed=[1,{"y":2}]"#,
                "twice=2",
            ]
        );
        let kinds: Vec<CellKind> = parsed.rows[0].cells.iter().map(|c| c.kind).collect();
        assert_eq!(kinds[..5], [CellKind::Plain; 5]);
        assert_eq!(
            kinds[5..],
            [
                CellKind::List,
                CellKind::Nested,
                CellKind::Nested,
                CellKind::Plain
            ]
        );
        // A field that is only ever null is still a column.
        assert!(parsed.columns.contains(&"nil".to_owned()));
    }

    #[test]
    fn json_bad_rows_leave_the_others() {
        let parsed = read(
            Format::JsonLines,
            "{\"a\": 1}\n[1]\n{\"a\": }\n7\n{\"a\": 2} x\n{\"\": 1}\n{\"a\": \"\\ud800\"}\n{\"a\": 3}",
        );
        assert_eq!(rows(&parsed), [["a=1"], ["a=3"]]);
        let lines: Vec<usize> = parsed.errors.iter().map(|e| e.line).collect();
        assert_eq!(lines, [2, 3, 4, 5, 6, 7]);
        assert_eq!(parsed.errors[0].reason, "the row is not a JSON object");
        assert_eq!(parsed.errors[1].reason, "bad JSON: expected value");
        assert_eq!(parsed.errors[4].reason, "a field has no name");
        assert!(parsed.errors[5].reason.starts_with("bad JSON: "));

        // In an array the reader finds the next element behind broken ones.
        for broken in [
            r#"{"a": }"#,
            r#"{"a": [1}"#,
            r#"{"a": 1]}"#,
            r#"{"a" 1}"#,
            r#"}"#,
            r#"{"a": [1, {"b": 2]}"#,
            r#""text""#,
            "",
            "{\"a\": \"open\n}",
        ] {
            let text = format!("[{{\"a\": 1}}, {broken}, {{\"a\": 3}}]");
            let parsed = read(Format::Json, &text);
            assert_eq!(rows(&parsed), [["a=1"], ["a=3"]], "{broken}");
            assert_eq!(parsed.error_count, 1, "{broken}: {:?}", parsed.errors);
        }
        let parsed = read(Format::Json, "[{\"a\": 1},\n{\"a\": 2}");
        assert_eq!(rows(&parsed).len(), 2);
        assert_eq!(errors(&parsed), [(2, "the JSON array is not closed")]);
        let parsed = read(Format::Json, "[{\"a\": 1}]\n\n{\"a\": 2}");
        assert_eq!(
            errors(&parsed),
            [(3, "text behind the end of the JSON array")]
        );
    }

    #[test]
    fn json_with_many_brackets_or_fields_is_read_in_one_pass() {
        let text = format!(
            "[{}{}, {{\"a\": 1}}]",
            "[".repeat(500_000),
            "}".repeat(500_000)
        );
        // The brackets are never closed, so the last element is inside them.
        assert_eq!(read(Format::Json, &text).rows, []);
        let fields: String = (0..200_000).map(|n| format!("\"f{n}\": 1, ")).collect();
        let parsed = read(Format::JsonLines, &format!("{{{fields}{fields}\"z\": 1}}"));
        assert_eq!(parsed.rows[0].cells.len(), 200_001);
    }

    #[test]
    fn errors_have_line_numbers() {
        // Row 1 spans lines 2 to 4 (one break is CRLF), so the bad rows are on 5 and 8.
        let text = "a,b\n\"one\r\ntwo\nthree\",x\nbad\n\"four\nfive\",y\n\"\n\",y,z\n1,2\n";
        let parsed = read(Format::Csv, text);
        let lines: Vec<usize> = parsed.errors.iter().map(|e| e.line).collect();
        assert_eq!(lines, [5, 8]);
        let lines: Vec<usize> = parsed.rows.iter().map(|r| r.line).collect();
        assert_eq!(lines, [2, 6, 10]);

        // A quote that is never closed is reported where its row starts.
        let parsed = read(Format::Csv, "a,b\n\"x\ny\",1\n1,\"open\n3,4\n5\n");
        assert_eq!(
            errors(&parsed),
            [(4, UNCLOSED), (6, "the row has 1 cells, the header has 2")]
        );
        assert_eq!(rows(&parsed)[1], ["a=3", "b=4"]);

        // JSON: the line of the row, and the line of the mistake if it is another one.
        let text =
            "\n[\n  {\"a\": 1},\n  {\n    \"a\": 1,\n    oops\n  },\n  5, 6,\n  {\"a\": 2}\n]";
        let parsed = read(Format::Json, text);
        assert_eq!(
            errors(&parsed),
            [
                (4, "bad JSON: key must be a string (on line 6)"),
                (8, "the row is not a JSON object"),
                (8, "the row is not a JSON object"),
            ]
        );
        assert_eq!(parsed.rows[1].line, 9);
        assert_eq!(parsed.rows[1].number, 5);
    }

    #[test]
    fn auto_looks_at_the_first_character() {
        let format = |text| read(Format::Auto, text).format;
        assert_eq!(format("\u{feff}\n [{\"a\": 1}]"), Format::Json);
        assert_eq!(format(" {\"a\": 1}"), Format::JsonLines);
        assert_eq!(format("a\n{\"a\": 1}"), Format::Csv);
    }
}
