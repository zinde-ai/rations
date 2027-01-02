//! Sample rows made from the fields of an index, whatever they are (see [`super`]).
//!
//! `POST /api/datasets/generate/preview` takes `{"index": "movies", "seed": 1}` and answers
//! `{"rows": [{"title": "..."}, ...]}`, the rows 0 to 4 of that seed. It writes nothing. For an
//! index that is not made yet it takes the fields themselves, in the shape of
//! `POST /api/lab/indexes`: `{"fields": [{"name": "title", "type": "text"}], "seed": 1}`, and the
//! `language` that the index will have (absent or empty: `english`), so that the rows are those that
//! `load` writes later. Both or neither of `index` and `fields`, no field at all, or a `language`
//! beside an `index`, is a 400.
//!
//! `POST /api/datasets/generate/load` takes
//! `{"index": "movies", "prefix": "movies:", "count": 1000, "seed": 1, "background": null}` and
//! writes `count` rows (at most [`SEED_MAX`]) as the hashes `<prefix><number>`. The numbers start
//! after the highest one under the prefix, so a hash that exists is never overwritten. It answers
//! with the job, as `/api/data/seed` does: `200` when it is finished, or `202` for more than
//! [`INLINE_MAX`](crate::data::INLINE_MAX) rows (`background` overrides it), to be read at
//! `GET /api/data/jobs/{id}`.
//!
//! `POST /api/datasets/generate/churn` takes
//! `{"index": "movies", "prefix": "movies:", "update_share": 0.1, "add": 1000, "delete": 500, "seed": 1}`:
//!
//! - It works on the keys `<prefix><number>` the server has now, whoever wrote them; the playground
//!   remembers nothing, so it also works after a restart. Other keys under the prefix are left
//!   alone. No such key is a 409.
//! - `delete` random rows go, all of them if there are fewer. Of the others, the share
//!   `update_share` of all rows (0 to 1) gets new values, or as many as are left. A changed row gets
//!   a value for every field of the index; other fields of the hash stay.
//! - `add` rows (at most [`SEED_MAX`]) get the numbers after the highest one, as with a load.
//! - What is picked and the new values also depend on the time, so the same call changes other rows
//!   each time.
//!
//! It answers with the job too. One seed, load, churn or import runs at a time; a second one is a
//! 409.
//!
//! A load and a churn require only `index` (the values above are the defaults). `prefix` may be
//! left out when the index has exactly one. A prefix that the index does not cover, an empty one,
//! or an index without fields is a 400, an unknown index a 404.
//!
//! A row holds the fields of the index and nothing else; [`Rows`] says which values they get.

use std::cell::OnceCell;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router};
use rations_server::pb;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::list::identity;
use super::write::{delete_keys, write_hashes, Document};
use crate::data::{start_job, DataError, DataService, SEED_MAX};
use crate::dummy::{self, Rng};
use crate::lab::document::escape_glob;
use crate::lab::index::{fields_to_pb, FieldJson, LanguageJson};
use crate::lab::{parse_body, LabResult};
use languages::Language;

mod languages;
mod logs;
mod people;
mod words;

/// The fields of a generated person or log line, name and text.
type Fields = Vec<(&'static str, String)>;

/// How many rows a preview shows.
const PREVIEW_ROWS: u64 = 5;
/// How many rows a load writes when the body does not say.
const DEFAULT_COUNT: u64 = 1_000;
/// The most values of a tag field.
const MAX_TAGS: usize = 3;
/// How many different values a tag field with a name that is not known has.
const TAG_SET: usize = 6;

const COUNTRIES: [&str; 15] = [
    "Australia",
    "Brazil",
    "Canada",
    "France",
    "Germany",
    "India",
    "Italy",
    "Japan",
    "Kenya",
    "Mexico",
    "Nigeria",
    "Norway",
    "Poland",
    "Portugal",
    "Spain",
];

/// Where the values of a known name come from. Each gives one or more values as text.
#[derive(Clone, Copy)]
enum Source {
    /// The field of that name of a generated person, so the fields of a row fit together.
    Person,
    /// The field of that name of a generated log line.
    Line,
    /// Made on its own.
    Made(fn(&mut Rng) -> Vec<String>),
    /// The address of the generated person.
    Email,
}

/// The names with realistic values, lower case.
static KNOWN: [(&str, Source); 26] = [
    ("name", Source::Person),
    ("biography", Source::Person),
    ("city", Source::Person),
    ("skills", Source::Person),
    ("age", Source::Person),
    ("salary", Source::Person),
    ("email", Source::Email),
    ("message", Source::Line),
    ("service", Source::Line),
    ("level", Source::Line),
    ("host", Source::Line),
    ("status", Source::Line),
    ("duration", Source::Line),
    ("time", Source::Line),
    ("title", Source::Made(|rng| vec![some_words(rng)])),
    ("description", Source::Made(description)),
    ("tags", Source::Made(|rng| several(rng, &words::TAGS))),
    ("country", Source::Made(|rng| one(rng, &COUNTRIES))),
    ("category", Source::Made(|rng| one(rng, &dummy::CATEGORIES))),
    ("brand", Source::Made(|rng| one(rng, &dummy::BRANDS))),
    ("color", Source::Made(|rng| one(rng, &dummy::COLORS))),
    ("colour", Source::Made(|rng| one(rng, &dummy::COLORS))),
    ("price", Source::Made(price)),
    ("rating", Source::Made(rating)),
    ("year", Source::Made(|rng| number(1980 + rng.below(47)))),
    ("stock", Source::Made(|rng| number(rng.below(501)))),
];

/// One of a list, drawn with `rng`.
fn pick<T: Copy>(rng: &mut Rng, items: &[T]) -> T {
    items[rng.below(items.len() as u64) as usize]
}

fn number(n: u64) -> Vec<String> {
    vec![n.to_string()]
}

fn one(rng: &mut Rng, items: &[&str]) -> Vec<String> {
    vec![pick(rng, items).to_owned()]
}

/// One to [`MAX_TAGS`] different values of `items`, which has at least that many.
fn several(rng: &mut Rng, items: &[&str]) -> Vec<String> {
    let mut left = items.to_vec();
    let count = 1 + rng.below(MAX_TAGS as u64);
    (0..count)
        .map(|_| {
            let at = rng.below(left.len() as u64) as usize;
            left.swap_remove(at).to_owned()
        })
        .collect()
}

/// Three to six words with inflected forms, so that stemming and phrases match.
fn some_words(rng: &mut Rng) -> String {
    let count = 3 + rng.below(4);
    words::words(rng, count).join(" ")
}

fn description(rng: &mut Rng) -> Vec<String> {
    let sentences: Vec<String> = (0..1 + rng.below(2))
        .map(|_| words::sentence(rng))
        .collect();
    vec![sentences.join(" ")]
}

/// 1.00 to 500.00, the low ones more often.
fn price(rng: &mut Rng) -> Vec<String> {
    vec![format!("{:.2}", 1.0 + rng.unit() * rng.unit() * 499.0)]
}

/// 1.0 to 5.0, most of them near the middle.
fn rating(rng: &mut Rng) -> Vec<String> {
    vec![format!("{:.1}", 1.0 + (rng.unit() + rng.unit()) * 2.0)]
}

/// The entry of [`KNOWN`] for a field: that of the whole name, or of a part of it between `_`, `-`
/// or `.`. The last part says most (`unit_price`), and `name` the least (`city_name`).
fn known(field: &str) -> Option<&'static (&'static str, Source)> {
    let field = field.to_lowercase();
    let find = |part: &str| KNOWN.iter().find(|(name, _)| *name == part);
    let parts = || field.rsplit(['_', '-', '.']);
    find(&field)
        .or_else(|| parts().filter(|part| *part != "name").find_map(find))
        .or_else(|| parts().find_map(find))
}

/// What every field of a row reads from: the row's number, and what is made once for all of them.
struct Context {
    seed: u64,
    n: u64,
    person: OnceCell<Fields>,
    line: OnceCell<Fields>,
}

impl Context {
    fn person(&self, name: &str) -> Option<&str> {
        let made = || people::document(self.seed, self.n);
        value_of(self.person.get_or_init(made), name)
    }

    fn line(&self, name: &str) -> Option<&str> {
        let made = || logs::document(self.seed, self.n);
        value_of(self.line.get_or_init(made), name)
    }

    /// The values of a known name; empty when there are none.
    fn values(&self, (name, source): &(&str, Source), rng: &mut Rng) -> Vec<String> {
        let split = |value: &str| value.split(',').map(str::to_owned).collect();
        match source {
            // Only the skills are a list; a biography has commas of its own.
            Source::Person if *name == "skills" => self.person(name).map(split).unwrap_or_default(),
            Source::Person => self.person(name).map(str::to_owned).into_iter().collect(),
            Source::Line => self.line(name).map(str::to_owned).into_iter().collect(),
            Source::Made(make) => make(rng),
            Source::Email => {
                let address = |name: &str| {
                    let user = name.to_lowercase().replace(' ', ".");
                    format!("{user}@example.com")
                };
                self.person("name").map(address).into_iter().collect()
            }
        }
    }
}

fn value_of<'a>(fields: &'a Fields, name: &str) -> Option<&'a str> {
    let field = fields.iter().find(|(field, _)| *field == name);
    field.map(|(_, value)| value.as_str())
}

/// The strictest type of the index fields that read a hash field: a value that a numeric field
/// cannot read keeps the whole hash out of the index.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Text,
    Tag,
    Numeric,
}

/// One hash field of the rows, with what all index fields that read it need.
struct Slot {
    name: String,
    kind: Kind,
    /// The separators of its tag fields; no value holds one of them.
    separators: Vec<char>,
    /// It may be left out.
    may_miss: bool,
    /// Its value may be empty.
    may_be_empty: bool,
    known: Option<&'static (&'static str, Source)>,
    /// The language of its texts, if that is not English.
    language: Option<Language>,
    /// A number made of the name, so that each field draws its own values.
    hash: u64,
}

impl Slot {
    fn new(name: &str) -> Self {
        // FNV-1a.
        let hash = name.bytes().fold(0xCBF2_9CE4_8422_2325, |hash: u64, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01B3)
        });
        Self {
            name: name.to_owned(),
            kind: Kind::Text,
            separators: Vec::new(),
            may_miss: false,
            may_be_empty: true,
            known: known(name),
            language: None,
            hash,
        }
    }

    /// Takes in what one more index field needs, whose text `analyzer` reads.
    fn add(&mut self, field: &FieldJson, analyzer: Option<&str>) {
        let kind = match field.kind.as_deref() {
            Some("numeric") => Kind::Numeric,
            Some("tag") => Kind::Tag,
            _ => Kind::Text,
        };
        self.kind = self.kind.max(kind);
        self.language = self.language.or_else(|| Language::of(analyzer?));
        if kind == Kind::Tag {
            let separator = field.separator.chars().next().unwrap_or(',');
            if !self.separators.contains(&separator) {
                self.separators.push(separator);
            }
        }
        self.may_miss |= field.index_missing;
        self.may_be_empty &= field.index_empty && kind != Kind::Numeric;
    }

    /// The text in the language of the field; `None` for an English one, and for a name whose values
    /// are no texts, such as `city`.
    fn in_its_language(&self, rng: &mut Rng) -> Option<String> {
        let language = self.language.filter(|_| self.kind == Kind::Text)?;
        match self.known.map(|(name, _)| *name) {
            None | Some("title") => Some(language.title(rng)),
            Some("description" | "biography" | "message") => Some(language.description(rng)),
            Some(_) => None,
        }
    }

    fn value(&self, row: &Context) -> String {
        let mut rng = Rng::derived(row.seed, row.n, self.hash);
        if let Some(text) = self.in_its_language(&mut rng) {
            return text;
        }
        let known = self
            .known
            .map_or_else(Vec::new, |entry| row.values(entry, &mut rng));
        match self.kind {
            Kind::Numeric => {
                let number = known.into_iter().next().filter(|value| is_number(value));
                let number = number.unwrap_or_else(|| rng.below(1_000).to_string());
                self.number_without_separators(&number)
            }
            Kind::Tag if known.is_empty() => {
                let first = (self.hash % dummy::TAGS.len() as u64) as usize;
                let set = dummy::TAGS.iter().cycle().skip(first).take(TAG_SET);
                self.tags(several(&mut rng, &set.copied().collect::<Vec<_>>()))
            }
            Kind::Tag => self.tags(known),
            Kind::Text if known.is_empty() => some_words(&mut rng),
            Kind::Text => known.join(", "),
        }
    }

    /// The values of a tag field, joined. With several separators there is only one value,
    /// because each of the fields splits at its own.
    fn tags(&self, values: Vec<String>) -> String {
        let most = if self.separators.len() > 1 {
            1
        } else {
            MAX_TAGS
        };
        let mut tags: Vec<String> = Vec::new();
        for value in values {
            let tag = self.without_separators(&value);
            if !tag.is_empty() && !tags.contains(&tag) && tags.len() < most {
                tags.push(tag);
            }
        }
        if tags.is_empty() {
            let free = ('a'..='z').find(|c| !self.separators.contains(c));
            tags.extend(free.map(String::from));
        }
        let separator = self.separators.first().copied().unwrap_or(',');
        tags.join(&separator.to_string())
    }

    /// The text with no separator in it: `patient care` becomes `patient_care` when it is a space.
    fn without_separators(&self, text: &str) -> String {
        if is_number(text) {
            return self.number_without_separators(text);
        }
        let taken = |c: &char| self.separators.contains(c);
        text.chars()
            .filter_map(|c| match c {
                ' ' if taken(&c) => Some('_').filter(|c| !taken(c)),
                _ => Some(c).filter(|c| !taken(c)),
            })
            .collect()
    }

    /// Another number where the separator is a digit, a whole one where it is the point.
    fn number_without_separators(&self, number: &str) -> String {
        let taken = |c: &char| self.separators.contains(c);
        let whole = number.split('.').next().unwrap_or(number);
        let number = if taken(&'.') { whole } else { number };
        let free = ('0'..='9').find(|c| !taken(c)).unwrap_or('0');
        let digit = |c: char| if taken(&c) { free } else { c };
        number.chars().map(digit).collect()
    }
}

fn is_number(text: &str) -> bool {
    text.parse::<f64>().is_ok_and(f64::is_finite)
}

/// The generator of the rows of an index.
///
/// - A row has the hash fields that the index reads, never an alias, and nothing else.
/// - A field with languages is one hash field for each of them (`title.en`), never `title` itself.
/// - The value follows the name of the field (`city`, `unit_price`), as far as the type can hold
///   it; a name that is not known, or does not fit, gets a value of the type.
/// - A text (`title`, `description` or a name that is not known) is Spanish or Japanese in a field
///   with the analyzer `spanish` or `japanese`, else English.
/// - Where several index fields read one hash field, the value fits all of them.
/// - A tag field gets one to three values. One row in ten leaves out a field with
///   `index_missing`, and one in ten has an empty value in a field with `index_empty`, but some
///   field always has a value. A changed row has a value in every field, because a field that it
///   left out would keep its old value.
///
/// ```
/// use rations_playground::dataset::generate::Rows;
/// use rations_playground::lab::index::FieldJson;
///
/// let field = |name: &str, kind: &str| FieldJson {
///     name: name.into(),
///     kind: Some(kind.into()),
///     ..FieldJson::default()
/// };
/// let rows = Rows::new(&[field("title", "text"), field("unit_price", "numeric")]);
/// let row = rows.row(1, 0, 0);
/// assert_eq!(row[0].0, "title");
/// assert!(row[1].1.parse::<f64>().is_ok());
/// assert_eq!(row, rows.row(1, 0, 0));
/// ```
pub struct Rows {
    slots: Vec<Slot>,
}

impl Rows {
    /// Row `n` as the hash `<prefix><n>`; see [`Rows::row`].
    fn hash(&self, prefix: &str, seed: u64, n: u64, version: u64) -> Document {
        let field = |(name, value): (String, String)| pb::Field {
            name,
            value: value.into_bytes(),
        };
        Document {
            key: format!("{prefix}{n}"),
            fields: self.row(seed, n, version).into_iter().map(field).collect(),
            line: None,
        }
    }

    /// The generator for the fields of an index.
    pub fn new(fields: &[FieldJson]) -> Self {
        let mut slots: Vec<Slot> = Vec::new();
        for field in fields {
            let version = |language: &LanguageJson| {
                let name = format!("{}.{}", field.name, language.code);
                (name, Some(language.analyzer.clone()))
            };
            let names = if field.languages.is_empty() {
                vec![(field.name.clone(), field.analyzer.clone())]
            } else {
                field.languages.iter().map(version).collect()
            };
            for (name, analyzer) in names {
                let at = slots.iter().position(|slot| slot.name == name);
                let at = at.unwrap_or_else(|| {
                    slots.push(Slot::new(&name));
                    slots.len() - 1
                });
                slots[at].add(field, analyzer.as_deref());
            }
        }
        Self { slots }
    }

    /// Row `n` of the data set `seed`, name and value of each field. Version 0 is a new row,
    /// another version what it is after a change. The same numbers always give the same row.
    pub fn row(&self, seed: u64, n: u64, version: u64) -> Vec<(String, String)> {
        let seed = if version == 0 {
            seed
        } else {
            Rng::derived(seed, version, 0).next_u64()
        };
        let context = Context {
            seed,
            n,
            person: OnceCell::new(),
            line: OnceCell::new(),
        };
        let mut slots: Vec<&Slot> = self.slots.iter().collect();
        let mut empty = None;
        if version == 0 {
            let mut rng = Rng::derived(seed, n, u64::MAX);
            if let Some(at) = one_in_ten(&mut rng, &slots, |slot| slot.may_miss) {
                slots.remove(at);
            }
            empty = one_in_ten(&mut rng, &slots, |slot| slot.may_be_empty);
        }
        let value = |(at, slot): (usize, &Slot)| {
            let value = if empty == Some(at) {
                String::new()
            } else {
                slot.value(&context)
            };
            (slot.name.clone(), value)
        };
        slots.into_iter().enumerate().map(value).collect()
    }
}

/// In one row of ten, the place of a field that `may` go without a value; never the only field.
fn one_in_ten(rng: &mut Rng, slots: &[&Slot], may: fn(&Slot) -> bool) -> Option<usize> {
    let places: Vec<usize> = (0..slots.len()).filter(|&at| may(slots[at])).collect();
    (rng.below(10) == 0 && slots.len() > 1 && !places.is_empty()).then(|| pick(rng, &places))
}

/// Body of `POST /api/datasets/generate/preview`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PreviewBody {
    /// The index whose fields the rows get.
    pub index: Option<String>,
    /// The fields themselves, instead of an index.
    #[serde(deserialize_with = "crate::lab::optional_objects")]
    pub fields: Option<Vec<FieldJson>>,
    /// The language of the index that will have the `fields`; absent or empty means english.
    pub language: String,
    /// The seed of the generator (default 1).
    pub seed: Option<u64>,
}

/// Body of `POST /api/datasets/generate/load`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadBody {
    /// The index whose fields the rows get; required.
    pub index: String,
    /// The key prefix; absent means that of the index, when it has exactly one.
    pub prefix: Option<String>,
    /// How many rows (default 1000).
    pub count: Option<u64>,
    /// The seed of the generator (default 1).
    pub seed: Option<u64>,
    /// Force the background (`true`) or the inline (`false`) mode.
    pub background: Option<bool>,
}

/// Body of `POST /api/datasets/generate/churn`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChurnBody {
    /// The index whose fields the rows get; required.
    pub index: String,
    /// The key prefix; absent means that of the index, when it has exactly one.
    pub prefix: Option<String>,
    /// The share of the rows to change, 0 to 1 (default 0.1).
    pub update_share: Option<f64>,
    /// How many rows to add (default 1000).
    pub add: Option<u64>,
    /// How many random rows to delete (default 500).
    pub delete: Option<u64>,
    /// The seed of the generator (default 1).
    pub seed: Option<u64>,
}

/// The routes, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new()
        .route("/api/datasets/generate/preview", post(preview))
        .route("/api/datasets/generate/load", post(load))
        .route("/api/datasets/generate/churn", post(churn))
}

type Svc = State<Arc<DataService>>;

/// The generator for an index and the prefixes that it covers (none means every key), as the
/// server has them now.
async fn rows_of(service: &DataService, index: &str) -> LabResult<(Rows, Vec<String>)> {
    if index.is_empty() {
        return Err(DataError::Bad("index is required".into()));
    }
    let request = pb::GetIndexRequest { name: index.into() };
    let index = service.rations().get_index(request).await?.into_inner();
    if index.fields.is_empty() {
        let text = format!("the index {} has no fields, so no rows fit it", index.name);
        return Err(DataError::Bad(text));
    }
    let fields: Vec<FieldJson> = index.fields.iter().map(FieldJson::from_pb).collect();
    Ok((Rows::new(&fields), identity(index.prefixes)))
}

/// The prefix to write under: the one asked for if the index covers it, or its only one.
fn prefix_for(prefixes: Vec<String>, asked: Option<String>) -> LabResult<String> {
    let covers = |asked: &String| {
        prefixes.is_empty() || prefixes.iter().any(|prefix| asked.starts_with(prefix))
    };
    let problem = match asked {
        Some(asked) if asked.is_empty() => "prefix must not be empty".to_owned(),
        Some(asked) if covers(&asked) => return Ok(asked),
        Some(asked) => format!(
            "the index does not hold keys under {asked:?}, only under {}",
            prefixes.join(", ")
        ),
        None if prefixes.is_empty() => "prefix is required: the index covers every key".to_owned(),
        None => match <[String; 1]>::try_from(prefixes) {
            Ok([only]) => return Ok(only),
            Err(prefixes) => format!("prefix is required, one of {}", prefixes.join(", ")),
        },
    };
    Err(DataError::Bad(problem))
}

/// Gives `fields` the analyzers that the server shows for them in an index with this `language`: a text
/// field that is indexed and does not say how it is analyzed has that of the language. In English the
/// server shows none.
fn give_language(fields: &mut [FieldJson], language: &str) {
    let language = language.to_ascii_lowercase();
    if language.is_empty() || language == "english" {
        return;
    }
    let plain = |field: &&mut FieldJson| {
        field.kind.as_deref() == Some("text")
            && field.analyzer.is_none()
            && field.languages.is_empty()
            && !field.no_stem
            && !field.no_index
    };
    for field in fields.iter_mut().filter(plain) {
        field.analyzer = Some(language.clone());
    }
}

async fn preview(State(service): Svc, body: Bytes) -> LabResult<Json<Value>> {
    let body: PreviewBody = parse_body(&body)?;
    let rows = match (body.index, body.fields) {
        (Some(_), None) if !body.language.is_empty() => {
            let text = "language goes with fields: an index has its own";
            return Err(DataError::Bad(text.into()));
        }
        (Some(index), None) => rows_of(&service, &index).await?.0,
        (None, Some(fields)) if fields.is_empty() => {
            return Err(DataError::Bad("fields must not be empty".into()))
        }
        (None, Some(mut fields)) => {
            fields_to_pb(&fields)?;
            give_language(&mut fields, &body.language);
            Rows::new(&fields)
        }
        _ => return Err(DataError::Bad("give either index or fields".into())),
    };
    let seed = body.seed.unwrap_or(1);
    let rows: Vec<Map<String, Value>> = (0..PREVIEW_ROWS)
        .map(|n| {
            let row = rows.row(seed, n, 0).into_iter();
            row.map(|(name, value)| (name, value.into())).collect()
        })
        .collect();
    Ok(Json(json!({ "rows": rows })))
}

async fn load(State(service): Svc, body: Bytes) -> LabResult<Response> {
    let body: LoadBody = parse_body(&body)?;
    let count = body.count.unwrap_or(DEFAULT_COUNT);
    if count > SEED_MAX {
        return Err(DataError::Bad(format!("count is at most {SEED_MAX}")));
    }
    let (rows, prefixes) = rows_of(&service, &body.index).await?;
    let prefix = prefix_for(prefixes, body.prefix)?;
    let seed = body.seed.unwrap_or(1);
    let busy = service.try_busy()?;
    let highest = numbers_under(&service, &prefix).await?.into_iter().max();
    let first = highest
        .map_or(Some(0), |highest| highest.checked_add(1))
        .filter(|first| first.checked_add(count).is_some())
        .ok_or_else(|| {
            let text = format!("no numbers are left after the highest key {prefix}<number>");
            DataError::Conflict(text)
        })?;
    let work = move |service: Arc<DataService>, job| async move {
        let documents = (first..first + count).map(move |n| rows.hash(&prefix, seed, n, 0));
        write_hashes(&service, &job, documents).await
    };
    Ok(start_job(&service, busy, "seed", count, body.background, work).await)
}

async fn churn(State(service): Svc, body: Bytes) -> LabResult<Response> {
    let body: ChurnBody = parse_body(&body)?;
    let share = body.update_share.unwrap_or(0.1);
    if !(0.0..=1.0).contains(&share) {
        return Err(DataError::Bad("update_share is between 0 and 1".into()));
    }
    let add = body.add.unwrap_or(1_000);
    if add > SEED_MAX {
        return Err(DataError::Bad(format!("add is at most {SEED_MAX}")));
    }
    let delete = body.delete.unwrap_or(500);
    let (rows, prefixes) = rows_of(&service, &body.index).await?;
    let prefix = prefix_for(prefixes, body.prefix)?;
    let seed = body.seed.unwrap_or(1);
    let busy = service.try_busy()?;
    let numbers = numbers_under(&service, &prefix).await?;
    // The time makes each churn another one; version 0 is a new row.
    let version = service.now_unix_ms().max(1);
    let mut rng = Rng::derived(seed, version, 0xC4);
    let plan = plan_churn(numbers, share, add, delete, &mut rng).map_err(|reason| {
        DataError::Conflict(format!("cannot churn the keys {prefix}<number>: {reason}"))
    })?;
    let total = (plan.updates.len() + plan.deletes.len()) as u64 + add;
    let work = move |service: Arc<DataService>, job| async move {
        let (rows, of) = (&rows, prefix.as_str());
        let updates = plan.updates.into_iter();
        let updates = updates.map(move |n| rows.hash(of, seed, n, version));
        let adds = (plan.first_new..plan.first_new + add).map(move |n| rows.hash(of, seed, n, 0));
        write_hashes(&service, &job, updates.chain(adds)).await?;
        let keys: Vec<String> = plan.deletes.iter().map(|n| format!("{of}{n}")).collect();
        delete_keys(&service, &job, &keys).await
    };
    Ok(start_job(&service, busy, "churn", total, None, work).await)
}

/// The numbers of the keys `<prefix><number>` that exist.
async fn numbers_under(service: &DataService, prefix: &str) -> LabResult<Vec<u64>> {
    let mut numbers = Vec::new();
    // One call per first digit: a single reply with millions of keys is larger than a gRPC
    // message may be.
    for digit in 0..10 {
        let request = pb::ListKeysRequest {
            pattern: format!("{}{digit}*", escape_glob(prefix)),
        };
        let keys = service.rations().list_keys(request).await?;
        numbers.extend(
            keys.into_inner()
                .keys
                .iter()
                .filter_map(|key| number_of(key.strip_prefix(prefix)?)),
        );
    }
    Ok(numbers)
}

/// The number that is written as `text`; `007` is not how 7 is written.
fn number_of(text: &str) -> Option<u64> {
    let number: u64 = text.parse().ok()?;
    (number.to_string() == text).then_some(number)
}

/// What a churn will do.
#[derive(Debug)]
struct ChurnPlan {
    /// The numbers to rewrite; none of them is deleted.
    updates: Vec<u64>,
    /// The first number that is added.
    first_new: u64,
    /// The numbers to delete.
    deletes: Vec<u64>,
}

/// Draws what to delete and to change from the existing `numbers`.
fn plan_churn(
    mut numbers: Vec<u64>,
    share: f64,
    add: u64,
    delete: u64,
    rng: &mut Rng,
) -> Result<ChurnPlan, &'static str> {
    let highest = numbers
        .iter()
        .max()
        .ok_or("there are none, add rows first")?;
    let first_new = highest
        .checked_add(1)
        .filter(|first| first.checked_add(add).is_some())
        .ok_or("no numbers are left after the highest one")?;
    let deletes = usize::try_from(delete).map_or(numbers.len(), |n| n.min(numbers.len()));
    let updates = (numbers.len() as f64 * share).round() as usize;
    let chosen = (deletes + updates).min(numbers.len());
    // The first `chosen` places of a shuffle.
    for i in 0..chosen {
        let other = i + rng.below((numbers.len() - i) as u64) as usize;
        numbers.swap(i, other);
    }
    numbers.truncate(chosen);
    let updates = numbers.split_off(deletes);
    Ok(ChurnPlan {
        updates,
        first_new,
        deletes: numbers,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::dataset::example::EXAMPLES;

    fn field(name: &str, kind: &str) -> FieldJson {
        FieldJson {
            name: name.into(),
            kind: Some(kind.into()),
            ..FieldJson::default()
        }
    }

    fn tag(name: &str, separator: &str) -> FieldJson {
        FieldJson {
            separator: separator.into(),
            ..field(name, "tag")
        }
    }

    /// The values of the only field, of many rows.
    fn values(field: FieldJson) -> Vec<String> {
        let rows = Rows::new(&[field]);
        (0..300).map(|n| rows.row(1, n, 0).remove(0).1).collect()
    }

    #[test]
    fn rows_fit_their_fields() {
        let names: Vec<&str> = KNOWN.iter().map(|(name, _)| *name).collect();
        for name in names.iter().copied().chain(["mood", "", "x y"]) {
            for value in values(field(name, "numeric")) {
                assert!(is_number(&value), "{name}: {value}");
            }
            assert!(values(field(name, "text")).iter().all(|v| !v.is_empty()));
            for separator in (0x20..0x7F).map(|byte| char::from(byte).to_string()) {
                let mut most = 0;
                for value in values(tag(name, &separator)) {
                    // A value that held the separator would give more parts, or empty ones.
                    let tags: Vec<&str> = value.split(&separator).collect();
                    assert!(tags.len() <= 3, "{name} {separator:?}: {value}");
                    let kinds: BTreeSet<&str> = tags.iter().copied().collect();
                    assert_eq!(kinds.len(), tags.len(), "{name} {separator:?}: {value}");
                    assert!(!kinds.contains(""), "{name} {separator:?}: {value}");
                    most = most.max(tags.len());
                }
                let list = !names.contains(&name) || ["skills", "tags"].contains(&name);
                assert_eq!(most, if list { 3 } else { 1 }, "{name} {separator:?}");
            }
        }
        // No separator means a comma, and a field that is not indexed gets a value too.
        assert!(values(field("tags", "tag")).iter().any(|v| v.contains(',')));
        let unindexed = FieldJson {
            no_index: true,
            ..field("tags", "tag")
        };
        assert!(values(unindexed).iter().all(|v| !v.is_empty()));
    }

    #[test]
    fn one_row_in_ten_goes_without_a_value() {
        let loose = |name: &str, kind| FieldJson {
            index_missing: true,
            index_empty: true,
            ..field(name, kind)
        };
        // The only field of an index always has a value.
        assert!(values(loose("title", "text")).iter().all(|v| !v.is_empty()));

        let rows = Rows::new(&[loose("title", "text"), loose("tags", "tag")]);
        let rows: Vec<_> = (0..2_000).map(|n| rows.row(1, n, 0)).collect();
        let missing = rows.iter().filter(|row| row.len() == 1).count();
        let is_empty = |row: &&Vec<(String, String)>| row.iter().any(|(_, value)| value.is_empty());
        let empty = rows.iter().filter(is_empty).count();
        assert!((140..260).contains(&missing), "{missing}");
        assert!((140..260).contains(&empty), "{empty}");
        assert!(rows
            .iter()
            .all(|row| row.iter().any(|(_, value)| !value.is_empty())));

        // A changed row has them all.
        let rows = Rows::new(&[loose("title", "text"), loose("tags", "tag")]);
        for row in (0..500).map(|n| rows.row(1, n, 9)) {
            assert!(row.len() == 2 && row.iter().all(|(_, value)| !value.is_empty()));
        }

        // A numeric field cannot read an empty value, and without the options nothing is left out.
        let rows = Rows::new(&[loose("n", "numeric"), field("title", "text")]);
        for row in (0..500).map(|n| rows.row(1, n, 0)) {
            assert!(row.iter().all(|(_, value)| !value.is_empty()), "{row:?}");
            assert_eq!(row[row.len() - 1].0, "title");
        }
    }

    #[test]
    fn a_text_is_in_the_language_of_its_analyzer() {
        let read_by = |name: &str, analyzer: &str| FieldJson {
            analyzer: Some(analyzer.into()),
            ..field(name, "text")
        };
        let kana = |text: &String| text.chars().any(|c| ('\u{3041}'..='\u{30ff}').contains(&c));
        let engine = rations::engine::Rations::new(rations::db::Config::default());
        // The words of the lists come in several forms, which have one stem.
        let stems = |text: &String| {
            let spanish = rations::analyzer::AnalyzerRef::Builtin("spanish".into());
            let terms = engine.analyze(spanish, text.as_bytes()).unwrap();
            let stems = terms.into_iter().filter(|term| term.text[0] == b'+');
            stems.map(|term| term.text).collect::<Vec<_>>()
        };
        for name in ["title", "description", "biography", "message", "mood"] {
            let spanish = values(read_by(name, "spanish"));
            for word in ["Zapato ", "zapato ", "Zapatos", "zapatos"] {
                let has = |text: &&String| text.contains(word);
                for text in spanish.iter().filter(has) {
                    assert!(stems(text).contains(&b"+zapat".to_vec()), "{text}");
                }
            }
            assert!(spanish.iter().any(|v| v.to_lowercase().contains("zapatos")));
            assert!(values(read_by(name, "japanese")).iter().all(kana), "{name}");
            let english = values(field(name, "text"));
            assert!(english.iter().all(|text| text.is_ascii()), "{name}");
            assert_eq!(values(read_by(name, "standard")), english, "{name}");
        }
        // The versions of a field, each in its own; names and numbers are no texts.
        let version = |code: &str, analyzer: &str| LanguageJson {
            code: code.into(),
            analyzer: analyzer.into(),
        };
        let title = FieldJson {
            languages: vec![version("en", "english"), version("ja", "japanese")],
            ..field("title", "text")
        };
        let rows = Rows::new(&[title]);
        for (name, value) in (0..50).flat_map(|n| rows.row(1, n, 0)) {
            assert_eq!(kana(&value), name == "title.ja", "{name}: {value}");
        }
        for name in ["city", "price", "email"] {
            let plain = values(field(name, "text"));
            assert_eq!(values(read_by(name, "japanese")), plain, "{name}");
        }
        // A tag field that reads the same hash field needs its own kind of value.
        let rows = Rows::new(&[read_by("mood", "spanish"), field("mood", "tag")]);
        let tags =
            |(_, value): &(String, String)| value.split(',').all(|v| dummy::TAGS.contains(&v));
        assert!((0..50).all(|n| rows.row(1, n, 0).iter().all(tags)));
    }

    #[test]
    fn rows_are_deterministic() {
        let fields = [
            field("title", "text"),
            tag("mood", ";"),
            field("n", "numeric"),
        ];
        let rows = Rows::new(&fields);
        for n in 0..200 {
            let row = rows.row(7, n, 0);
            assert_eq!(row, Rows::new(&fields).row(7, n, 0));
            for other in [rows.row(7, n, 1), rows.row(8, n, 0), rows.row(7, n + 1, 0)] {
                assert_ne!(row, other);
            }
        }
    }

    #[test]
    fn known_names_get_fitting_values() {
        let cities: BTreeSet<String> = (0..300)
            .map(|n| people::document(9, n)[2].1.clone())
            .collect();
        for name in ["city", "City", "home-city", "city_name", "address.city"] {
            for kind in ["text", "tag"] {
                let got = values(field(name, kind));
                assert!(got.iter().all(|v| cities.contains(v)), "{name} {kind}");
            }
        }
        assert!(values(field("city", "numeric"))
            .iter()
            .all(|v| is_number(v)));
        for name in ["price", "unit_price", "PRICE"] {
            for kind in ["numeric", "text", "tag"] {
                for value in values(field(name, kind)) {
                    let price: f64 = value.parse().unwrap();
                    assert!((1.0..=500.0).contains(&price), "{name} {kind}: {value}");
                }
            }
        }
        assert!(values(field("year", "numeric"))
            .iter()
            .all(|v| (1980..=2026).contains(&v.parse::<u32>().unwrap())));
        for name in ["email", "country", "brand", "category", "color", "stock"] {
            assert!(known(name).is_some(), "{name}");
        }
        // Only a whole part counts.
        assert!(known("capacity").is_none());
    }

    #[test]
    fn the_example_fields_are_known_names() {
        for example in &EXAMPLES {
            let id = example.id;
            for field in example.index()["fields"].as_array().unwrap() {
                let name = field["name"].as_str().unwrap();
                assert!(KNOWN.iter().any(|(known, _)| *known == name), "{id} {name}");
            }
        }
    }

    #[test]
    fn unknown_names_follow_the_type() {
        assert!(values(field("mood", "numeric"))
            .iter()
            .all(|v| is_number(v)));
        for text in values(field("mood", "text")) {
            assert!((3..=6).contains(&text.split(' ').count()), "{text}");
        }
        let set = |name| -> BTreeSet<String> {
            let values = values(field(name, "tag"));
            let tags = values.iter().flat_map(|v| v.split(',').map(str::to_owned));
            tags.collect()
        };
        assert_eq!(set("mood").len(), TAG_SET);
        assert_ne!(set("mood"), set("shape"));
    }

    #[test]
    fn a_shared_hash_field_fits_every_type() {
        let named = |alias: &str, field: FieldJson| FieldJson {
            alias: alias.into(),
            ..field
        };
        let one_field = |fields: &[FieldJson]| -> Vec<String> {
            let rows = Rows::new(fields);
            let row = |n| {
                let mut row = rows.row(1, n, 0);
                assert_eq!(row.len(), 1);
                let (name, value) = row.remove(0);
                assert_eq!(name, "city", "the key is the hash field, not the alias");
                value
            };
            (0..300).map(row).collect()
        };
        let text = named("words", field("city", "text"));
        let number = named("n", field("city", "numeric"));
        // In any order: a number for all three, whatever the separator of the tag.
        for separator in [",", ".", "1", "0"] {
            let tag = named("t", tag("city", separator));
            for value in one_field(&[text.clone(), tag.clone(), number.clone()])
                .into_iter()
                .chain(one_field(&[number.clone(), tag, text.clone()]))
            {
                assert!(is_number(&value), "{value}");
                assert!(!value.contains(separator), "{separator}: {value}");
            }
        }
        // A tag and a text: the value of a tag. Two tags: one value that neither splits.
        let tags = one_field(&[text, tag("city", "e")]);
        assert!(tags.iter().all(|v| !v.contains('e') && !is_number(v)));
        let tags = one_field(&[tag("city", "e"), named("t", tag("city", "o"))]);
        assert!(tags
            .iter()
            .all(|v| !v.contains(['e', 'o']) && !v.is_empty()));
        // One of them that wants a value is enough for no empty ones.
        let loose = FieldJson {
            index_empty: true,
            ..field("mood", "text")
        };
        let rows = Rows::new(&[loose, field("mood", "tag"), field("title", "text")]);
        assert!((0..300).all(|n| rows.row(1, n, 0).iter().all(|(_, v)| !v.is_empty())));
    }

    #[test]
    fn the_prefix_is_one_the_index_covers() {
        let pick = |prefixes: &[&str], asked: Option<&str>| {
            let prefixes = prefixes.iter().map(|p| (*p).to_owned()).collect();
            prefix_for(prefixes, asked.map(str::to_owned)).ok()
        };
        assert_eq!(pick(&["a:"], None).as_deref(), Some("a:"));
        assert_eq!(pick(&["a:", "b:"], Some("b:")).as_deref(), Some("b:"));
        assert_eq!(pick(&["a:"], Some("a:old:")).as_deref(), Some("a:old:"));
        assert_eq!(pick(&[], Some("x")).as_deref(), Some("x"));
        for (prefixes, asked) in [
            (&["a:", "b:"][..], None),
            (&[], None),
            (&["a:"], Some("")),
            (&["a:"], Some("a")),
            (&["a:"], Some("b:")),
        ] {
            assert_eq!(pick(prefixes, asked), None, "{prefixes:?} {asked:?}");
        }
    }

    #[test]
    fn a_churn_plan_takes_the_asked_numbers_once() {
        let numbers: Vec<u64> = (0..100).map(|n| n * 3).collect();
        let plan = |share, delete| {
            plan_churn(numbers.clone(), share, 5, delete, &mut Rng::new(1)).unwrap()
        };
        let p = plan(0.29, 10);
        assert_eq!(
            (p.updates.len(), p.deletes.len(), p.first_new),
            (29, 10, 298)
        );
        let all: BTreeSet<u64> = p.updates.into_iter().chain(p.deletes).collect();
        assert_eq!(all.len(), 39);
        assert!(all.iter().all(|n| numbers.contains(n)));
        // What is deleted is not changed too, and no more goes than there is.
        let p = plan(1.0, 10);
        assert_eq!((p.updates.len(), p.deletes.len()), (90, 10));
        let p = plan(1.0, u64::MAX);
        assert_eq!((p.updates.len(), p.deletes.len()), (0, 100));

        let rng = &mut Rng::new(1);
        assert!(plan_churn(vec![], 0.5, 1, 1, rng).is_err());
        assert!(plan_churn(vec![u64::MAX - 1], 0.5, 2, 0, rng).is_err());
    }

    #[test]
    fn only_plain_numbers_count() {
        assert_eq!(number_of("0"), Some(0));
        assert_eq!(number_of("120"), Some(120));
        for text in ["", "007", "+7", "1a", "1:2", "99999999999999999999"] {
            assert_eq!(number_of(text), None, "{text}");
        }
    }
}
