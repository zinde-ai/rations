//! The analyze route of the Search lab, and analyzers as JSON (see [`super`] for the conventions).
//!
//! `POST /api/lab/analyze` answers the terms an analyzer makes of a text; nothing is stored:
//!
//! ```json
//! { "analyzer": {"builtin": "english"}, "text": "Running shoes" }
//! ```
//!
//! `analyzer` ([`AnalyzerRefJson`]) is one of
//!
//! - `{"builtin": "english"}`: a built-in analyzer (`english`, `standard`, `keyword` or another
//!   language, such as `spanish` or `chinese`);
//! - `{"index": {"index": "shop", "name": "prefixes"}}`: by the name the text fields of an index use;
//! - `{"inline": {"tokenizer": ..., "filters": [...]}}`: a definition given in place.
//!
//! A definition ([`DefinitionJson`]) has a `tokenizer` and the `filters` that run on its terms in
//! order (`"lowercase"`, `"english_stopwords"`, `"english_stem"`, `"fold_accents"`; `filters` may be left out). The
//! tokenizer is `"standard"`, `"keyword"`, `{"ngram": {"min": 2, "max": 3}}`,
//! `{"edge_ngram": {"min": 2, "max": 4}}`, `{"regex_split": {"pattern": "[-_/]+"}}` or
//! `{"regex_capture": {"pattern": "(\\w+)@", "group": 1}}`.
//!
//! The answer is `{"terms": [{"text", "position", "start", "end"}]}`, in the order of the text.
//! `start` and `end` are where the word of the term stands, in bytes of the UTF-8 text.
//!
//! A missing `text` is a 400 before any call. Sizes, patterns and names are for the server to
//! check, so a wrong one is its `InvalidArgument` text, and an unknown index its `NotFound`.

use std::sync::Arc;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use rations_server::pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::search::invalid;
use super::{parse_body, LabResult};
use crate::data::DataService;

/// The sizes of the grams of a word, in characters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GramSizesJson {
    /// The shortest gram.
    pub min: u32,
    /// The longest gram.
    pub max: u32,
}

/// The pattern of `regex_split`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RegexSplitJson {
    /// Its matches separate the terms.
    pub pattern: String,
}

/// The pattern of `regex_capture`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RegexCaptureJson {
    /// The pattern to find.
    pub pattern: String,
    /// The group whose text is the term; 0 (also when absent) is the whole match.
    pub group: u32,
}

/// What cuts a text into terms.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenizerJson {
    /// Words, split at white space and punctuation.
    Standard,
    /// The whole text is one term.
    Keyword,
    /// Every run of characters of these sizes inside each word.
    #[serde(deserialize_with = "super::object")]
    Ngram(GramSizesJson),
    /// Only the runs from the start of the word.
    #[serde(deserialize_with = "super::object")]
    EdgeNgram(GramSizesJson),
    /// The text between the matches of a pattern.
    #[serde(deserialize_with = "super::object")]
    RegexSplit(RegexSplitJson),
    /// Each match of a group of a pattern.
    #[serde(deserialize_with = "super::object")]
    RegexCapture(RegexCaptureJson),
}

/// A step that rewrites, drops or adds terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterJson {
    /// Writes every term in lower case.
    Lowercase,
    /// Drops the English stopwords.
    EnglishStopwords,
    /// Adds the English stem of a term.
    EnglishStem,
    /// Removes the accents of Latin letters.
    FoldAccents,
}

/// What an analyzer does with a text.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DefinitionJson {
    /// Makes the first terms; the server refuses a definition without one.
    pub tokenizer: Option<TokenizerJson>,
    /// They run on the terms in this order.
    pub filters: Vec<FilterJson>,
}

/// A custom analyzer of an index.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NamedAnalyzerJson {
    /// The name its text fields use.
    pub name: String,
    /// What it does; the server refuses an analyzer without it.
    #[serde(deserialize_with = "super::option_object")]
    pub definition: Option<DefinitionJson>,
}

/// An analyzer by the name that the text fields of an index use.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexAnalyzerJson {
    /// An index name or an alias.
    pub index: String,
    /// The name of the analyzer.
    pub name: String,
}

/// Which analyzer a call uses.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnalyzerRefJson {
    /// A built-in analyzer by its name.
    Builtin(String),
    /// An analyzer of an index.
    #[serde(deserialize_with = "super::object")]
    Index(IndexAnalyzerJson),
    /// A definition given in place.
    #[serde(deserialize_with = "super::object")]
    Inline(DefinitionJson),
}

impl From<GramSizesJson> for pb::GramSizes {
    fn from(GramSizesJson { min, max }: GramSizesJson) -> Self {
        Self { min, max }
    }
}

impl From<DefinitionJson> for pb::AnalyzerDefinition {
    fn from(definition: DefinitionJson) -> Self {
        use pb::analyzer_tokenizer::Kind;
        let kind = definition.tokenizer.map(|tokenizer| match tokenizer {
            TokenizerJson::Standard => Kind::Standard(true),
            TokenizerJson::Keyword => Kind::Keyword(true),
            TokenizerJson::Ngram(sizes) => Kind::Ngram(sizes.into()),
            TokenizerJson::EdgeNgram(sizes) => Kind::EdgeNgram(sizes.into()),
            TokenizerJson::RegexSplit(RegexSplitJson { pattern }) => {
                Kind::RegexSplit(pb::RegexSplit { pattern })
            }
            TokenizerJson::RegexCapture(RegexCaptureJson { pattern, group }) => {
                Kind::RegexCapture(pb::RegexCapture { pattern, group })
            }
        });
        let filter = |filter: FilterJson| match filter {
            FilterJson::FoldAccents => pb::AnalyzerFilter::FoldAccents.into(),
            FilterJson::Lowercase => pb::AnalyzerFilter::Lowercase.into(),
            FilterJson::EnglishStopwords => pb::AnalyzerFilter::EnglishStopwords.into(),
            FilterJson::EnglishStem => pb::AnalyzerFilter::EnglishStem.into(),
        };
        Self {
            tokenizer: Some(pb::AnalyzerTokenizer { kind }),
            filters: definition.filters.into_iter().map(filter).collect(),
        }
    }
}

impl From<pb::AnalyzerDefinition> for DefinitionJson {
    fn from(definition: pb::AnalyzerDefinition) -> Self {
        use pb::analyzer_tokenizer::Kind;
        let sizes = |pb::GramSizes { min, max }| GramSizesJson { min, max };
        let kind = definition.tokenizer.and_then(|tokenizer| tokenizer.kind);
        let tokenizer = kind.map(|kind| match kind {
            Kind::Standard(_) => TokenizerJson::Standard,
            Kind::Keyword(_) => TokenizerJson::Keyword,
            Kind::Ngram(given) => TokenizerJson::Ngram(sizes(given)),
            Kind::EdgeNgram(given) => TokenizerJson::EdgeNgram(sizes(given)),
            Kind::RegexSplit(pb::RegexSplit { pattern }) => {
                TokenizerJson::RegexSplit(RegexSplitJson { pattern })
            }
            Kind::RegexCapture(pb::RegexCapture { pattern, group }) => {
                TokenizerJson::RegexCapture(RegexCaptureJson { pattern, group })
            }
        });
        let filter = |filter: i32| match pb::AnalyzerFilter::try_from(filter) {
            Ok(pb::AnalyzerFilter::FoldAccents) => Some(FilterJson::FoldAccents),
            Ok(pb::AnalyzerFilter::Lowercase) => Some(FilterJson::Lowercase),
            Ok(pb::AnalyzerFilter::EnglishStopwords) => Some(FilterJson::EnglishStopwords),
            Ok(pb::AnalyzerFilter::EnglishStem) => Some(FilterJson::EnglishStem),
            Ok(pb::AnalyzerFilter::Unspecified) | Err(_) => None,
        };
        Self {
            tokenizer,
            filters: definition.filters.into_iter().filter_map(filter).collect(),
        }
    }
}

impl From<NamedAnalyzerJson> for pb::NamedAnalyzer {
    fn from(named: NamedAnalyzerJson) -> Self {
        Self {
            name: named.name,
            definition: named.definition.map(Into::into),
        }
    }
}

impl From<pb::NamedAnalyzer> for NamedAnalyzerJson {
    fn from(named: pb::NamedAnalyzer) -> Self {
        Self {
            name: named.name,
            definition: named.definition.map(Into::into),
        }
    }
}

impl From<AnalyzerRefJson> for pb::AnalyzerRef {
    fn from(analyzer: AnalyzerRefJson) -> Self {
        use pb::analyzer_ref::Kind;
        let kind = match analyzer {
            AnalyzerRefJson::Builtin(name) => Kind::Builtin(name),
            AnalyzerRefJson::Index(IndexAnalyzerJson { index, name }) => {
                Kind::Index(pb::IndexAnalyzer { index, name })
            }
            AnalyzerRefJson::Inline(definition) => Kind::Inline(definition.into()),
        };
        Self { kind: Some(kind) }
    }
}

/// Body of `POST /api/lab/analyze`.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AnalyzeBody {
    /// The analyzer; the server refuses a call without one.
    pub analyzer: Option<AnalyzerRefJson>,
    /// The text; required, and it may be empty.
    pub text: Option<String>,
}

/// The analyze route, to be merged into [`super::router`].
pub(crate) fn routes() -> Router<Arc<DataService>> {
    Router::new().route("/api/lab/analyze", post(analyze))
}

async fn analyze(
    State(service): State<Arc<DataService>>,
    body: axum::body::Bytes,
) -> LabResult<Json<Value>> {
    let body: AnalyzeBody = parse_body(&body)?;
    let text = body.text.ok_or_else(|| invalid("a text is required"))?;
    let request = pb::AnalyzeRequest {
        analyzer: body.analyzer.map(Into::into),
        text: text.into_bytes(),
    };
    let reply = service.rations().analyze(request).await?.into_inner();
    let terms: Vec<Value> = reply
        .terms
        .iter()
        .map(|term| {
            json!({
                "text": String::from_utf8_lossy(&term.text),
                "position": term.position,
                "start": term.start,
                "end": term.end,
            })
        })
        .collect();
    Ok(Json(json!({ "terms": terms })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_round_trips_through_the_protobuf_shape() {
        for tokenizer in [
            json!("standard"),
            json!("keyword"),
            json!({"ngram": {"min": 2, "max": 3}}),
            json!({"edge_ngram": {"min": 1, "max": 4}}),
            json!({"regex_split": {"pattern": "-"}}),
            json!({"regex_capture": {"pattern": "(a)", "group": 1}}),
        ] {
            let filters = ["lowercase", "english_stopwords", "english_stem"];
            let definition = json!({"tokenizer": tokenizer, "filters": filters});
            let named = json!({"name": "mine", "definition": definition});
            let read: NamedAnalyzerJson = serde_json::from_value(named.clone()).unwrap();
            let back = NamedAnalyzerJson::from(pb::NamedAnalyzer::from(read));
            assert_eq!(serde_json::to_value(back).unwrap(), named);
        }
    }

    #[test]
    fn a_list_or_an_unknown_name_is_refused() {
        for analyzer in [
            json!({"index": ["shop", "mine"]}),
            json!({"inline": ["standard", []]}),
            json!({"inline": {"tokenizer": {"ngram": [2, 3]}}}),
            json!({"inline": {"tokenizer": {"ngram": {"min": 2, "most": 3}}}}),
            json!({"inline": {"tokenizer": "standard", "filters": ["stem"]}}),
            json!({"other": "english"}),
        ] {
            let body = json!({"analyzer": analyzer, "text": "a"}).to_string();
            assert!(
                parse_body::<AnalyzeBody>(&body.into()).is_err(),
                "{analyzer}"
            );
        }
    }
}
