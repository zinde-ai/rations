//! The analyzers of the typed calls: their definitions in messages, the one an `AnalyzerRef` names,
//! and the call `Analyze`.

use std::sync::Arc;

use rations::analyzer::{
    Analyzer, AnalyzerDef, CompiledAnalyzer, Filter, Term, Tokenizer, MAX_ANALYZE_LEN,
};
use rations_proto::encoded_len;
use tonic::Status;

use super::refused;
use crate::commands::{index, reply};
use crate::{pb, Node};

/// The most filters an analyzer may have. Every filter reads every term again, and one takes a
/// single byte of a message.
const MAX_FILTERS: usize = 16;

/// The most custom analyzers an index may define in a call. The pattern of each is compiled, which
/// takes far more time and memory than the few bytes it is written in.
const MAX_ANALYZERS: usize = 64;

/// The largest answer to `Analyze`: what a gRPC client accepts by default.
const MAX_ANSWER_BYTES: usize = 4 << 20;

fn invalid(message: impl Into<String>) -> Status {
    Status::invalid_argument(message)
}

/// The definition in a message. Its sizes and its pattern are not checked: the library does that
/// where it runs.
fn definition(message: &pb::AnalyzerDefinition) -> Result<AnalyzerDef, Status> {
    use pb::analyzer_tokenizer::Kind;
    let tokenizer =
        match message.tokenizer.as_ref().and_then(|t| t.kind.as_ref()) {
            Some(Kind::Standard(_)) => Tokenizer::Standard,
            Some(Kind::Keyword(_)) => Tokenizer::Keyword,
            Some(Kind::Ngram(sizes)) => Tokenizer::Ngram {
                min: sizes.min,
                max: sizes.max,
            },
            Some(Kind::EdgeNgram(sizes)) => Tokenizer::EdgeNgram {
                min: sizes.min,
                max: sizes.max,
            },
            Some(Kind::RegexSplit(split)) => Tokenizer::RegexSplit {
                pattern: split.pattern.clone(),
            },
            Some(Kind::RegexCapture(capture)) => Tokenizer::RegexCapture {
                pattern: capture.pattern.clone(),
                group: capture.group,
            },
            None => return Err(invalid(
                "an analyzer needs a tokenizer: standard, keyword, ngram, edge_ngram, regex_split \
                 or regex_capture",
            )),
        };
    if message.filters.len() > MAX_FILTERS {
        return Err(invalid(format!(
            "an analyzer has {} filters: it may have at most {MAX_FILTERS}",
            message.filters.len()
        )));
    }
    let filters = message
        .filters
        .iter()
        .map(|filter| match pb::AnalyzerFilter::try_from(*filter) {
            Ok(pb::AnalyzerFilter::Lowercase) => Ok(Filter::Lowercase),
            Ok(pb::AnalyzerFilter::FoldAccents) => Ok(Filter::FoldAccents),
            Ok(pb::AnalyzerFilter::EnglishStopwords) => Ok(Filter::EnglishStopwords),
            Ok(pb::AnalyzerFilter::EnglishStem) => Ok(Filter::EnglishStem),
            Ok(pb::AnalyzerFilter::Unspecified) | Err(_) => Err(invalid(
                "an unknown filter; the filters are lowercase, english_stopwords, english_stem, fold_accents",
            )),
        })
        .collect::<Result<_, _>>()?;
    Ok(AnalyzerDef { tokenizer, filters })
}

/// The custom analyzers of an index to create, by name.
pub(super) fn custom(messages: &[pb::NamedAnalyzer]) -> Result<Vec<(String, AnalyzerDef)>, Status> {
    if messages.len() > MAX_ANALYZERS {
        return Err(invalid(format!(
            "the index defines {} analyzers: it may define at most {MAX_ANALYZERS}",
            messages.len()
        )));
    }
    messages
        .iter()
        .map(|named| {
            let definition = named
                .definition
                .as_ref()
                .ok_or_else(|| invalid("it needs a definition"))
                .and_then(definition)
                .map_err(|e| invalid(format!("analyzer {:?}: {}", named.name, e.message())))?;
            Ok((named.name.clone(), definition))
        })
        .collect()
}

/// A custom analyzer of an index as a message.
pub(super) fn named((name, definition): &(String, AnalyzerDef)) -> pb::NamedAnalyzer {
    use pb::analyzer_tokenizer::Kind;
    let sizes = |min: &u32, max: &u32| pb::GramSizes {
        min: *min,
        max: *max,
    };
    let kind = match &definition.tokenizer {
        Tokenizer::Standard => Kind::Standard(true),
        Tokenizer::Keyword => Kind::Keyword(true),
        Tokenizer::Ngram { min, max } => Kind::Ngram(sizes(min, max)),
        Tokenizer::EdgeNgram { min, max } => Kind::EdgeNgram(sizes(min, max)),
        Tokenizer::RegexSplit { pattern } => Kind::RegexSplit(pb::RegexSplit {
            pattern: pattern.clone(),
        }),
        Tokenizer::RegexCapture { pattern, group } => Kind::RegexCapture(pb::RegexCapture {
            pattern: pattern.clone(),
            group: *group,
        }),
        // Never kept either: a message has no name for it.
        Tokenizer::Dictionary(_) => {
            return pb::NamedAnalyzer {
                name: name.clone(),
                definition: None,
            }
        }
    };
    let filters = definition.filters.iter().map(|filter| match *filter {
        Filter::Lowercase => pb::AnalyzerFilter::Lowercase,
        Filter::FoldAccents => pb::AnalyzerFilter::FoldAccents,
        Filter::EnglishStopwords => pb::AnalyzerFilter::EnglishStopwords,
        Filter::EnglishStem => pb::AnalyzerFilter::EnglishStem,
        // Never kept: a custom analyzer comes from a message, which has no name for these.
        Filter::Stopwords(_) | Filter::Stem(_) => pb::AnalyzerFilter::Unspecified,
    });
    pb::NamedAnalyzer {
        name: name.clone(),
        definition: Some(pb::AnalyzerDefinition {
            tokenizer: Some(pb::AnalyzerTokenizer { kind: Some(kind) }),
            filters: filters.map(i32::from).collect(),
        }),
    }
}

/// The definition of the analyzer that a call names, or an error if this pod cannot run it. The one of
/// an index comes from the master of partition 0, as the definition of the index does, so any pod
/// finds it.
pub(super) async fn resolve(
    node: &Arc<Node>,
    analyzer: &pb::AnalyzerRef,
) -> Result<AnalyzerDef, Status> {
    use pb::analyzer_ref::Kind;
    let features = node.database().features();
    let definition = match &analyzer.kind {
        Some(Kind::Builtin(name)) => Analyzer::from_name_in(name, features)
            .map(|builtin| builtin.definition())
            .map_err(refused),
        Some(Kind::Index(of)) => {
            let name = index::alias_target(node, &of.index).unwrap_or_else(|| of.index.clone());
            let def = index::fetch_def(node, &name)
                .await
                .map_err(|reply| match reply {
                    // Said here: the text of this error starts with the name, which may read like
                    // the word for another kind of error.
                    missing if missing == index::no_such_index(&name) => {
                        Status::not_found(format!("No such index {name}"))
                    }
                    reply::Reply::Error(text) => super::status_of(&text),
                    other => Status::internal(format!("unexpected reply to analyze: {other:?}")),
                })?;
            rations::wire::analyzer_named(&def, &of.name).map_err(refused)
        }
        Some(Kind::Inline(message)) => definition(message),
        None => Err(invalid(
            "an analyzer reference needs a kind: `builtin`, `index` or `inline`",
        )),
    }?;
    features.check(&definition).map_err(refused)?;
    Ok(definition)
}

/// The terms as an answer, or the error for one that no client would take.
fn answer(terms: Vec<Term>) -> Result<pb::AnalyzeResponse, Status> {
    let count = terms.len();
    let response = pb::AnalyzeResponse {
        terms: terms
            .into_iter()
            .map(|term| pb::AnalyzerTerm {
                text: term.text,
                position: term.position,
                start: term.start as u64,
                end: term.end as u64,
            })
            .collect(),
    };
    let size = encoded_len(&response);
    if size > MAX_ANSWER_BYTES {
        return Err(invalid(format!(
            "the text gives {count} terms, an answer of {size} bytes, more than the limit of \
             {MAX_ANSWER_BYTES} (4 MiB): analyze a shorter text"
        )));
    }
    Ok(response)
}

pub(crate) async fn analyze(
    node: &Arc<Node>,
    request: pb::AnalyzeRequest,
) -> Result<pb::AnalyzeResponse, Status> {
    let text = request.text;
    if text.len() > MAX_ANALYZE_LEN {
        return Err(invalid(format!(
            "the text to analyze has {} bytes, more than the limit of {MAX_ANALYZE_LEN} (64 KiB)",
            text.len()
        )));
    }
    let analyzer = request
        .analyzer
        .ok_or_else(|| invalid("analyze needs an analyzer"))?;
    let definition = resolve(node, &analyzer).await?;
    let features = node.database().features().clone();
    crate::service::blocking(move || {
        answer(
            CompiledAnalyzer::new_in(definition, &features)
                .map_err(refused)?
                .analyze(&text),
        )
    })
    .await
}
