//! The typed search call (T214): `Search`.

use std::sync::Arc;

use rations::analyzer::AnalyzerDef;
use rations::wire::{SHOULD_WORD, TEXT_WORD};
use tonic::{Code, Status};

use super::{analyzers, bytes_of, items, run_on, target, unexpected, Reply};
use crate::commands::target::Call;
use crate::query_limit::QueryLimit;
use crate::{pb, Node};

/// A bound of a numeric filter as the wire writes it.
fn bound(bound: &Option<pb::Bound>, unbounded: &str) -> Result<String, Status> {
    let text = |x: f64| {
        if x.is_nan() {
            Err(Status::invalid_argument("a bound is not a number"))
        } else {
            Ok(x.to_string())
        }
    };
    match bound.as_ref().and_then(|b| b.kind.as_ref()) {
        None => Ok(unbounded.to_owned()),
        Some(pb::bound::Kind::Inclusive(x)) => text(*x),
        Some(pb::bound::Kind::Exclusive(x)) => Ok(format!("({}", text(*x)?)),
    }
}

/// Adds text words to a command.
fn add(w: &mut Vec<Vec<u8>>, items: &[&str]) {
    w.extend(items.iter().map(|i| i.as_bytes().to_vec()));
}

/// Adds the words of a typed filter to a command.
fn add_field_filter(w: &mut Vec<Vec<u8>>, filter: &pb::FieldFilter) -> Result<(), Status> {
    match &filter.kind {
        Some(pb::field_filter::Kind::Tag(tag)) => {
            add(w, &["TAGFILTER", &tag.field, &tag.values.len().to_string()]);
            w.extend(tag.values.iter().map(|value| value.as_bytes().to_vec()));
        }
        Some(pb::field_filter::Kind::Range(range)) => {
            let (min, max) = (bound(&range.min, "-inf")?, bound(&range.max, "+inf")?);
            add(w, &["RANGEFILTER", &range.field, &min, &max]);
        }
        None => {
            return Err(Status::invalid_argument(
                "a filter of `field_filters` needs a kind: `tag` or `range`",
            ))
        }
    }
    Ok(())
}

/// The definitions of the analyzers that the texts of a search name.
#[derive(Default)]
struct TextAnalyzers {
    text: Option<AnalyzerDef>,
    should: Option<AnalyzerDef>,
}

/// Adds the `option` with the words of a text to a command; `analyzer` is the definition of the one it
/// names.
fn add_text(
    w: &mut Vec<Vec<u8>>,
    option: &str,
    text: &pb::TextQuery,
    analyzer: Option<&AnalyzerDef>,
) {
    add(w, &[option, &text.words, &text.fields.len().to_string()]);
    w.extend(text.fields.iter().map(|field| field.as_bytes().to_vec()));
    // How many words the options after it have: a name and a value each.
    let options = usize::from(text.language.is_some()) + usize::from(analyzer.is_some());
    add(w, &[&(options * 2).to_string()]);
    if let Some(language) = &text.language {
        add(w, &["LANGUAGE", language]);
    }
    if let Some(analyzer) = analyzer {
        add(w, &["ANALYZER"]);
        w.push(rations::wire::encode_analyzer(analyzer));
    }
}

/// The words of a search for a request; `analyzers` are the definitions of those its texts name.
fn search_words(r: &pb::SearchRequest, analyzers: &TextAnalyzers) -> Result<Vec<Vec<u8>>, Status> {
    let mut w: Vec<Vec<u8>> = vec![
        b"FT.SEARCH".to_vec(),
        r.index.as_bytes().to_vec(),
        r.query.as_bytes().to_vec(),
    ];
    if r.no_content {
        add(&mut w, &["NOCONTENT"]);
    }
    if r.with_scores || r.explain_score {
        add(&mut w, &["WITHSCORES"]);
    }
    if r.explain_score {
        add(&mut w, &["EXPLAINSCORE"]);
    }
    if r.with_sort_keys {
        add(&mut w, &["WITHSORTKEYS"]);
    }
    if !r.scorer.is_empty() {
        add(&mut w, &["SCORER", &r.scorer]);
    }
    if let Some(limit) = &r.limit {
        add(
            &mut w,
            &["LIMIT", &limit.offset.to_string(), &limit.count.to_string()],
        );
    }
    if let Some(sort) = &r.sort_by {
        let order = if sort.order == pb::Order::Desc as i32 {
            "DESC"
        } else {
            "ASC"
        };
        add(&mut w, &["SORTBY", &sort.field, order]);
    }
    if !r.return_fields.is_empty() {
        let fields: Vec<_> = r
            .return_fields
            .iter()
            .map(|f| (&*f.name, (!f.alias.is_empty()).then_some(&*f.alias)))
            .collect();
        let words = rations::wire::returned_words(&fields);
        w.extend(words.into_iter().map(String::into_bytes));
    }
    if !r.in_fields.is_empty() {
        add(&mut w, &["INFIELDS", &r.in_fields.len().to_string()]);
        add(
            &mut w,
            &r.in_fields.iter().map(String::as_str).collect::<Vec<_>>(),
        );
    }
    if !r.in_keys.is_empty() {
        add(&mut w, &["INKEYS", &r.in_keys.len().to_string()]);
        add(
            &mut w,
            &r.in_keys.iter().map(String::as_str).collect::<Vec<_>>(),
        );
    }
    for filter in &r.filters {
        let (min, max) = (bound(&filter.min, "-inf")?, bound(&filter.max, "+inf")?);
        add(&mut w, &["FILTER", &filter.field, &min, &max]);
    }
    for filter in &r.field_filters {
        add_field_filter(&mut w, filter)?;
    }
    if !r.params.is_empty() {
        let mut names: Vec<&String> = r.params.keys().collect();
        names.sort();
        add(&mut w, &["PARAMS", &(names.len() * 2).to_string()]);
        for name in names {
            add(&mut w, &[name]);
            w.push(r.params[name].clone());
        }
    }
    if let Some(dialect) = r.dialect {
        add(&mut w, &["DIALECT", &dialect.to_string()]);
    }
    if r.verbatim {
        add(&mut w, &["VERBATIM"]);
    }
    if let Some(slop) = r.slop {
        add(&mut w, &["SLOP", &slop.to_string()]);
    }
    if r.in_order {
        add(&mut w, &["INORDER"]);
    }
    if !r.language.is_empty() {
        add(&mut w, &["LANGUAGE", &r.language]);
    }
    if let Some(ms) = r.timeout_ms {
        add(&mut w, &["TIMEOUT", &ms.to_string()]);
    }
    if let Some(summarize) = &r.summarize {
        add(&mut w, &["SUMMARIZE"]);
        if !summarize.fields.is_empty() {
            add(&mut w, &["FIELDS", &summarize.fields.len().to_string()]);
            add(
                &mut w,
                &summarize
                    .fields
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            );
        }
        if let Some(frags) = summarize.frags {
            add(&mut w, &["FRAGS", &frags.to_string()]);
        }
        if let Some(len) = summarize.len {
            add(&mut w, &["LEN", &len.to_string()]);
        }
        if let Some(separator) = &summarize.separator {
            add(&mut w, &["SEPARATOR", separator]);
        }
    }
    if let Some(highlight) = &r.highlight {
        add(&mut w, &["HIGHLIGHT"]);
        if !highlight.fields.is_empty() {
            add(&mut w, &["FIELDS", &highlight.fields.len().to_string()]);
            add(
                &mut w,
                &highlight
                    .fields
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            );
        }
        if !highlight.open.is_empty() || !highlight.close.is_empty() {
            add(&mut w, &["TAGS", &highlight.open, &highlight.close]);
        }
    }
    if let Some(text) = &r.text {
        add_text(&mut w, TEXT_WORD, text, analyzers.text.as_ref());
    }
    if let Some(should) = &r.should {
        add_text(&mut w, SHOULD_WORD, should, analyzers.should.as_ref());
    }
    if r.with_page_token {
        add(&mut w, &["PAGETOKEN"]);
    }
    if !r.after.is_empty() {
        add(&mut w, &["AFTERTOKEN"]);
        w.push(r.after.clone());
    }
    Ok(w)
}

fn is_null(reply: &Reply) -> bool {
    matches!(reply.kind, Some(pb::forward_reply::Kind::Null(_)) | None)
}

fn number(what: &str, reply: &Reply) -> Result<f64, Status> {
    String::from_utf8_lossy(&bytes_of(what, reply)?)
        .parse()
        .map_err(|_| unexpected(what, reply))
}

/// An explanation: a node is `[text, [parts…]]`, a leaf its text alone.
fn explanation(reply: &Reply) -> Result<pb::ScoreExplanation, Status> {
    use pb::forward_reply::Kind;
    if let Some(Kind::Array(list)) = &reply.kind {
        let [text, parts] = &list.items[..] else {
            return Err(unexpected("search explanation", reply));
        };
        return Ok(pb::ScoreExplanation {
            text: String::from_utf8_lossy(&bytes_of("search", text)?).into_owned(),
            children: items("search", parts)?
                .iter()
                .map(explanation)
                .collect::<Result<_, _>>()?,
        });
    }
    Ok(pb::ScoreExplanation {
        text: String::from_utf8_lossy(&bytes_of("search", reply)?).into_owned(),
        children: Vec::new(),
    })
}

/// A sort key: `#` and a number, `$` and a text, nil for none.
fn sort_key(reply: &Reply) -> Result<pb::SortKey, Status> {
    if is_null(reply) {
        return Ok(pb::SortKey { kind: None });
    }
    let bytes = bytes_of("search", reply)?;
    let kind = match bytes.split_first() {
        Some((b'#', rest)) => pb::sort_key::Kind::Number(
            String::from_utf8_lossy(rest)
                .parse()
                .map_err(|_| unexpected("search", reply))?,
        ),
        Some((b'$', rest)) => pb::sort_key::Kind::Text(rest.to_vec()),
        _ => return Err(unexpected("search", reply)),
    };
    Ok(pb::SortKey { kind: Some(kind) })
}

/// The response from the reply to a search run with the options of `r` on `index`.
fn response(
    r: &pb::SearchRequest,
    index: String,
    reply: &Reply,
) -> Result<pb::SearchResponse, Status> {
    let list = items("search", reply)?;
    let Some((total, rest)) = list.split_first() else {
        return Err(unexpected("search", reply));
    };
    // A page with a token starts with both.
    let (total, page_token) = match &total.kind {
        Some(pb::forward_reply::Kind::Array(head)) => match &head.items[..] {
            [total, token] => (total, bytes_of("search", token)?),
            _ => return Err(unexpected("search", total)),
        },
        _ => (total, Vec::new()),
    };
    let total = match total.kind {
        Some(pb::forward_reply::Kind::Integer(n)) => u64::try_from(n).unwrap_or(0),
        _ => return Err(unexpected("search", reply)),
    };
    let scores = r.with_scores || r.explain_score;
    let mut rest = rest.iter();
    let mut documents = Vec::new();
    while let Some(key) = rest.next() {
        let mut document = pb::SearchDocument {
            key: String::from_utf8_lossy(&bytes_of("search", key)?).into_owned(),
            ..Default::default()
        };
        let mut next = || rest.next().ok_or_else(|| unexpected("search", reply));
        if scores {
            let score = next()?;
            if r.explain_score {
                let [value, why] = items("search", score)? else {
                    return Err(unexpected("search", score));
                };
                document.score = Some(number("search", value)?);
                document.explanation = Some(explanation(why)?);
            } else {
                document.score = Some(number("search", score)?);
            }
        }
        if r.with_sort_keys {
            document.sort_key = Some(sort_key(next()?)?);
        }
        if !r.no_content {
            for pair in items("search", next()?)?.chunks(2) {
                let [name, value] = pair else {
                    return Err(unexpected("search", reply));
                };
                document.fields.push(pb::Field {
                    name: String::from_utf8_lossy(&bytes_of("search", name)?).into_owned(),
                    value: bytes_of("search", value)?,
                });
            }
        }
        documents.push(document);
    }
    Ok(pb::SearchResponse {
        total,
        documents,
        page_token,
        index,
    })
}

/// The definition of the analyzer that `text` names, if it names one.
async fn text_analyzer(
    node: &Arc<Node>,
    text: &Option<pb::TextQuery>,
) -> Result<Option<AnalyzerDef>, Status> {
    match text.as_ref().and_then(|text| text.analyzer.as_ref()) {
        Some(analyzer) => analyzers::resolve(node, analyzer).await.map(Some),
        None => Ok(None),
    }
}

/// The error for the analyzer that `should` names, which says so where the request is wrong.
fn of_should(status: Status) -> Status {
    match status.code() {
        code @ (Code::InvalidArgument | Code::NotFound) => {
            Status::new(code, format!("`should`: {}", status.message()))
        }
        _ => status,
    }
}

pub(crate) async fn search(
    node: &Arc<Node>,
    request: pb::SearchRequest,
) -> Result<pb::SearchResponse, Status> {
    let target = target(&request.index, request.key_prefix.as_deref())?;
    // The definition goes to every partition with the search: a pod that reads its part needs no
    // other index than the one searched.
    let analyzers = TextAnalyzers {
        text: text_analyzer(node, &request.text).await?,
        should: text_analyzer(node, &request.should)
            .await
            .map_err(of_should)?,
    };
    let words = search_words(&request, &analyzers)?;
    let (index, reply) = run_on(node, Call::Search, &target, &words, &[]).await?;
    let response = response(&request, index, &reply)?;
    QueryLimit::current().check()?;
    Ok(response)
}
