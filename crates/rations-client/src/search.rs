//! Search: [`SearchOptions`] (the options of a search, with the methods of the embedded
//! library's `rations::engine::SearchOptions`) and the typed result.

use std::collections::BTreeMap;

use rations_proto::pb;

use crate::analyzer::AnalyzerRef;
use crate::client::{Client, Kind};
use crate::error::{Error, Result};

/// The direction of a sort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// Smallest first.
    Asc,
    /// Biggest first.
    Desc,
}

impl Order {
    pub(crate) fn proto(self) -> i32 {
        match self {
            Order::Asc => pb::Order::Asc as i32,
            Order::Desc => pb::Order::Desc as i32,
        }
    }
}

/// A condition on one field, for [`SearchOptions::filters`]. The values are data, not query
/// syntax: nothing in them needs an escape.
///
/// ```
/// use rations_client::{FieldFilter, SearchOptions};
///
/// let options = SearchOptions::new().filters(vec![
///     FieldFilter::Tag {
///         field: "color".to_owned(),
///         values: vec!["red".to_owned(), "dark blue".to_owned()],
///     },
///     FieldFilter::Range {
///         field: "price".to_owned(),
///         min: "10".to_owned(),
///         max: "+inf".to_owned(),
///     },
/// ]);
/// # let _ = options;
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldFilter {
    /// The field has one of the values: a tag of a tag field, or one word of a text field as it is
    /// written. At least one value is needed.
    Tag {
        /// The tag or text field.
        field: String,
        /// The values, any one of which is enough.
        values: Vec<String>,
    },
    /// The number of the field is from `min` to `max`. A bound is written as
    /// [`SearchOptions::filter`] takes it.
    Range {
        /// The numeric field.
        field: String,
        /// The smallest number.
        min: String,
        /// The largest number.
        max: String,
    },
}

/// Words that must all be found, each in any of the fields, for [`SearchOptions::text`], or that only
/// raise the score, for [`SearchOptions::should`]. The words are data, not query syntax. White space
/// separates them, and each field reads a word as it reads a stored value.
///
/// ```
/// use rations_client::analyzer::AnalyzerRef;
/// use rations_client::{SearchOptions, TextQuery};
///
/// let options = SearchOptions::new().text(TextQuery {
///     words: "red shoe".to_owned(),
///     fields: vec!["category".to_owned(), "description".to_owned()],
///     analyzer: Some(AnalyzerRef::Builtin("english".to_owned())),
///     ..TextQuery::default()
/// });
/// # let _ = options;
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextQuery {
    /// The words to look for, at most 4 KiB.
    pub words: String,
    /// The text fields to look in; none: every text field of the index.
    pub fields: Vec<String>,
    /// The analyzer that reads the words, in place of the analyzer of each field.
    pub analyzer: Option<AnalyzerRef>,
    /// The code of a language that the fields declare (`en`): only that version of each field is
    /// searched, and a document without it is not found. `None`: all the versions.
    ///
    /// [`SearchOptions::language`] is something else: the language of the stems of the query.
    pub language: Option<String>,
}

impl From<TextQuery> for pb::TextQuery {
    fn from(text: TextQuery) -> Self {
        Self {
            words: text.words,
            fields: text.fields,
            analyzer: text.analyzer.map(Into::into),
            language: text.language,
        }
    }
}

/// The options of a search. Build one with [`SearchOptions::new`] and the methods below.
///
/// ```
/// use rations_client::{Order, SearchOptions};
///
/// let options = SearchOptions::new()
///     .sort_by("price", Order::Asc)
///     .limit(0, 10)
///     .return_fields(&["title", "price"]);
/// # let _ = options;
/// ```
#[derive(Clone, Debug, Default)]
pub struct SearchOptions {
    request: pb::SearchRequest,
    /// Bounds of numeric filters as written; they are read when the search is sent.
    filters: Vec<(String, String, String)>,
    /// The typed filters; their bounds are read then too.
    field_filters: Vec<FieldFilter>,
}

impl SearchOptions {
    /// No options: the first ten documents with all their fields.
    pub fn new() -> SearchOptions {
        SearchOptions::default()
    }

    /// The page: skips `offset` documents and returns at most `count`.
    #[must_use]
    pub fn limit(mut self, offset: usize, count: usize) -> SearchOptions {
        self.request.limit = Some(pb::SearchLimit {
            offset: offset as u64,
            count: count as u64,
        });
        self
    }

    /// Sorts by a field, in the given order.
    #[must_use]
    pub fn sort_by(mut self, field: &str, order: Order) -> SearchOptions {
        self.request.sort_by = Some(pb::SortField {
            field: field.to_owned(),
            order: order.proto(),
        });
        self
    }

    /// Returns only these fields.
    #[must_use]
    pub fn return_fields(mut self, fields: &[&str]) -> SearchOptions {
        self.request
            .return_fields
            .extend(fields.iter().map(|f| pb::ReturnField {
                name: (*f).to_owned(),
                alias: String::new(),
            }));
        self
    }

    /// Returns one field under another name.
    #[must_use]
    pub fn return_as(mut self, field: &str, name: &str) -> SearchOptions {
        self.request.return_fields.push(pb::ReturnField {
            name: field.to_owned(),
            alias: name.to_owned(),
        });
        self
    }

    /// The keys only.
    #[must_use]
    pub fn no_content(mut self) -> SearchOptions {
        self.request.no_content = true;
        self
    }

    /// Returns the score of each document.
    #[must_use]
    pub fn with_scores(mut self) -> SearchOptions {
        self.request.with_scores = true;
        self
    }

    /// Returns the scores and how they came about.
    #[must_use]
    pub fn explain_score(mut self) -> SearchOptions {
        self.request.explain_score = true;
        self
    }

    /// Returns the sort key of each document.
    #[must_use]
    pub fn with_sort_keys(mut self) -> SearchOptions {
        self.request.with_sort_keys = true;
        self
    }

    /// The scorer by name.
    #[must_use]
    pub fn scorer(mut self, name: &str) -> SearchOptions {
        self.request.scorer = name.to_owned();
        self
    }

    /// Words are looked for in these text fields only.
    #[must_use]
    pub fn in_fields(mut self, fields: &[&str]) -> SearchOptions {
        self.request
            .in_fields
            .extend(fields.iter().map(|f| (*f).to_owned()));
        self
    }

    /// Only these documents.
    #[must_use]
    pub fn in_keys(mut self, keys: &[&str]) -> SearchOptions {
        self.request
            .in_keys
            .extend(keys.iter().map(|k| (*k).to_owned()));
        self
    }

    /// Keeps the documents whose numeric field lies between `min` and `max`: a number, `(5` to leave 5
    /// out, `-inf` and `+inf`. A bound that is not a number fails the search with `INVALID_ARGUMENT`.
    #[must_use]
    pub fn filter(mut self, field: &str, min: &str, max: &str) -> SearchOptions {
        self.filters
            .push((field.to_owned(), min.to_owned(), max.to_owned()));
        self
    }

    /// Keeps the documents that pass every one of `filters`, and the query string and the
    /// [`text`](SearchOptions::text) if they are given (an empty query string is not). A later call
    /// adds its filters. A field that the index does not have, or whose type does not fit the
    /// filter, fails the search with `INVALID_ARGUMENT`.
    #[must_use]
    pub fn filters(mut self, filters: Vec<FieldFilter>) -> SearchOptions {
        self.field_filters.extend(filters);
        self
    }

    /// Keeps the documents that have the words of `text` in its fields, and that pass the
    /// [`filters`](SearchOptions::filters) and the query string if they are given (an empty query
    /// string is not). A later call replaces an earlier one. A field that is not a text field of the
    /// index, an unknown analyzer and a language that a field does not have fail the search.
    #[must_use]
    pub fn text(mut self, text: TextQuery) -> SearchOptions {
        self.request.text = Some(text.into());
        self
    }

    /// Words that only raise the score of the documents that have them, each on its own. They never
    /// decide which documents are found: next to a query string, [`filters`](SearchOptions::filters)
    /// or a [`text`](SearchOptions::text) `total` stays as it is, and alone they find every document.
    /// The fields, the analyzer, the language, the limit and the errors are those of a `text`, and
    /// they may be others than the ones of the text next to it. A later call replaces an earlier one.
    ///
    /// Use it once every pod runs a server that knows it: an older one ignores it without an error.
    ///
    /// ```
    /// use rations_client::{SearchOptions, TextQuery};
    ///
    /// let words = |words: &str| TextQuery { words: words.to_owned(), ..TextQuery::default() };
    /// let options = SearchOptions::new().text(words("shoes")).should(words("red leather"));
    /// # let _ = options;
    /// ```
    #[must_use]
    pub fn should(mut self, should: TextQuery) -> SearchOptions {
        self.request.should = Some(should.into());
        self
    }

    /// The `$name`s of the query. Calls add up.
    #[must_use]
    pub fn params(mut self, params: &[(&str, &str)]) -> SearchOptions {
        for (name, value) in params {
            self.request
                .params
                .insert((*name).to_owned(), value.as_bytes().to_vec());
        }
        self
    }

    /// The query dialect.
    #[must_use]
    pub fn dialect(mut self, dialect: u32) -> SearchOptions {
        self.request.dialect = Some(dialect);
        self
    }

    /// No stemming.
    #[must_use]
    pub fn verbatim(mut self) -> SearchOptions {
        self.request.verbatim = true;
        self
    }

    /// How far apart the words of a plain query may be.
    #[must_use]
    pub fn slop(mut self, slop: u32) -> SearchOptions {
        self.request.slop = Some(slop);
        self
    }

    /// The words of a plain query must come in order.
    #[must_use]
    pub fn in_order(mut self) -> SearchOptions {
        self.request.in_order = true;
        self
    }

    /// Shortens the text fields to the fragments around the matches, with the defaults.
    #[must_use]
    pub fn summarize(mut self) -> SearchOptions {
        self.request.summarize = Some(pb::Summarize::default());
        self
    }

    /// Shortens the text fields to the fragments around the matches, as the given settings say.
    #[must_use]
    pub fn summarize_with(mut self, summarize: pb::Summarize) -> SearchOptions {
        self.request.summarize = Some(summarize);
        self
    }

    /// Marks the matched words in the text fields, with the defaults.
    #[must_use]
    pub fn highlight(mut self) -> SearchOptions {
        self.request.highlight = Some(pb::Highlight::default());
        self
    }

    /// Marks the matched words in the text fields, as the given settings say.
    #[must_use]
    pub fn highlight_with(mut self, highlight: pb::Highlight) -> SearchOptions {
        self.request.highlight = Some(highlight);
        self
    }

    /// The language of the query's stems: `english` is the only one. It does not choose the language
    /// of the text that is searched: [`TextQuery::language`] does.
    #[must_use]
    pub fn language(mut self, language: &str) -> SearchOptions {
        self.request.language = language.to_owned();
        self
    }

    /// The longest the server works on the search, in milliseconds, waiting included; 0 is no limit. When it
    /// passes, the call fails without a result and is not tried again:
    /// [`Error::is_query_timeout`](crate::Error::is_query_timeout).
    #[must_use]
    pub fn timeout_ms(mut self, ms: u64) -> SearchOptions {
        self.request.timeout_ms = Some(ms);
        self
    }

    /// Asks for a [token](PageToken) with the page, to continue after its last document with
    /// [`after`](SearchOptions::after). A page that is not full has none: it is the last. If the
    /// last page is full it has one, and the page after it is empty.
    ///
    /// A search without a sort on an index without a text field then lists its documents by key;
    /// otherwise its order is unspecified.
    #[must_use]
    pub fn with_page_token(mut self) -> SearchOptions {
        self.request.with_page_token = true;
        self
    }

    /// Continues after the page that `token` came with, and asks for the token of this one. A
    /// later call replaces an earlier one.
    ///
    /// Give the query and the options of the first page again. The page size, what is returned of
    /// each document and the time limit may change. The search fails with `INVALID_ARGUMENT` if
    /// the token is damaged or of another index or search, if the definition of the index has
    /// changed since, or if [`limit`](SearchOptions::limit) has an offset above 0. See
    /// [`PageToken`] for an example.
    #[must_use]
    pub fn after(mut self, token: &PageToken) -> SearchOptions {
        self.request.after = token.bytes.clone();
        self
    }

    /// The request for `query`, which names no index yet.
    fn request(&self, query: &str) -> Result<pb::SearchRequest> {
        let mut request = self.request.clone();
        request.query = query.to_owned();
        for (field, min, max) in &self.filters {
            request.filters.push(numeric_filter(field, min, max)?);
        }
        for filter in &self.field_filters {
            let kind = match filter {
                FieldFilter::Tag { field, values } => pb::field_filter::Kind::Tag(pb::TagFilter {
                    field: field.clone(),
                    values: values.clone(),
                }),
                FieldFilter::Range { field, min, max } => {
                    pb::field_filter::Kind::Range(numeric_filter(field, min, max)?)
                }
            };
            request
                .field_filters
                .push(pb::FieldFilter { kind: Some(kind) });
        }
        Ok(request)
    }
}

/// The numbers of `field` from `min` to `max`, bounds as text.
fn numeric_filter(field: &str, min: &str, max: &str) -> Result<pb::NumericFilter> {
    Ok(pb::NumericFilter {
        field: field.to_owned(),
        min: bound(min)?,
        max: bound(max)?,
    })
}

/// A numeric bound as text: `-inf` and `+inf` are no bound, `(5` leaves 5 out.
fn bound(text: &str) -> Result<Option<pb::Bound>> {
    let (exclusive, number) = match text.strip_prefix('(') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let wrong = || {
        Error::new(
            tonic::Code::InvalidArgument,
            format!("the filter bound '{text}' is not a number"),
        )
    };
    let x: f64 = number.parse().map_err(|_| wrong())?;
    if x.is_nan() {
        return Err(wrong());
    }
    if x.is_infinite() && !exclusive {
        return Ok(None);
    }
    Ok(Some(pb::Bound {
        kind: Some(if exclusive {
            pb::bound::Kind::Exclusive(x)
        } else {
            pb::bound::Kind::Inclusive(x)
        }),
    }))
}

/// Where a page of a search ended: [`SearchResult::page_token`] of a search
/// [`with_page_token`](SearchOptions::with_page_token), for [`after`](SearchOptions::after).
///
/// It is opaque bytes: keep them as they are, and read them back with
/// [`from_bytes`](PageToken::from_bytes). They are not encrypted: they hold the key of the last
/// document and its sort value, or its score and the word statistics behind it. Any pod takes a
/// token, and no pod keeps anything about it.
///
/// ```no_run
/// use rations_client::{Client, Order, SearchOptions};
///
/// # async fn demo(client: Client) -> rations_client::Result<()> {
/// let search = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 100);
/// let mut page = client.search("shop", "*", &search.clone().with_page_token()).await?;
/// loop {
///     for document in &page.documents {
///         println!("{}", document.key);
///     }
///     let Some(token) = &page.page_token else { break };
///     page = client.search("shop", "*", &search.clone().after(token)).await?;
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PageToken {
    /// Never empty: the server reads an empty token as a search from the first page.
    bytes: Vec<u8>,
}

impl PageToken {
    /// The token as bytes, for [`from_bytes`](Self::from_bytes).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Reads a token from its bytes. Fails with `INVALID_ARGUMENT` if there are none, so that a
    /// missing token does not start again from the first page. The server checks the rest when the
    /// token is used.
    ///
    /// ```
    /// use rations_client::PageToken;
    ///
    /// assert!(PageToken::from_bytes(b"").unwrap_err().is_invalid_argument());
    /// ```
    pub fn from_bytes(bytes: &[u8]) -> Result<PageToken> {
        if bytes.is_empty() {
            return Err(Error::new(
                tonic::Code::InvalidArgument,
                "the page token is empty",
            ));
        }
        Ok(PageToken {
            bytes: bytes.to_vec(),
        })
    }
}

/// What a document was sorted by.
#[derive(Clone, Debug, PartialEq)]
pub enum SortKey {
    /// The document has no value for the field.
    Missing,
    /// A number.
    Number(f64),
    /// A text.
    Text(Vec<u8>),
}

/// How a score came about: a text and the parts it is made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Explanation {
    /// What this part says.
    pub text: String,
    /// The parts it is made of.
    pub children: Vec<Explanation>,
}

impl From<pb::ScoreExplanation> for Explanation {
    fn from(e: pb::ScoreExplanation) -> Explanation {
        Explanation {
            text: e.text,
            children: e.children.into_iter().map(Explanation::from).collect(),
        }
    }
}

/// One document of a search result.
#[derive(Clone, Debug, PartialEq)]
pub struct Document {
    /// The document's key.
    pub key: String,
    /// Its score, when the search asked for scores (1 on an index without a text field).
    pub score: Option<f64>,
    /// How the score came about, when the search asked for it.
    pub explanation: Option<Explanation>,
    /// Its sort key, when the search asked for it.
    pub sort_key: Option<SortKey>,
    /// The fields it shows, as the returned fields, the summaries and the highlights made them.
    pub fields: Vec<(String, Vec<u8>)>,
}

impl Document {
    /// The value of the field `name`, if it is shown.
    pub fn field(&self, name: &str) -> Option<&[u8]> {
        self.fields
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_slice())
    }

    /// The shown fields by name.
    pub fn fields_by_name(&self) -> BTreeMap<&str, &[u8]> {
        self.fields
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_slice()))
            .collect()
    }
}

impl From<pb::SearchDocument> for Document {
    fn from(d: pb::SearchDocument) -> Document {
        Document {
            key: d.key,
            score: d.score,
            explanation: d.explanation.map(Explanation::from),
            sort_key: d.sort_key.map(|k| match k.kind {
                None => SortKey::Missing,
                Some(pb::sort_key::Kind::Number(n)) => SortKey::Number(n),
                Some(pb::sort_key::Kind::Text(t)) => SortKey::Text(t),
            }),
            fields: d.fields.into_iter().map(|f| (f.name, f.value)).collect(),
        }
    }
}

/// The result of a search: how many documents matched and the page asked for.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchResult {
    /// How many documents matched, not only those of the page.
    pub total: u64,
    /// The page's documents, in order.
    pub documents: Vec<Document>,
    /// Where the page ended, if the search asked for it
    /// ([`with_page_token`](SearchOptions::with_page_token) or [`after`](SearchOptions::after)) and
    /// the page is full. `None` means that nothing follows.
    pub page_token: Option<PageToken>,
    /// The name of the index that answered, also if the search named an alias. A server of a version
    /// that does not tell leaves it empty.
    pub index: String,
}

impl Client {
    /// Searches an index with a query string and options. `index` may be an alias.
    pub async fn search(
        &self,
        index: &str,
        query: &str,
        options: &SearchOptions,
    ) -> Result<SearchResult> {
        let mut message = options.request(query)?;
        message.index = index.to_owned();
        self.run_search(message).await
    }

    /// [`search`](Self::search) over the hashes whose key starts with `prefix`, on an index that
    /// Rations picks; [`SearchResult::index`] names it. The empty prefix stands for all keys.
    ///
    /// An index can answer if `prefix` is its one key prefix, it has no filter, and it has every
    /// field that the search names; a word without a field needs an index with all the text fields of
    /// the indexes over the prefix. Of those it is the one with the highest
    /// [`priority`](crate::IndexDefinition::priority), then with the fewest indexed fields, then the
    /// first by name. The next page ([`after`](SearchOptions::after)) comes from the index of the page
    /// before it.
    ///
    /// Fails with `NOT_FOUND` if `prefix` is not the one prefix of any index, and with
    /// `INVALID_ARGUMENT` if none has all the fields: the error names them.
    ///
    /// ```no_run
    /// use rations_client::{Client, SearchOptions};
    ///
    /// # async fn demo(client: Client) -> rations_client::Result<()> {
    /// let found = client.search_prefix("item:", "@cat:{hats}", &SearchOptions::new()).await?;
    /// println!("{} from {}", found.total, found.index);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn search_prefix(
        &self,
        prefix: &str,
        query: &str,
        options: &SearchOptions,
    ) -> Result<SearchResult> {
        let mut message = options.request(query)?;
        message.key_prefix = Some(prefix.to_owned());
        self.run_search(message).await
    }

    async fn run_search(&self, message: pb::SearchRequest) -> Result<SearchResult> {
        let reply = self
            .call(Kind::Read, |mut c| {
                let request = message.clone();
                async move { c.search(request).await }
            })
            .await?;
        Ok(SearchResult {
            total: reply.total,
            documents: reply.documents.into_iter().map(Document::from).collect(),
            page_token: (!reply.page_token.is_empty()).then_some(PageToken {
                bytes: reply.page_token,
            }),
            index: reply.index,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_bounds_are_read_as_redis_writes_them() {
        let kind = |text: &str| bound(text).unwrap().and_then(|b| b.kind);
        assert_eq!(kind("5"), Some(pb::bound::Kind::Inclusive(5.0)));
        assert_eq!(kind("(5"), Some(pb::bound::Kind::Exclusive(5.0)));
        assert_eq!(kind("-inf"), None);
        assert_eq!(kind("+inf"), None);
        assert_eq!(kind("inf"), None);
        assert!(bound("five").is_err() && bound("(").is_err());
    }
}
