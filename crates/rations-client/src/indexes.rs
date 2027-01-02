//! Indexes, aliases and tag values: `create_index`, `alter_index`, `drop_index`,
//! `list_indexes`, `index_info`, the synonym group calls, the alias calls and `tag_values`.

use rations_proto::pb;

use crate::analyzer::AnalyzerDef;
use crate::client::{Client, Kind};
use crate::error::Result;

/// A field of an index schema, built with [`IndexField::text`], [`IndexField::tag`] or
/// [`IndexField::numeric`] and the methods below.
///
/// ```
/// use rations_client::IndexField;
///
/// let title = IndexField::text("title").alias("name").weight(2.0).no_stem();
/// let cat = IndexField::tag("cat").separator('|').case_sensitive().sortable();
/// let price = IndexField::numeric("price").sortable();
/// # let _ = (title, cat, price);
/// ```
#[derive(Clone, Debug)]
pub struct IndexField(pb::IndexField);

impl IndexField {
    fn new(name: &str, kind: pb::IndexFieldType) -> IndexField {
        IndexField(pb::IndexField {
            name: name.to_owned(),
            r#type: kind as i32,
            ..Default::default()
        })
    }

    /// A text field: matched by its words.
    pub fn text(name: &str) -> IndexField {
        IndexField::new(name, pb::IndexFieldType::Text)
    }

    /// A tag field: a list of tags.
    pub fn tag(name: &str) -> IndexField {
        IndexField::new(name, pb::IndexFieldType::Tag)
    }

    /// A numeric field.
    pub fn numeric(name: &str) -> IndexField {
        IndexField::new(name, pb::IndexFieldType::Numeric)
    }

    /// The name queries use for the field.
    #[must_use]
    pub fn alias(mut self, alias: &str) -> IndexField {
        self.0.alias = alias.to_owned();
        self
    }

    /// The field is marked as sortable.
    #[must_use]
    pub fn sortable(mut self) -> IndexField {
        self.0.sortable = true;
        self
    }

    /// A sortable field sorts by its value as written, not lower-cased.
    #[must_use]
    pub fn unf(mut self) -> IndexField {
        self.0.unf = true;
        self
    }

    /// The field is stored, not indexed.
    #[must_use]
    pub fn no_index(mut self) -> IndexField {
        self.0.no_index = true;
        self
    }

    /// The separator of a tag field (one character).
    #[must_use]
    pub fn separator(mut self, separator: char) -> IndexField {
        self.0.separator = separator.to_string();
        self
    }

    /// A tag field matches with case.
    #[must_use]
    pub fn case_sensitive(mut self) -> IndexField {
        self.0.case_sensitive = true;
        self
    }

    /// Queries may find an empty value.
    #[must_use]
    pub fn index_empty(mut self) -> IndexField {
        self.0.index_empty = true;
        self
    }

    /// Queries may find the hashes that lack the field.
    #[must_use]
    pub fn index_missing(mut self) -> IndexField {
        self.0.index_missing = true;
        self
    }

    /// The words of a text field are not stemmed.
    #[must_use]
    pub fn no_stem(mut self) -> IndexField {
        self.0.no_stem = true;
        self
    }

    /// The weight of a text field in scores.
    #[must_use]
    pub fn weight(mut self, weight: f64) -> IndexField {
        self.0.weight = Some(weight);
        self
    }

    /// Keeps a suffix trie for the field. It is stored and shown, nothing more.
    #[must_use]
    pub fn with_suffix_trie(mut self) -> IndexField {
        self.0.with_suffix_trie = true;
        self
    }

    /// The analyzer of a text field: a built-in one (`english`, `standard`, `keyword` or another
    /// language, such as `spanish` or `chinese`) or a custom analyzer of the index
    /// ([`IndexDefinition::analyzer`]). Without it a field has the analyzer of the
    /// [language of the index](IndexDefinition::language), or `standard` with
    /// [`no_stem`](Self::no_stem); the two cannot be given together.
    #[must_use]
    pub fn analyzer(mut self, name: &str) -> IndexField {
        self.0.analyzer = Some(name.to_owned());
        self
    }

    /// The languages of a text field, each a code (`en`, `pt-br`) and the analyzer of its text: a
    /// built-in one or a custom analyzer of the index. A later call adds its languages. A field may
    /// have at most 64.
    ///
    /// Each language is a version of the field: a text field of its own that reads the hash field
    /// `name.code`. The hash field `name` itself is not indexed. A query reaches one version by its
    /// full name (`@description.en:(shoes)`) or with
    /// [`TextQuery::language`](crate::TextQuery::language), and all of them by the name of the
    /// field. An [`analyzer`](Self::analyzer) or [`no_stem`](Self::no_stem) cannot be given with it.
    ///
    /// ```
    /// use rations_client::IndexField;
    ///
    /// let field = IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]);
    /// # let _ = field;
    /// ```
    #[must_use]
    pub fn languages(mut self, languages: &[(&str, &str)]) -> IndexField {
        let languages = languages.iter().map(|(code, analyzer)| pb::FieldLanguage {
            code: (*code).to_owned(),
            analyzer: (*analyzer).to_owned(),
        });
        self.0.languages.extend(languages);
        self
    }
}

/// An index to create: its name, the hashes it holds and its schema.
///
/// ```
/// use rations_client::{IndexDefinition, IndexField};
///
/// let shop = IndexDefinition::new("shop")
///     .prefix("item:")
///     .field(IndexField::text("title"))
///     .field(IndexField::tag("cat"))
///     .field(IndexField::numeric("price").sortable());
/// # let _ = shop;
/// ```
#[derive(Clone, Debug)]
pub struct IndexDefinition(pb::CreateIndexRequest);

impl IndexDefinition {
    /// An index with no fields yet; it holds every hash until a [`prefix`](Self::prefix) is
    /// given.
    pub fn new(name: &str) -> IndexDefinition {
        IndexDefinition(pb::CreateIndexRequest {
            name: name.to_owned(),
            ..Default::default()
        })
    }

    /// Adds a key prefix: the index holds the hashes whose key starts with one of them.
    #[must_use]
    pub fn prefix(mut self, prefix: &str) -> IndexDefinition {
        self.0.prefixes.push(prefix.to_owned());
        self
    }

    /// A filter expression: only the hashes it is true for are indexed.
    #[must_use]
    pub fn filter(mut self, expression: &str) -> IndexDefinition {
        self.0.filter = expression.to_owned();
        self
    }

    /// The default score of the index's documents, from 0 to 1.
    #[must_use]
    pub fn default_score(mut self, score: f64) -> IndexDefinition {
        self.0.default_score = Some(score);
        self
    }

    /// The language of the index, `english` without one: the built-in analyzer, such as `spanish`, of
    /// each text field that has no [`analyzer`](IndexField::analyzer),
    /// [`no_stem`](IndexField::no_stem) or [`languages`](IndexField::languages), also of a field that
    /// is added later. The server refuses a name that is no language.
    #[must_use]
    pub fn language(mut self, language: &str) -> IndexDefinition {
        self.0.language = language.to_owned();
        self
    }

    /// A storage option of the index, which `index_info` shows. With `NoOffsets` the index refuses
    /// phrases, `slop` and `in_order`, and `highlight` marks no word. With `NoHl` `highlight`
    /// marks no word. The other options change nothing.
    #[must_use]
    pub fn storage_option(mut self, option: pb::IndexStorageOption) -> IndexDefinition {
        self.0.storage_options.push(option as i32);
        self
    }

    /// Defines a custom analyzer, which text fields name with [`IndexField::analyzer`] and
    /// [`IndexField::languages`]. Its name may not be a built-in's and may not be used twice.
    /// [`AnalyzerDef`] has an example.
    #[must_use]
    pub fn analyzer(mut self, name: &str, definition: AnalyzerDef) -> IndexDefinition {
        self.0.analyzers.push(pb::NamedAnalyzer {
            name: name.to_owned(),
            definition: Some(definition.into()),
        });
        self
    }

    /// The priority of the index, 0 without one: where a call names a key prefix
    /// ([`Client::search_prefix`]) and several indexes can answer it, the one with the highest
    /// priority does. It cannot be changed later. Give one only when every pod runs a version that
    /// knows priorities.
    #[must_use]
    pub fn priority(mut self, priority: i32) -> IndexDefinition {
        self.0.priority = priority;
        self
    }

    /// Adds a field to the schema.
    #[must_use]
    pub fn field(mut self, field: IndexField) -> IndexDefinition {
        self.0.fields.push(field.0);
        self
    }
}

impl Client {
    /// Creates an index over the hashes under its prefixes. Fails with
    /// `ALREADY_EXISTS` if the name is taken.
    pub async fn create_index(&self, index: &IndexDefinition) -> Result<()> {
        let message = index.0.clone();
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.create_index(request).await }
        })
        .await
        .map(|_| ())
    }

    /// Adds fields to an index; it is rebuilt over its hashes.
    pub async fn alter_index(&self, name: &str, add: Vec<IndexField>) -> Result<()> {
        let message = pb::AlterIndexRequest {
            name: name.to_owned(),
            add_fields: add.into_iter().map(|f| f.0).collect(),
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.alter_index(request).await }
        })
        .await
        .map(|_| ())
    }

    /// Sets the synonym group `group` of the index `index` (its name, not an alias) to `words`,
    /// in place of the words it had: a search for one of them then finds the others too. Fails
    /// with `INVALID_ARGUMENT`, and changes nothing, without words, with a word that is empty or
    /// has white space, with more than 100 words or for a 1,001st group, and with `NOT_FOUND` if
    /// there is no such index. It may be sent again, and is after `UNAVAILABLE`.
    ///
    /// ```no_run
    /// # async fn run(client: rations_client::Client) -> rations_client::Result<()> {
    /// client.set_synonym_group("shop", "cars", &["car", "auto"]).await?;
    /// assert_eq!(client.synonym_groups("shop").await?[0].name, "cars");
    /// client.delete_synonym_group("shop", "cars").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn set_synonym_group<S: AsRef<str>>(
        &self,
        index: &str,
        group: &str,
        words: &[S],
    ) -> Result<()> {
        let message = pb::SetSynonymGroupRequest {
            index: index.to_owned(),
            group: group.to_owned(),
            words: words.iter().map(|w| w.as_ref().to_owned()).collect(),
        };
        self.call(Kind::Idempotent, |mut c| {
            let request = message.clone();
            async move { c.set_synonym_group(request).await }
        })
        .await
        .map(|_| ())
    }

    /// Deletes the synonym group `group` of the index `index` (its name, not an alias). Fails with
    /// `INVALID_ARGUMENT` if there is no such group.
    pub async fn delete_synonym_group(&self, index: &str, group: &str) -> Result<()> {
        let message = pb::DeleteSynonymGroupRequest {
            index: index.to_owned(),
            group: group.to_owned(),
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.delete_synonym_group(request).await }
        })
        .await
        .map(|_| ())
    }

    /// The synonym groups of an index (by name or alias), in the order of their names.
    pub async fn synonym_groups(&self, index: &str) -> Result<Vec<pb::SynonymGroup>> {
        let message = pb::SynonymGroupsRequest {
            index: index.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.synonym_groups(request).await }
        })
        .await
        .map(|r| r.groups)
    }

    /// Drops an index; its hashes stay unless `delete_documents`.
    pub async fn drop_index(&self, name: &str, delete_documents: bool) -> Result<()> {
        let message = pb::DropIndexRequest {
            name: name.to_owned(),
            delete_documents,
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move { c.drop_index(request).await }
        })
        .await
        .map(|_| ())
    }

    /// The names of the indexes, sorted.
    pub async fn list_indexes(&self) -> Result<Vec<String>> {
        self.call(Kind::Read, |mut c| {
            let request = pb::ListIndexesRequest {};
            async move { c.list_indexes(request).await }
        })
        .await
        .map(|r| r.names)
    }

    /// An index's definition and how many hashes it holds. `name` may be an alias.
    pub async fn index_info(&self, name: &str) -> Result<pb::GetIndexResponse> {
        let message = pb::GetIndexRequest {
            name: name.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.get_index(request).await }
        })
        .await
    }

    async fn alias_call(&self, op: AliasOp, alias: &str, index: &str) -> Result<()> {
        let message = pb::AliasRequest {
            alias: alias.to_owned(),
            index: index.to_owned(),
        };
        self.call(Kind::Once, |mut c| {
            let request = message.clone();
            async move {
                match op {
                    AliasOp::Add => c.add_alias(request).await,
                    AliasOp::Update => c.update_alias(request).await,
                    AliasOp::Delete => c.delete_alias(request).await,
                }
            }
        })
        .await
        .map(|_| ())
    }

    /// `alias` names `index`. Fails with `ALREADY_EXISTS` if it is taken.
    pub async fn add_alias(&self, alias: &str, index: &str) -> Result<()> {
        self.alias_call(AliasOp::Add, alias, index).await
    }

    /// `alias` names `index`, moved from the index it named before.
    pub async fn update_alias(&self, alias: &str, index: &str) -> Result<()> {
        self.alias_call(AliasOp::Update, alias, index).await
    }

    /// Removes an alias.
    pub async fn delete_alias(&self, alias: &str) -> Result<()> {
        self.alias_call(AliasOp::Delete, alias, "").await
    }

    /// The distinct values of a tag field, sorted.
    pub async fn tag_values(&self, index: &str, field: &str) -> Result<Vec<Vec<u8>>> {
        let message = pb::TagValuesRequest {
            index: index.to_owned(),
            field: field.to_owned(),
        };
        self.call(Kind::Read, |mut c| {
            let request = message.clone();
            async move { c.tag_values(request).await }
        })
        .await
        .map(|r| r.values)
    }
}

#[derive(Clone, Copy)]
enum AliasOp {
    Add,
    Update,
    Delete,
}
