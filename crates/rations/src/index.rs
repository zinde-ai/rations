//! Index definitions: the fields an index covers, their types and options, the
//! key prefixes and the `filter`.
//!
//! An index definition is what the engine needs to turn a hash into a record of a collection:
//! [`IndexDef::schema`] gives the collection's schema, and [`IndexDef::admits`] says which
//! hashes belong to the index. [`encode`] and [`decode`] keep a definition in bytes.
//!
//! ```
//! use rations::db::Config;
//! use rations::engine::{IndexDefinition, IndexField, Rations};
//! use rations::index::Kind;
//!
//! let engine = Rations::new(Config::default());
//! engine.create_index(
//!     &IndexDefinition::new("shop")
//!         .prefix("item:")
//!         .field(IndexField::text("name"))
//!         .field(IndexField::numeric("price")),
//! )?;
//! let def = engine.definition("shop")?;
//! assert_eq!(def.name, "shop");
//! assert_eq!(def.attributes[1].kind, Kind::Numeric);
//! assert!(def.covers("item:1"));
//! # Ok::<(), rations::Error>(())
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::analyzer::{
    Analyzer, AnalyzerDef, CompiledAnalyzer, Dictionary, Features, Filter, Language, Tokenizer,
    BUILTIN_NAMES,
};
use crate::expr::{self, Expr, ParseError, Val};
use crate::schema::{Schema, TagOptions};
use crate::{Error, Number, Result};

/// The type of an indexed field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A tag field: matched by its tags, the value split on the separator (T082); an index
    /// created before T082 matches the whole value ([`Attribute::tokenized`]).
    Tag,
    /// A numeric field.
    Numeric,
    /// A text field: a whole value, matched exactly.
    Text,
}

impl Kind {
    /// The type's name in `create_index` and `index_info`.
    pub fn name(self) -> &'static str {
        match self {
            Kind::Tag => "TAG",
            Kind::Numeric => "NUMERIC",
            Kind::Text => "TEXT",
        }
    }
}

/// One field of an index's schema.
#[derive(Clone, Debug, PartialEq)]
pub struct Attribute {
    /// The hash field it reads.
    pub identifier: String,
    /// The name queries use (the alias, else the identifier).
    pub alias: String,
    /// Its type.
    pub kind: Kind,
    /// `sortable` was given (every Rations field sorts; this only shows in `index_info`).
    pub sortable: bool,
    /// `unf` was given.
    pub unf: bool,
    /// `no_index`: the field is stored, not indexed.
    pub noindex: bool,
    /// `case_sensitive` was given on a tag.
    pub casesensitive: bool,
    /// A tag's separator (`separator`, default `,`).
    pub separator: u8,
    /// `index_missing` (T112): queries may find the hashes that lack the field with
    /// `ismissing(@f)`. `false` for a field of an index created before T112.
    pub indexmissing: bool,
    /// `index_empty` (T113), on a tag or text field: queries may find an empty value (`@f:{""}`,
    /// `@f:""`), and a tag keeps the empty tags of its values. `false` for a field of an
    /// index created before T113.
    pub indexempty: bool,
    /// A tag of an index created since T082: its collection field is a tag field,
    /// matched by tokens. `false` for one created before, which keeps matching the whole
    /// value, case-sensitively, until the index is created again.
    ///
    /// On a `sortable` text without `unf` of an index created since T107: its collection
    /// field is a whole-value tag that sorts and groups by its lower-cased value
    /// (`Attribute::library_tag`). `false` for one created before, which stays a plain
    /// text field.
    pub tokenized: bool,
    /// A text of an index created since T161: its collection field is matched by words
    ///, as Redis matches full-text search, and no longer by its whole value.
    /// `false` for one created before, which keeps matching the whole value.
    pub words: bool,
    /// `no_stem` was given on a text (T164): its words are not stemmed.
    pub nostem: bool,
    /// A text of an index created since T164 that is not `no_stem`: each word is also indexed
    /// under its English stem, and a word of a query finds the words that share it.
    /// `false` for a word field from before, which stays matched by its exact words.
    pub stems: bool,
    /// `with_suffix_trie` was given on a text or a tag (T166): stored and shown by `index_info`,
    /// and nothing else (Rations finds a suffix or an infix by reading the words).
    pub suffixtrie: bool,
    /// `weight` of a text (T176), 1 without it: what one occurrence of a word of the field
    /// counts in a score.
    pub weight: f64,
    /// The analyzer a text field names (`analyzer`): a built-in one or a custom analyzer of the
    /// index ([`IndexDef::analyzers`]). `None` when none was named, whatever the field's other
    /// options say; [`Attribute::analyzer_name`] gives the analyzer the field has either way.
    /// A named one decides how the words are matched, whatever `stems` says.
    pub analyzer: Option<String>,
    /// The language of a version of a text field that declares languages
    /// ([`IndexField::languages`](crate::engine::IndexField::languages)): each version is a field of
    /// its own, whose `identifier` and `alias` end in `.` and this code. `None` for any other field.
    pub language: Option<String>,
}

/// `name` without the `.` and the code that end the name of a language version.
fn without_language<'a>(name: &'a str, language: Option<&str>) -> &'a str {
    language
        .and_then(|code| name.strip_suffix(code)?.strip_suffix('.'))
        .unwrap_or(name)
}

impl Attribute {
    /// The name of the field as it was declared: the `alias`, without the language for a version of
    /// a field with [languages](Attribute::language). In a query it stands for all the versions.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// let field = IndexField::text("description").languages(&[("en", "english"), ("es", "standard")]);
    /// engine.create_index(&IndexDefinition::new("shop").field(field))?;
    /// let def = engine.definition("shop")?;
    /// let version = &def.attributes[1];
    /// assert_eq!((version.alias.as_str(), version.field_name()), ("description.es", "description"));
    /// assert_eq!(version.language.as_deref(), Some("es"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn field_name(&self) -> &str {
        without_language(&self.alias, self.language.as_deref())
    }

    /// The hash field as it was declared, without the language of a version.
    pub(crate) fn field_identifier(&self) -> &str {
        without_language(&self.identifier, self.language.as_deref())
    }

    /// The analyzer of a text field: the one it names, else what its options mean: `standard`
    /// for `no_stem`, `english` for any other field matched by words, and `keyword` (the whole
    /// value) for a field of an index created before words. `None` for a field of another type,
    /// or a `no_index` one that names none.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// engine.create_index(
    ///     &IndexDefinition::new("i")
    ///         .field(IndexField::text("a"))
    ///         .field(IndexField::text("b").no_stem())
    ///         .field(IndexField::text("c").analyzer("keyword"))
    ///         .field(IndexField::tag("d")),
    /// )?;
    /// let def = engine.definition("i")?;
    /// let names: Vec<_> = def.attributes.iter().map(|a| a.analyzer_name()).collect();
    /// assert_eq!(names, [Some("english"), Some("standard"), Some("keyword"), None]);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn analyzer_name(&self) -> Option<&str> {
        if self.kind != Kind::Text {
            return None;
        }
        match &self.analyzer {
            Some(name) => Some(name),
            None if self.noindex => None,
            None if !self.words => Some("keyword"),
            None if self.nostem => Some("standard"),
            None => Some("english"),
        }
    }

    /// The library's options for this tag: Redis sorts and groups a `sortable` tag by its
    /// lower-cased value unless it is `unf` or `case_sensitive` (which implies `unf`).
    pub fn tag_options(&self) -> TagOptions {
        TagOptions {
            separator: self.separator,
            case_sensitive: self.casesensitive,
            fold_sort: self.sortable && !self.unf,
            whole: false,
            keep_empty: self.indexempty,
            words: false,
            stem: false,
            analyzer: None,
        }
    }

    /// The library tag options of a field whose collection field is a tag field, or `None`
    /// for a plain text or numeric one: a tag since T082 ([`Attribute::tag_options`]),
    /// and a `sortable` text without `unf` since T107, a whole-value tag matched exactly
    /// that sorts and groups by its lower-cased value, as Redis reads it from its sort
    /// vector.
    ///
    /// A text field matched by words has the options of its built-in analyzer. A custom analyzer is
    /// defined by the index, so it is not in these options: [`IndexDef::field_options`] gives
    /// them with it.
    pub fn library_tag(&self) -> Option<TagOptions> {
        match self.kind {
            // A `TEXT` matched by words sorts and groups by its lower-cased whole value when
            // it is `SORTABLE` without `UNF`, as Redis reads it from its sort vector.
            Kind::Text if self.words => {
                let builtin = (self.analyzer.as_deref()).map(Analyzer::known);
                let options = match builtin {
                    // `english` and `standard` need no definition, and are kept without one.
                    None | Some(Some(Analyzer::English | Analyzer::Standard) | None) => {
                        TagOptions {
                            words: true,
                            stem: builtin
                                .map_or(self.stems, |a| matches!(a, Some(Analyzer::English))),
                            ..TagOptions::default()
                        }
                    }
                    Some(Some(other)) => analyzed(other.definition()),
                };
                Some(self.text_options(options))
            }
            Kind::Tag if self.tokenized => Some(self.tag_options()),
            Kind::Text if self.tokenized => Some(TagOptions {
                separator: b',',
                case_sensitive: true,
                fold_sort: true,
                whole: true,
                // A whole value is its one token, an empty one included.
                keep_empty: false,
                words: false,
                stem: false,
                analyzer: None,
            }),
            _ => None,
        }
    }

    /// `options` with what does not depend on the analyzer of a text field: how it sorts and
    /// whether it keeps an empty value.
    fn text_options(&self, options: TagOptions) -> TagOptions {
        TagOptions {
            fold_sort: self.sortable && !self.unf,
            keep_empty: self.indexempty,
            ..options
        }
    }
}

/// The options of a field with an analyzer that was checked before; its pattern is compiled when
/// it first runs.
fn analyzed(definition: AnalyzerDef) -> TagOptions {
    TagOptions::with_analyzer(Arc::new(CompiledAnalyzer::unchecked(
        definition,
        &Features::default(),
    )))
}

use crate::synonyms::Group;
pub use crate::synonyms::Synonyms;

/// An index definition.
#[derive(Clone, Debug)]
pub struct IndexDef {
    /// The index's name, also the name of its collection.
    pub name: String,
    /// The key prefixes whose hashes it holds (`[""]` for all keys).
    pub prefixes: Vec<String>,
    /// The default score of its documents (T151), from 0 to 1; `1` when none is given.
    /// `index_info` reports it, and it multiplies the scores of an index with a text field.
    pub default_score: f64,
    /// The storage options given to `create_index` (T158), as bits ([`OPTIONS`]).
    /// `index_info` reports them. Two of them change a search: see
    /// [`StorageOption`](crate::engine::StorageOption).
    pub options: u8,
    /// The `filter` expression (T170): only the hashes it is true for are indexed; `None`
    /// indexes every hash under the prefixes.
    pub filter: Option<HashFilter>,
    /// The custom analyzers: a name and its definition each, in the order given.
    /// A text field names one of these or a built-in analyzer ([`Attribute::analyzer`]).
    pub analyzers: Vec<(String, AnalyzerDef)>,
    /// Its schema, in the order given.
    pub attributes: Vec<Attribute>,
    /// The priority of the index when a call names a key prefix and Rations picks the index; the
    /// highest is picked first. `0` when none is given.
    pub priority: i32,
    /// Its synonym groups; none in a new index.
    pub synonyms: Synonyms,
    /// The language of its texts, in lower case, if it is not English: the built-in analyzer that
    /// each text field without one of its own gets when it joins the index
    /// ([`IndexDefinition::language`](crate::engine::IndexDefinition::language)).
    pub language: Option<String>,
    /// What its analyzers can use: that of the database it was read from
    /// ([`with_features`](IndexDef::with_features)). It is no part of the definition.
    #[doc(hidden)]
    pub features: Features,
}

impl PartialEq for IndexDef {
    fn eq(&self, other: &Self) -> bool {
        // Named one by one, so that a new field is not forgotten.
        let IndexDef {
            name,
            prefixes,
            default_score,
            options,
            filter,
            analyzers,
            attributes,
            priority,
            synonyms,
            language,
            features: _,
        } = self;
        *name == other.name
            && *prefixes == other.prefixes
            && *default_score == other.default_score
            && *options == other.options
            && *filter == other.filter
            && *analyzers == other.analyzers
            && *attributes == other.attributes
            && *priority == other.priority
            && *synonyms == other.synonyms
            && *language == other.language
    }
}

/// The `filter` expression of an index definition (T170): its text, as `index_info` shows it, and
/// its parsed form with the names of the hash fields it reads.
#[derive(Clone, Debug, PartialEq)]
pub struct HashFilter {
    source: String,
    expr: Expr,
    properties: Vec<String>,
}

impl HashFilter {
    /// Parses `source` with the expression language of an aggregation; a hash field may be
    /// any name, so only the functions and their arguments are checked.
    pub fn parse(source: &str) -> std::result::Result<HashFilter, ParseError> {
        HashFilter::parse_for(source, &[])
    }

    /// [`Self::parse`] for an index with `attributes`: a hash field that has languages may be
    /// followed by a `.` and one of them. As in the rest of a filter, a name is that of the hash
    /// field and not an alias.
    fn parse_for(
        source: &str,
        attributes: &[Attribute],
    ) -> std::result::Result<HashFilter, ParseError> {
        let expr = Expr::parse_with_languages(source.as_bytes(), &|name| {
            !stored_versions(attributes, name).is_empty()
        })?;
        let properties = expr.properties();
        expr.check(&properties).map_err(ParseError::Syntax)?;
        Ok(HashFilter {
            source: source.to_owned(),
            expr,
            properties,
        })
    }

    /// The error for a version the expression reads of a field that does not have that language.
    fn undeclared_language(&self, attributes: &[Attribute]) -> Option<Error> {
        self.properties
            .iter()
            .find_map(|name| undeclared_version(attributes, name))
    }

    /// The filter `source` of an index with `attributes`, or the error that refuses the index.
    fn of_index(source: &str, attributes: &[Attribute]) -> Result<HashFilter> {
        let parsed = HashFilter::parse_for(source, attributes).map_err(|e| match e {
            ParseError::Syntax(e) => syntax(format!("Failed to parse the index filter: {e}")),
            ParseError::Limit(e) => invalid(format!("The index filter is refused: {e}")),
        })?;
        match parsed.undeclared_language(attributes) {
            Some(error) => Err(error),
            None => Ok(parsed),
        }
    }

    /// The expression as it was written.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Whether the expression is true for the hash `key` with `fields`. A field the hash lacks,
    /// or an expression that fails on its values, leaves the hash out (Redis does not index
    /// it); `@__key` is the key.
    pub fn admits(&self, key: &str, fields: &[(Vec<u8>, Vec<u8>)]) -> bool {
        self.admits_fields(key, fields)
    }

    fn admits_fields<B: AsRef<[u8]>>(&self, key: &str, fields: &[(B, B)]) -> bool {
        let row: Vec<(String, Val)> = self
            .properties
            .iter()
            .filter_map(|name| {
                let value = if name == "__key" {
                    key.as_bytes().to_vec()
                } else {
                    // The last of a repeated name, as `HSET` keeps it.
                    fields
                        .iter()
                        .rev()
                        .find(|(n, _)| n.as_ref() == name.as_bytes())?
                        .1
                        .as_ref()
                        .to_vec()
                };
                Some((name.clone(), Val::Text(value)))
            })
            .collect();
        let has = |name: &str| row.iter().any(|(n, _)| n == name);
        self.expr
            .eval_in(
                &|name| {
                    row.iter()
                        .find(|(n, _)| n == name)
                        .map_or(&Val::Nil, |(_, v)| v)
                },
                &has,
            )
            .is_ok_and(|value| expr::truthy(&value))
    }
}

/// The language versions among `attributes` of the hash field `name`; none if it has no languages.
fn stored_versions<'a>(attributes: &'a [Attribute], name: &str) -> Vec<&'a Attribute> {
    attributes
        .iter()
        .filter(|a| a.language.is_some() && a.field_identifier() == name)
        .collect()
}

/// The error for `name` if it is `field.code`, where the hash field `field` has languages among
/// `attributes` and `code` is none of them.
fn undeclared_version(attributes: &[Attribute], name: &str) -> Option<Error> {
    let (field, code) = name.rsplit_once('.')?;
    let versions = stored_versions(attributes, field);
    (!versions.is_empty() && versions.iter().all(|a| a.identifier != name))
        .then(|| no_such_language(field, code, &versions))
}

impl IndexDef {
    /// Checks the analyzers of a new index: a custom one has a name that is not a built-in's, not
    /// used twice, and a definition that [`AnalyzerDef::validate`] accepts; and every analyzer a field names
    /// is a built-in or a custom one. The error names the known analyzers. A field may have
    /// at most 64 languages. An analyzer that this build lacks is an error that says so.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config::default());
    /// let field = IndexField::text("a").analyzer("klingon");
    /// let error = engine
    ///     .create_index(&IndexDefinition::new("i").field(field))
    ///     .unwrap_err()
    ///     .to_string();
    /// assert!(error.contains("klingon") && error.contains("english, standard, keyword"));
    /// ```
    pub fn check_analyzers(&self) -> Result<()> {
        if let Some(why) = self.too_many_languages() {
            return Err(invalid(why));
        }
        self.check_analyzers_with(AnalyzerDef::check_name, AnalyzerDef::check_rules)?;
        // Where the files of a dictionary are, only the database knows.
        self.used_analyzers()
            .try_for_each(|definition| Features::default().check_built(&definition))
    }

    /// The definition as a database reads it: its analyzers use the dictionaries of `features`.
    #[doc(hidden)]
    #[must_use]
    pub fn with_features(self, features: &Features) -> IndexDef {
        IndexDef {
            features: features.clone(),
            ..self
        }
    }

    /// Refuses a definition with an analyzer that cannot run with `features`.
    pub(crate) fn check_available(&self, features: &Features) -> Result<()> {
        self.used_analyzers()
            .try_for_each(|definition| features.check(&definition))
    }

    /// The analyzers of the index, those its fields name and that of its language, which a field may
    /// get later.
    pub(crate) fn used_analyzers(&self) -> impl Iterator<Item = AnalyzerDef> + '_ {
        let of_fields = self.attributes.iter().filter_map(|a| {
            let name = a.analyzer.as_deref()?;
            // An index may have its own analyzer of a name that became a built-in one later.
            let own = self.analyzers.iter().any(|(known, _)| known == name);
            (!own).then(|| Analyzer::known(name))?
        });
        let own = self.analyzers.iter().map(|(_, own)| own.clone());
        let of_language = self.language.as_deref().and_then(Analyzer::known);
        own.chain(of_fields.chain(of_language).map(|a| a.definition()))
    }

    /// The fields `added` as this index takes them: in an index with a language, each text field that
    /// is indexed and does not say how it is analyzed gets the analyzer of that language.
    #[doc(hidden)]
    #[must_use]
    pub fn in_its_language(&self, added: &[Attribute]) -> Vec<Attribute> {
        let mut added = added.to_vec();
        if let Some(language) = &self.language {
            // Only an indexed text field is matched by words. The version of a field with languages
            // names its analyzer.
            let plain = |a: &&mut Attribute| a.words && !a.nostem && a.analyzer.is_none();
            for field in added.iter_mut().filter(plain) {
                field.analyzer = Some(language.clone());
            }
        }
        added
    }

    /// [`check_analyzers`](IndexDef::check_analyzers) for an index that exists and is altered: it
    /// may keep a custom analyzer whose name became a built-in one later.
    pub(crate) fn check_altered(&self) -> Result<()> {
        if let Some(why) = self.too_many_languages() {
            return Err(invalid(why));
        }
        self.check_analyzers_with(AnalyzerDef::check_stored_name, AnalyzerDef::check_rules)
    }

    /// Checks that the filter reads with the attributes of this definition, as [`decode`] will
    /// read it: one built by hand may come from an index with other fields.
    pub(crate) fn check_filter(&self) -> Result<()> {
        match &self.filter {
            Some(filter) => HashFilter::of_index(&filter.source, &self.attributes).map(|_| ()),
            None => Ok(()),
        }
    }

    /// Why the definition cannot stand, if one field of it has more than [`MAX_LANGUAGES`].
    fn too_many_languages(&self) -> Option<String> {
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for version in self.attributes.iter().filter(|a| a.language.is_some()) {
            *counts.entry(version.field_name()).or_default() += 1;
        }
        let (field, count) = counts
            .into_iter()
            .filter(|(_, n)| *n > MAX_LANGUAGES)
            .min()?;
        Some(over_the_limit(field, count))
    }

    /// The checks of [`check_analyzers`](IndexDef::check_analyzers) but the number of languages of a
    /// field, with `check_name` for the name and `check` for the definition of each custom analyzer.
    fn check_analyzers_with(
        &self,
        check_name: fn(&str) -> Result<()>,
        check: fn(&AnalyzerDef) -> Result<()>,
    ) -> Result<()> {
        if let Some(language) = &self.language {
            // English is kept as no language.
            if !is_index_language(language) || language == ENGLISH {
                return Err(no_index_language(language));
            }
        }
        let mut names = HashSet::with_capacity(self.analyzers.len());
        for (name, definition) in &self.analyzers {
            if name.is_empty() {
                return Err(invalid("an analyzer needs a name"));
            }
            check_name(name)?;
            if !names.insert(name.as_str()) {
                return Err(invalid(format!("the analyzer {name:?} is defined twice")));
            }
            check(definition).map_err(|e| invalid(format!("analyzer {name:?}: {e}")))?;
        }
        for a in &self.attributes {
            let Some(name) = &a.analyzer else { continue };
            if !BUILTIN_NAMES.contains(&name.as_str()) && !names.contains(name.as_str()) {
                return Err(self.unknown_analyzer(name, &format!("on field `{}`", a.alias)));
            }
        }
        Ok(())
    }

    /// The definition of the analyzer a field of this index may call `name`: a custom one of the
    /// index or a built-in, also one this build lacks. The error names the known analyzers.
    pub(crate) fn analyzer_named(&self, name: &str) -> Result<AnalyzerDef> {
        if let Some((_, definition)) = self.analyzers.iter().find(|(known, _)| known == name) {
            return Ok(definition.clone());
        }
        Analyzer::known(name)
            .map(|builtin| builtin.definition())
            .ok_or_else(|| self.unknown_analyzer(name, &format!("of index {:?}", self.name)))
    }

    /// The error for an analyzer the index does not have, `place` being where it was named.
    fn unknown_analyzer(&self, name: &str, place: &str) -> Error {
        let custom: Vec<&str> = self.analyzers.iter().map(|(n, _)| n.as_str()).collect();
        invalid(format!(
            "unknown analyzer {name:?} {place}; the built-in analyzers are {}{}",
            BUILTIN_NAMES.join(", "),
            if custom.is_empty() {
                "; the index defines no custom analyzers".to_owned()
            } else {
                format!("; the custom analyzers are {}", custom.join(", "))
            }
        ))
    }

    /// The language versions of the field declared as `name`; none if it has no languages.
    pub(crate) fn versions(&self, name: &str) -> Vec<&Attribute> {
        self.attributes
            .iter()
            .filter(|a| a.language.is_some() && a.field_name() == name)
            .collect()
    }

    /// Whether an expression may read a version of `name`: a field with languages, by the name it
    /// was declared as or by that of its hash field, which a `load` may use too.
    pub(crate) fn has_versions(&self, name: &str) -> bool {
        !self.versions(name).is_empty() || !stored_versions(&self.attributes, name).is_empty()
    }

    /// The attributes a query means by `name`: the one called that, or all the language versions of
    /// the field declared as that, which differ in nothing but language and analyzer.
    pub(crate) fn fields_named(&self, name: &str) -> Vec<&Attribute> {
        match self.attributes.iter().find(|a| a.alias == name) {
            Some(attribute) => vec![attribute],
            None => self.versions(name),
        }
    }

    /// The error for `name` where one field is needed, if it is that of a field with languages, or a
    /// version it does not have.
    pub(crate) fn not_one_field(&self, name: &str) -> Option<Error> {
        let versions = self.versions(name);
        let Some(first) = versions.first() else {
            return self.undeclared_language(name);
        };
        Some(invalid(format!(
            "the field `{name}` has the languages {}, and one field is needed here: name one of them, such as `{}`",
            languages_of(&versions),
            first.alias
        )))
    }

    /// The error for `name` if it is `field.code`, where the field has languages and `code` is none
    /// of them.
    pub(crate) fn undeclared_language(&self, name: &str) -> Option<Error> {
        let (field, code) = name.rsplit_once('.')?;
        let versions = self.versions(field);
        (!versions.is_empty() && self.fields_named(name).is_empty())
            .then(|| no_such_language(field, code, &versions))
    }

    /// [`undeclared_language`](Self::undeclared_language) for a name an expression reads, which may
    /// also be that of the hash field (see [`has_versions`](Self::has_versions)).
    pub(crate) fn undeclared_in_expression(&self, name: &str) -> Option<Error> {
        if !self.fields_named(name).is_empty() {
            return None;
        }
        self.undeclared_language(name)
            .or_else(|| undeclared_version(&self.attributes, name))
    }

    /// Whether the hash under `key` belongs to this index.
    pub fn covers(&self, key: &str) -> bool {
        self.prefixes.iter().any(|p| key.starts_with(p.as_str()))
    }

    /// Whether the hash `key` with `fields` is indexed: its key has one of the prefixes and it
    /// passes the `filter`, if there is one (T170).
    pub fn admits(&self, key: &str, fields: &[(Vec<u8>, Vec<u8>)]) -> bool {
        self.admits_fields(key, fields)
    }

    /// [`admits`](Self::admits) for fields that are borrowed or owned.
    pub(crate) fn admits_fields<B: AsRef<[u8]>>(&self, key: &str, fields: &[(B, B)]) -> bool {
        self.covers(key)
            && self
                .filter
                .as_ref()
                .is_none_or(|f| f.admits_fields(key, fields))
    }

    /// The library options of the collection field of `attribute`, one of this index's:
    /// [`Attribute::library_tag`], and for a text field that names a custom analyzer of the index
    /// the options that analyzer gives.
    pub fn field_options(&self, attribute: &Attribute) -> Option<TagOptions> {
        let custom = attribute
            .analyzer
            .as_ref()
            .filter(|_| attribute.kind == Kind::Text && attribute.words)
            .and_then(|name| self.analyzers.iter().find(|(known, _)| known == name));
        let options = match custom {
            Some((_, definition)) => attribute.text_options(analyzed(definition.clone())),
            None => attribute.library_tag()?,
        };
        Some(options.with_dictionary(&self.features))
    }

    /// The Rations schema of the index's collection: the indexed attributes only.
    pub fn schema(&self) -> Schema {
        self.attributes
            .iter()
            .filter(|a| !a.noindex)
            .fold(Schema::new(), |schema, a| match a.kind {
                Kind::Tag | Kind::Text => match self.field_options(a) {
                    Some(options) => schema.tag(&a.identifier, options),
                    None => schema.text(&a.identifier),
                },
                Kind::Numeric => schema.numeric(&a.identifier),
            })
    }

    fn kind_of(&self, field: &str) -> Option<Kind> {
        self.attributes
            .iter()
            .find(|a| a.identifier == field && !a.noindex)
            .map(|a| a.kind)
    }

    /// Checks a hash's fields against the schema: names must be text, and a numeric field
    /// must hold a number (Redis would only leave such a document out of the index).
    pub fn check_fields(&self, key: &str, fields: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        self.check(key, fields)
    }

    /// [`check_fields`](Self::check_fields) for fields that are borrowed or owned.
    pub(crate) fn check<B: AsRef<[u8]>>(&self, key: &str, fields: &[(B, B)]) -> Result<()> {
        for (name, value) in fields {
            let Ok(name) = std::str::from_utf8(name.as_ref()) else {
                return Err(invalid(format!(
                    "hash '{key}' of index '{}' has a field name that is not valid UTF-8; indexed hashes need text field names",
                    self.name
                )));
            };
            if self.kind_of(name) == Some(Kind::Numeric) && Number::parse(value.as_ref()).is_err() {
                return Err(invalid(format!(
                    "field '{name}' of index '{}' is numeric and '{key}' holds a value that is not a number; Rations cannot leave it unindexed",
                    self.name
                )));
            }
        }
        Ok(())
    }
}

/// The languages of `versions`, as an error lists them.
fn languages_of(versions: &[&Attribute]) -> String {
    let mut codes: Vec<&str> = Vec::new();
    for code in versions.iter().filter_map(|a| a.language.as_deref()) {
        if !codes.contains(&code) {
            codes.push(code);
        }
    }
    codes.join(", ")
}

/// The error for the language `code`, which the field `name` does not have; `named` is what the
/// name stands for.
pub(crate) fn no_such_language(name: &str, code: &str, named: &[&Attribute]) -> Error {
    let languages = languages_of(named);
    invalid(if languages.is_empty() {
        format!("the field `{name}` does not have the language `{code}`: it declares no languages")
    } else {
        format!(
            "the field `{name}` does not have the language `{code}`; its languages are {languages}"
        )
    })
}

/// The error for the language `code`, which no field of the index `def` has.
pub(crate) fn no_language_in(def: &IndexDef, code: &str) -> Error {
    let languages = languages_of(&def.attributes.iter().collect::<Vec<_>>());
    invalid(if languages.is_empty() {
        format!("no field of the index has the language `{code}`: none declares languages")
    } else {
        format!("no field of the index has the language `{code}`; the declared languages are {languages}")
    })
}

/// The language of an index that names none.
const ENGLISH: &str = "english";

/// Whether an index may have the language `name`, in lower case: the name of a built-in analyzer that
/// is a language, also of one that this build lacks.
fn is_index_language(name: &str) -> bool {
    matches!(
        Analyzer::known(name),
        Some(Analyzer::Stemmed(_) | Analyzer::Dictionary(_))
    )
}

fn no_index_language(name: &str) -> Error {
    not_supported(&format!("the language {name}"))
}

/// The most languages one field may have. A query that names the field looks in all of them.
const MAX_LANGUAGES: usize = 64;

/// The error text for a field with `count` languages, more than [`MAX_LANGUAGES`].
fn over_the_limit(field: &str, count: usize) -> String {
    format!("field `{field}` has {count} languages: a field may have at most {MAX_LANGUAGES}")
}

/// The longest language code, in bytes.
const MAX_LANGUAGE_LEN: usize = 16;

/// Whether `code` has the form of a language code: two or three letters, then parts of letters and
/// digits after a `-` each, in lower case: `en`, `pt-br`, `zh-hant`. A language written in full
/// (`english`) has not, so it is never taken for the language of the stems of a query.
fn is_language_code(code: &str) -> bool {
    let mut parts = code.split('-');
    code.len() <= MAX_LANGUAGE_LEN
        && parts.next().is_some_and(|language| {
            (2..=3).contains(&language.len()) && language.bytes().all(|b| b.is_ascii_lowercase())
        })
        && parts.all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

/// The name that `new` shares with one of `known`, if there is one: no two fields may have the same
/// hash field or the same name in a query. The name of a field with languages is taken too.
pub(crate) fn clash<'a>(known: &[Attribute], new: &'a Attribute) -> Option<&'a str> {
    known.iter().find_map(|k| {
        [new.alias.as_str(), new.field_name()]
            .into_iter()
            .find(|name| [k.alias.as_str(), k.field_name()].contains(name))
            .or_else(|| {
                [new.identifier.as_str(), new.field_identifier()]
                    .into_iter()
                    .find(|name| [k.identifier.as_str(), k.field_identifier()].contains(name))
            })
    })
}

/// Whether `new` may join the fields `known` of an index, or why not. A language version may join the
/// field whose other versions are known, if that has all its options and not yet its language; any
/// other shared name is a [`clash`].
pub(crate) fn check_addition(known: &[Attribute], new: &Attribute) -> Result<()> {
    for k in known {
        let versions = k.language.is_some() && new.language.is_some();
        let same_name = k.field_name() == new.field_name();
        let same_hash_field = k.field_identifier() == new.field_identifier();
        if versions && (same_name || same_hash_field) {
            let name = k.field_name();
            let differs = [
                (!same_hash_field, "hash field"),
                (!same_name, "alias"),
                (k.weight != new.weight, "weight"),
                (k.sortable != new.sortable, "sortable"),
                (k.unf != new.unf, "unf"),
                (k.noindex != new.noindex, "no_index"),
                (k.indexempty != new.indexempty, "index_empty"),
                (k.indexmissing != new.indexmissing, "index_missing"),
                (k.suffixtrie != new.suffixtrie, "with_suffix_trie"),
            ];
            if let Some((_, option)) = differs.into_iter().find(|(differs, _)| *differs) {
                return Err(invalid(format!(
                    "field `{name}` has another `{option}` in the index: languages are added with the options that the field has"
                )));
            }
            if let Some(code) = new.language.as_ref().filter(|_| k.language == new.language) {
                return Err(invalid(format!(
                    "field `{name}` already has the language `{code}`"
                )));
            }
        } else if let Some(name) = clash(std::slice::from_ref(k), new) {
            return Err(syntax(format!("Duplicate field in schema - {name}")));
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ encoding

fn put_part(out: &mut Vec<u8>, part: &str) {
    out.extend_from_slice(&(part.len() as u32).to_le_bytes());
    out.extend_from_slice(part.as_bytes());
}

fn take_part(blob: &[u8]) -> Option<(String, &[u8])> {
    let (part, rest) = part_str(blob)?;
    Some((part.to_owned(), rest))
}

fn part_str(blob: &[u8]) -> Option<(&str, &[u8])> {
    let (len, rest) = blob.split_first_chunk::<4>()?;
    let len = u32::from_le_bytes(*len) as usize;
    let (part, rest) = rest.split_at_checked(len)?;
    Some((std::str::from_utf8(part).ok()?, rest))
}

/// The part before the synonym groups in a stored definition.
const SYNONYMS: &str = "SYNONYMS";

/// The part before the language of the index in a stored definition, and the word before it in the
/// words of one.
const LANGUAGE: &str = "LANGUAGE";

pub(crate) fn encode_group(name: &str, words: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    put_part(&mut out, name);
    put_part(&mut out, &words.len().to_string());
    for word in words {
        put_part(&mut out, word);
    }
    out
}

/// Reads the stored groups in name order, sharing groups whose bytes match the previous version.
fn read_synonyms(blob: &[u8], previous: Option<&Synonyms>) -> Option<Synonyms> {
    let (count, mut rest) = part_str(blob)?;
    let mut groups: Vec<Arc<Group>> = Vec::new();
    for _ in 0..count.parse::<usize>().ok()? {
        let (name, next) = part_str(rest)?;
        if groups
            .last()
            .is_some_and(|group| group.data.0.as_str() >= name)
        {
            return None;
        }
        let kept = previous.and_then(|synonyms| {
            let at = synonyms.position(name).ok()?;
            synonyms.entries().get(at)
        });
        if let Some((group, after)) =
            kept.and_then(|group| Some((group, rest.strip_prefix(group.encoded.as_slice())?)))
        {
            groups.push(Arc::clone(group));
            rest = after;
            continue;
        }
        let (count, next) = part_str(next)?;
        rest = next;
        let mut words = Vec::new();
        for _ in 0..count.parse::<usize>().ok()? {
            let (word, next) = part_str(rest)?;
            words.push(word.to_owned());
            rest = next;
        }
        let encoded = encode_group(name, &words);
        groups.push(Arc::new(Group::new((name.to_owned(), words), encoded)));
    }
    rest.is_empty().then(|| Synonyms::stored(groups))
}

/// The definition as bytes, to keep in a record; [`decode`] reads it back.
pub fn encode(def: &IndexDef) -> Vec<u8> {
    let mut out = Vec::new();
    put_part(&mut out, &def.prefixes.len().to_string());
    for prefix in &def.prefixes {
        put_part(&mut out, prefix);
    }
    put_part(&mut out, &def.attributes.len().to_string());
    for a in &def.attributes {
        put_part(&mut out, &a.identifier);
        put_part(&mut out, &a.alias);
        put_part(&mut out, a.kind.name());
        // Bits 0-3 since T071; bit 4 and the separator in bits 8-15 since T082 (bit 4 on a
        // TEXT since T107); bit 5 since T112; bit 6 since T113; bit 7 since T161; bits 16 and 17 since T164; bit 18 since T166, bit 19 since T176 (a weight other than 1 follows as one more part), bit 20 when the field names an analyzer (its name follows the weight), bit 21 on a language version (its names end in the code).
        let flags = u32::from(a.sortable)
            | u32::from(a.unf) << 1
            | u32::from(a.noindex) << 2
            | u32::from(a.casesensitive) << 3
            | u32::from(a.tokenized) << 4
            | u32::from(a.indexmissing) << 5
            | u32::from(a.indexempty) << 6
            | u32::from(a.words) << 7
            | u32::from(a.nostem) << 16
            | u32::from(a.stems) << 17
            | u32::from(a.suffixtrie) << 18
            | u32::from(a.weight != 1.0) << 19
            | u32::from(a.analyzer.is_some()) << 20
            | u32::from(a.language.is_some()) << 21
            | u32::from(a.separator) << 8;
        put_part(&mut out, &flags.to_string());
        if a.weight != 1.0 {
            put_part(&mut out, &a.weight.to_bits().to_string());
        }
        // Bit 20: the analyzer the field names follows, after the weight.
        if let Some(analyzer) = &a.analyzer {
            put_part(&mut out, analyzer);
        }
    }
    // Since T151: the default score, only when it is not 1, so a definition without the option
    // keeps its older bytes (and an older node can still read it).
    // The priority comes after all of these parts, also only when it is not 0.
    // The language and then the synonym groups follow the priority, which is then written also when
    // it is 0. A pod that does not know the language refuses the definition.
    let synonyms = def.synonyms.entries();
    let priority = def.priority != 0 || def.language.is_some() || !synonyms.is_empty();
    let analyzers = !def.analyzers.is_empty() || priority;
    if def.default_score != 1.0 || def.options != 0 || def.filter.is_some() || analyzers {
        put_part(&mut out, &def.default_score.to_bits().to_string());
    }
    // Since T158: the storage options, only when there are some, after the score.
    if def.options != 0 || def.filter.is_some() || analyzers {
        put_part(&mut out, &def.options.to_string());
    }
    // Since T170: the `FILTER` expression, only when there is one (or analyzers follow, then
    // an empty part says there is none).
    if def.filter.is_some() || analyzers {
        put_part(&mut out, def.filter.as_ref().map_or("", HashFilter::source));
    }
    // The custom analyzers, only when there are some (or a priority follows), as the words of the
    // `ANALYZERS` clause.
    if analyzers {
        for word in analyzer_words(&def.analyzers) {
            put_part(&mut out, &word);
        }
    }
    if priority {
        put_part(&mut out, &def.priority.to_string());
    }
    if let Some(language) = &def.language {
        put_part(&mut out, LANGUAGE);
        put_part(&mut out, language);
    }
    if !synonyms.is_empty() {
        put_part(&mut out, SYNONYMS);
        put_part(&mut out, &synonyms.len().to_string());
        out.reserve(synonyms.iter().map(|group| group.encoded.len()).sum());
        for group in synonyms {
            out.extend_from_slice(&group.encoded);
        }
    }
    out
}

/// The definition of the index `name` from the bytes [`encode`] made, or `None` for damaged ones,
/// also when an analyzer in them has a bad name, gram size or pattern length, a field names
/// an unknown one, or a field has too many languages.
///
/// Every search decodes the definitions, so no regex pattern is compiled here:
/// [`IndexDef::check_analyzers`] does that when an index is created or altered.
pub fn decode(name: &str, blob: &[u8]) -> Option<IndexDef> {
    decode_stored(name, blob).ok()
}

/// [`decode`], with the error for a damaged definition. It names the limit if a field has too many
/// languages.
///
/// ```
/// let error = rations::index::decode_stored("shop", b"no").unwrap_err();
/// assert_eq!(error.to_string(), "the definition of index 'shop' is damaged");
/// ```
pub fn decode_stored(name: &str, blob: &[u8]) -> Result<IndexDef> {
    decode_stored_reusing(name, blob, None)
}

/// Reads a stored definition, reusing the analysis of any unchanged synonym groups.
#[doc(hidden)]
pub fn decode_stored_reusing(
    name: &str,
    blob: &[u8],
    previous: Option<&Synonyms>,
) -> Result<IndexDef> {
    let damaged = |why: &str| invalid(format!("the definition of index '{name}' is damaged{why}"));
    let def = decode_parts(name, blob, previous).ok_or_else(|| damaged(""))?;
    if let Some(why) = def.too_many_languages() {
        return Err(damaged(&format!(": {why}")));
    }
    // Bytes cut where a part ends can read as an older layout, without the custom analyzers a
    // field names: that is damage too.
    def.check_analyzers_with(AnalyzerDef::check_stored_name, AnalyzerDef::check_limits)
        .map_err(|_| damaged(""))?;
    Ok(def)
}

/// The definition [`decode`] reads, before the checks of the whole of it.
fn decode_parts(name: &str, blob: &[u8], previous: Option<&Synonyms>) -> Option<IndexDef> {
    let (count, mut rest) = take_part(blob)?;
    let mut prefixes = Vec::new();
    for _ in 0..count.parse::<usize>().ok()? {
        let (prefix, next) = take_part(rest)?;
        prefixes.push(prefix);
        rest = next;
    }
    let (count, mut rest) = take_part(rest)?;
    let mut attributes = Vec::new();
    for _ in 0..count.parse::<usize>().ok()? {
        let (identifier, next) = take_part(rest)?;
        let (alias, next) = take_part(next)?;
        let (kind, next) = take_part(next)?;
        let (flags, next) = take_part(next)?;
        rest = next;
        let flags: u32 = flags.parse().ok()?;
        // Bit 19 (T176): the weight follows; before it, or without it, the weight is 1.
        let weight = if flags & (1 << 19) != 0 {
            let (bits, next) = take_part(rest)?;
            rest = next;
            f64::from_bits(bits.parse().ok()?)
        } else {
            1.0
        };
        // Bit 20: the analyzer the field names follows the weight.
        let analyzer = if flags & (1 << 20) != 0 {
            let (name, next) = take_part(rest)?;
            rest = next;
            Some(name)
        } else {
            None
        };
        // Bit 21: a language version, whose two names end in the code; it has an analyzer.
        let language = if flags & (1 << 21) != 0 {
            let (_, code) = identifier.rsplit_once('.')?;
            let same = alias.rsplit_once('.').is_some_and(|(_, c)| c == code);
            if !same || !is_language_code(code) || kind != "TEXT" || analyzer.is_none() {
                return None;
            }
            Some(code.to_owned())
        } else {
            None
        };
        let tokenized = flags & 16 != 0;
        attributes.push(Attribute {
            identifier,
            alias,
            language,
            kind: match kind.as_str() {
                "TAG" => Kind::Tag,
                "NUMERIC" => Kind::Numeric,
                "TEXT" => Kind::Text,
                _ => return None,
            },
            sortable: flags & 1 != 0,
            unf: flags & 2 != 0,
            noindex: flags & 4 != 0,
            casesensitive: flags & 8 != 0,
            // A definition from before T082 has no separator: it was always `,`.
            separator: if tokenized { (flags >> 8) as u8 } else { b',' },
            // A definition from before T112 has bit 5 clear: no field has it.
            indexmissing: flags & 32 != 0,
            // Nor bit 6 before T113.
            indexempty: flags & 64 != 0,
            tokenized,
            // Nor bit 7 before T161: a `TEXT` of an older index matches its whole value.
            words: flags & 128 != 0,
            // Nor bits 16 and 17 before T164: no word field of an older index is stemmed.
            nostem: flags & (1 << 16) != 0,
            stems: flags & (1 << 17) != 0,
            // Nor bit 18 before T166.
            suffixtrie: flags & (1 << 18) != 0,
            weight,
            analyzer,
        });
    }
    // A definition from before T151, or with the default score 1, ends after the attributes.
    let default_score = if rest.is_empty() {
        1.0
    } else {
        let (bits, next) = take_part(rest)?;
        rest = next;
        f64::from_bits(bits.parse().ok()?)
    };
    // A definition from before T158, or without storage options, ends after the score.
    let options = if rest.is_empty() {
        0
    } else {
        let (bits, next) = take_part(rest)?;
        rest = next;
        bits.parse().ok()?
    };
    // A definition from before T170, or without a filter, ends after the options.
    let filter = if rest.is_empty() {
        None
    } else {
        let (source, next) = take_part(rest)?;
        rest = next;
        // An empty source: no filter, and the custom analyzers follow. Without them it is
        // damage: a definition with neither ends before this part.
        if source.is_empty() {
            if rest.is_empty() {
                return None;
            }
            None
        } else {
            Some(HashFilter::parse_for(&source, &attributes).ok()?)
        }
    };
    // A definition without custom analyzers ends after the filter.
    let mut analyzers = Vec::new();
    let mut priority = 0;
    let mut synonyms = Synonyms::default();
    let mut language = None;
    if !rest.is_empty() {
        let found = read_analyzer_parts(|what| {
            let (part, next) = take_part(rest).ok_or_else(|| syntax(what))?;
            rest = next;
            Ok(part)
        })
        .ok()?;
        // Without a priority it ends after the analyzers, of which there are then some.
        if rest.is_empty() {
            if found.is_empty() {
                return None;
            }
        } else {
            let (given, mut next) = part_str(rest)?;
            priority = given.parse().ok()?;
            if let Some((LANGUAGE, after)) = part_str(next) {
                let (name, after) = take_part(after)?;
                language = Some(name);
                next = after;
            }
            if next.is_empty() {
                if priority == 0 && language.is_none() {
                    return None;
                }
            } else {
                let (marker, groups) = part_str(next)?;
                if marker != SYNONYMS {
                    return None;
                }
                synonyms = read_synonyms(groups, previous)?;
            }
        }
        analyzers = found;
    }
    Some(IndexDef {
        name: name.to_owned(),
        prefixes,
        analyzers,
        attributes,
        default_score,
        options,
        filter,
        priority,
        synonyms,
        language,
        features: Features::default(),
    })
}

// ------------------------------------------------------------------ parsing FT.CREATE

fn not_supported(what: &str) -> Error {
    Error::Unsupported(what.to_owned())
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}

fn syntax(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

fn arity(name: &str) -> Error {
    invalid(format!("wrong number of arguments for '{name}' command"))
}

// ------------------------------------------------------------------ the analyzers in words

/// The words of the analyzer clause for `analyzers`, after the clause's own word: the count,
/// then for each analyzer its name, tokenizer (`standard`, `keyword`, `ngram min max`,
/// `edge_ngram min max`, `regex_split pattern`, `regex_capture pattern group`, or the name of a
/// [`Dictionary`]), the number of
/// filters and the filters (`lowercase`, `fold_accents`, `english_stopwords`, `english_stem`, and the two of each
/// other [`Language`]). The words are private to the pods: [`parse_create`] reads them and
/// [`encode`] keeps them.
pub(crate) fn analyzer_words(analyzers: &[(String, AnalyzerDef)]) -> Vec<String> {
    let mut out = vec![analyzers.len().to_string()];
    for (name, definition) in analyzers {
        out.push(name.clone());
        match &definition.tokenizer {
            Tokenizer::Standard => out.push("standard".to_owned()),
            Tokenizer::Keyword => out.push("keyword".to_owned()),
            Tokenizer::Dictionary(dictionary) => out.push(dictionary.name().to_owned()),
            Tokenizer::Ngram { min, max } => {
                out.extend(["ngram".to_owned(), min.to_string(), max.to_string()]);
            }
            Tokenizer::EdgeNgram { min, max } => {
                out.extend(["edge_ngram".to_owned(), min.to_string(), max.to_string()]);
            }
            Tokenizer::RegexSplit { pattern } => {
                out.extend(["regex_split".to_owned(), pattern.clone()]);
            }
            Tokenizer::RegexCapture { pattern, group } => {
                out.extend([
                    "regex_capture".to_owned(),
                    pattern.clone(),
                    group.to_string(),
                ]);
            }
        }
        out.push(definition.filters.len().to_string());
        out.extend(definition.filters.iter().map(|f| match f {
            Filter::Lowercase => "lowercase".to_owned(),
            Filter::FoldAccents => "fold_accents".to_owned(),
            Filter::Stopwords(language) => format!("{}_stopwords", language.name()),
            Filter::Stem(language) => format!("{}_stem", language.name()),
        }));
    }
    out
}

/// One analyzer as bytes, to keep in the schema of a collection: its words, each after its
/// length. [`decode_analyzer`] reads it back.
pub(crate) fn encode_analyzer(definition: &AnalyzerDef) -> Vec<u8> {
    let mut out = Vec::new();
    for word in analyzer_words(&[(String::new(), definition.clone())]) {
        put_part(&mut out, &word);
    }
    out
}

/// The analyzer [`encode_analyzer`] wrote, not validated, or `None` for damaged bytes.
pub(crate) fn decode_analyzer(bytes: &[u8]) -> Option<AnalyzerDef> {
    let mut parts = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let (part, next) = take_part(rest)?;
        parts.push(part.into_bytes());
        rest = next;
    }
    let (mut found, used) = read_analyzers(&parts).ok()?;
    match (found.pop(), found.is_empty() && used == parts.len()) {
        (Some((_, definition)), true) => Some(definition),
        _ => None,
    }
}

/// The filter that [`analyzer_words`] writes as `word`.
fn read_filter(word: &str) -> Option<Filter> {
    match word {
        "lowercase" => return Some(Filter::Lowercase),
        "fold_accents" => return Some(Filter::FoldAccents),
        _ => {}
    }
    let (language, filter) = word.split_once('_')?;
    let language = Language::from_name(language)?;
    match filter {
        "stopwords" => Some(Filter::Stopwords(language)),
        "stem" => Some(Filter::Stem(language)),
        _ => None,
    }
}

/// Reads what [`analyzer_words`] wrote, from the count on: the analyzers and how many words were
/// used. The definitions are not validated (see [`IndexDef::check_analyzers`]).
fn read_analyzers(args: &[Vec<u8>]) -> Result<(Vec<(String, AnalyzerDef)>, usize)> {
    let bad = |what: &str| syntax(format!("Bad arguments for ANALYZERS: {what}"));
    let mut at = 0;
    let analyzers = read_analyzer_parts(|what| {
        let word = args.get(at).ok_or_else(|| bad(what))?;
        at += 1;
        String::from_utf8(word.clone()).map_err(|_| bad(&format!("{what} must be valid UTF-8")))
    })?;
    Ok((analyzers, at))
}

fn read_analyzer_parts(
    mut next: impl FnMut(&str) -> Result<String>,
) -> Result<Vec<(String, AnalyzerDef)>> {
    let bad = |what: &str| syntax(format!("Bad arguments for ANALYZERS: {what}"));
    let number = |text: String, what: &str| -> Result<u32> {
        text.parse()
            .map_err(|_| bad(&format!("{what} is not a number")))
    };
    let count = number(next("the count")?, "the count")?;
    let mut analyzers = Vec::new();
    for _ in 0..count {
        let name = next("a name")?;
        let tokenizer = match next("a tokenizer")?.as_str() {
            "standard" => Tokenizer::Standard,
            "keyword" => Tokenizer::Keyword,
            "ngram" => Tokenizer::Ngram {
                min: number(next("min")?, "min")?,
                max: number(next("max")?, "max")?,
            },
            "edge_ngram" => Tokenizer::EdgeNgram {
                min: number(next("min")?, "min")?,
                max: number(next("max")?, "max")?,
            },
            "regex_split" => Tokenizer::RegexSplit {
                pattern: next("a pattern")?,
            },
            "regex_capture" => Tokenizer::RegexCapture {
                pattern: next("a pattern")?,
                group: {
                    let group = next("a group")?;
                    number(group, "the group")?
                },
            },
            other => Tokenizer::Dictionary(Dictionary::from_name(other).ok_or_else(|| {
                bad(&format!(
                    "unknown tokenizer {other:?}; the tokenizers are standard, keyword, ngram, edge_ngram, regex_split, regex_capture"
                ))
            })?),
        };
        let mut filters = Vec::new();
        for _ in 0..number(next("the filter count")?, "the filter count")? {
            let word = next("a filter")?;
            filters.push(read_filter(&word).ok_or_else(|| {
                let of = |l: &Language| format!(", {0}_stopwords, {0}_stem", l.name());
                let languages: String = Language::ALL.iter().map(of).collect();
                bad(&format!(
                    "unknown filter {word:?}; the filters are lowercase, fold_accents{languages}"
                ))
            })?);
        }
        analyzers.push((name, AnalyzerDef { tokenizer, filters }));
    }
    Ok(analyzers)
}

/// The storage options of an index definition (T158), in the order `index_info` lists them: the bit
/// each sets in [`IndexDef::options`].
pub const OPTIONS: [(&str, u8); 5] = [
    ("MAXTEXTFIELDS", 1),
    ("NOOFFSETS", 2),
    ("NOHL", 4),
    ("NOFIELDS", 8),
    ("NOFREQS", 16),
];

/// Redis's options of an index definition that Rations does not support.
const UNSUPPORTED_OPTIONS: &[&str] = &[
    "LANGUAGE_FIELD",
    "SCORE_FIELD",
    "PAYLOAD_FIELD",
    "TEMPORARY",
    "STOPWORDS",
    "SKIPINITIALSCAN",
    "INDEXALL",
];

/// Parses the words of an index definition (`args` is the whole message of the wire).
pub(crate) fn parse_create(args: &[Vec<u8>]) -> Result<IndexDef> {
    let text = |arg: &Vec<u8>| String::from_utf8_lossy(arg).into_owned();
    let name = args.get(1).ok_or_else(|| arity("FT.CREATE"))?;
    let name = std::str::from_utf8(name)
        .map_err(|_| invalid("index names must be valid UTF-8"))?
        .to_owned();
    let mut prefixes: Option<Vec<String>> = None;
    let mut default_score = 1.0;
    let mut options = 0u8;
    let mut priority = 0;
    let mut language = None;
    let mut filters = Vec::new();
    let mut analyzers: Option<Vec<(String, AnalyzerDef)>> = None;
    let mut i = 2;
    while i < args.len() {
        let token = text(&args[i]).to_ascii_uppercase();
        match token.as_str() {
            "ON" => {
                let kind = args.get(i + 1).map(text).unwrap_or_default();
                match kind.to_ascii_uppercase().as_str() {
                    "HASH" => {}
                    "JSON" => return Err(not_supported("ON JSON")),
                    _ => return Err(syntax("Unknown argument `".to_owned() + &kind + "`")),
                }
                i += 2;
            }
            "PREFIX" => {
                let bad = || {
                    syntax("Bad arguments for PREFIX: Could not convert argument to expected type")
                };
                let count: usize = args
                    .get(i + 1)
                    .and_then(|n| std::str::from_utf8(n).ok()?.parse().ok())
                    .ok_or_else(bad)?;
                let end = (i + 2).checked_add(count).ok_or_else(bad)?;
                let list = args.get(i + 2..end).ok_or_else(bad)?;
                if prefixes.is_some() {
                    return Err(not_supported("more than one PREFIX"));
                }
                let mut found = Vec::new();
                for prefix in list {
                    found.push(
                        std::str::from_utf8(prefix)
                            .map_err(|_| invalid("prefixes must be valid UTF-8"))?
                            .to_owned(),
                    );
                }
                prefixes = Some(found);
                i += 2 + count;
            }
            "ANALYZERS" => {
                // The custom analyzers, once, before SCHEMA.
                if analyzers.is_some() {
                    return Err(not_supported("more than one ANALYZERS"));
                }
                let (found, used) = read_analyzers(&args[i + 1..])?;
                analyzers = Some(found);
                i += 1 + used;
            }
            "SCORE" => {
                // T151: a number from 0 to 1, the last one given wins.
                default_score = args
                    .get(i + 1)
                    .and_then(|n| std::str::from_utf8(n).ok()?.parse::<f64>().ok())
                    .filter(|n| (0.0..=1.0).contains(n))
                    .map(|n| n + 0.0)
                    .ok_or_else(|| syntax("default_score must be a number from 0 to 1"))?;
                i += 2;
            }
            "PRIORITY" => {
                priority = args
                    .get(i + 1)
                    .and_then(|n| std::str::from_utf8(n).ok()?.parse::<i32>().ok())
                    .ok_or_else(|| syntax("priority must be a whole number of 32 bits"))?;
                i += 2;
            }
            "FILTER" => {
                // T170: one expression, the last one given wins. It is parsed with the fields.
                let source = args
                    .get(i + 1)
                    .ok_or_else(|| syntax("FILTER requires an expression"))?;
                let source = std::str::from_utf8(source)
                    .map_err(|_| invalid("a FILTER expression must be valid UTF-8"))?;
                filters.push(source);
                i += 2;
            }
            other if OPTIONS.iter().any(|(name, _)| *name == other) => {
                // No argument; given twice it is the same option.
                options |= OPTIONS
                    .iter()
                    .find(|(name, _)| *name == other)
                    .map_or(0, |o| o.1);
                i += 1;
            }
            "SCHEMA" => {
                let attributes = parse_schema(&args[i + 1..])?;
                let mut filter = None;
                for source in filters {
                    filter = Some(HashFilter::of_index(source, &attributes)?);
                }
                let mut prefixes = prefixes.unwrap_or_default();
                if prefixes.is_empty() {
                    prefixes.push(String::new());
                }
                let mut def = IndexDef {
                    name,
                    prefixes,
                    attributes,
                    default_score,
                    options,
                    filter,
                    analyzers: analyzers.unwrap_or_default(),
                    priority,
                    synonyms: Synonyms::default(),
                    language,
                    features: Features::default(),
                };
                def.attributes = def.in_its_language(&def.attributes);
                def.check_analyzers()?;
                return Ok(def);
            }
            // The analyzer of the text fields that name none; the last one given wins.
            LANGUAGE => {
                let value = args.get(i + 1).map(text).unwrap_or_default();
                let name = value.to_ascii_lowercase();
                if !is_index_language(&name) {
                    return Err(no_index_language(&value));
                }
                language = (name != ENGLISH).then_some(name);
                i += 2;
            }
            other if UNSUPPORTED_OPTIONS.contains(&other) => {
                return Err(not_supported(&format!("the FT.CREATE option {other}")));
            }
            _ => return Err(syntax(format!("Unknown argument `{}`", text(&args[i])))),
        }
    }
    Err(syntax("Fields arguments are missing"))
}

/// Refuses an option that a field of type `kind` does not have. `option` is a typed name
/// (`separator`, `weight`, …). The parser would read the option's word as the name of the
/// next field, so whoever writes the words of a typed definition asks this first.
#[doc(hidden)]
pub fn check_field_option(field: &str, kind: Kind, option: &str) -> Result<()> {
    let (needs, has) = match option {
        "separator" | "case_sensitive" => ("a tag field", kind == Kind::Tag),
        "languages" => ("a text field", kind == Kind::Text),
        // On a tag field the parser refuses these itself.
        "weight" | "no_stem" | "analyzer" => ("a text field", kind != Kind::Numeric),
        "with_suffix_trie" | "index_empty" => ("a text or tag field", kind != Kind::Numeric),
        _ => return Ok(()),
    };
    if has {
        return Ok(());
    }
    let kind = kind.name().to_ascii_lowercase();
    Err(syntax(format!(
        "the option `{option}` needs {needs}, and field `{field}` is {kind}"
    )))
}

/// The word before the languages of a text field: their count, then a code and an analyzer each.
/// Only with the count is it this word: a field may have it as its name, and the name of a field is
/// followed by its type or its alias, not by a number.
pub(crate) const LANGUAGES_WORD: &str = "LANGUAGEVERSIONS";

/// The words that are read as options after the type of a field. No other word is an option: it
/// starts the next field.
const FIELD_OPTIONS: [&str; 13] = [
    "SORTABLE",
    "UNF",
    "NOINDEX",
    "INDEXMISSING",
    "INDEXEMPTY",
    "CASESENSITIVE",
    "SEPARATOR",
    "NOSTEM",
    "WITHSUFFIXTRIE",
    "WEIGHT",
    "ANALYZER",
    LANGUAGES_WORD,
    "PHONETIC",
];

/// The byte before a field name that would be read as an option of the field before it. It is never
/// part of a name, as no UTF-8 text has it. A pod that does not know the mark refuses the
/// definition ("field names must be valid UTF-8") and so never keeps a wrong name.
const NAME_MARK: u8 = 0xFF;

/// Whether `word` is one of the [`FIELD_OPTIONS`], in any case.
fn is_field_option(word: &[u8]) -> bool {
    FIELD_OPTIONS
        .iter()
        .any(|option| word.eq_ignore_ascii_case(option.as_bytes()))
}

/// The name of a field as a definition between pods has it. A name that is also an option word gets
/// a mark, unless the field is the `first` of its list, where no option can stand. Any other name
/// is written as it is. Whoever writes a typed definition uses this for every field.
#[doc(hidden)]
pub fn field_name_word(name: &str, first: bool) -> Vec<u8> {
    let mut word = Vec::with_capacity(name.len() + 1);
    if !first && is_field_option(name.as_bytes()) {
        word.push(NAME_MARK);
    }
    word.extend_from_slice(name.as_bytes());
    word
}

/// The field name in a word that [`field_name_word`] wrote.
fn read_field_name(word: &[u8]) -> Result<&str> {
    let name = match word {
        [NAME_MARK, name @ ..] if is_field_option(name) => name,
        _ => word,
    };
    std::str::from_utf8(name).map_err(|_| invalid("field names must be valid UTF-8"))
}

/// Whether `word` is a number written in digits.
fn is_count(word: Option<&Vec<u8>>) -> bool {
    word.is_some_and(|word| !word.is_empty() && word.iter().all(u8::is_ascii_digit))
}

/// Reads what follows [`LANGUAGES_WORD`] on the field `field`: the languages, each a code and the
/// name of its analyzer, and how many words were used.
fn read_languages(field: &str, args: &[Vec<u8>]) -> Result<(Vec<(String, String)>, usize)> {
    let bad = || syntax(format!("Bad languages for field `{field}`"));
    let word = |arg: &Vec<u8>| String::from_utf8(arg.clone()).map_err(|_| bad());
    let count: usize = args
        .first()
        .and_then(|n| std::str::from_utf8(n).ok()?.parse().ok())
        .ok_or_else(bad)?;
    if count > MAX_LANGUAGES {
        return Err(invalid(over_the_limit(field, count)));
    }
    let used = count
        .checked_mul(2)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(bad)?;
    let mut languages: Vec<(String, String)> = Vec::new();
    for pair in args.get(1..used).ok_or_else(bad)?.chunks(2) {
        let [code, analyzer] = pair else {
            return Err(bad());
        };
        let code = word(code)?;
        if !is_language_code(&code) {
            return Err(invalid(format!(
                "field `{field}` has the language {code:?}: a language code is two or three lower-case letters, then parts of letters and digits after a `-`, at most {MAX_LANGUAGE_LEN} characters, such as `en` or `pt-br`"
            )));
        }
        if languages.iter().any(|(known, _)| *known == code) {
            return Err(syntax(format!(
                "Field `{field}` has the language `{code}` twice"
            )));
        }
        languages.push((code, word(analyzer)?));
    }
    Ok((languages, used))
}

fn parse_schema(args: &[Vec<u8>]) -> Result<Vec<Attribute>> {
    if args.is_empty() {
        return Err(syntax("Fields arguments are missing"));
    }
    let text = |arg: &Vec<u8>| String::from_utf8_lossy(arg).into_owned();
    let mut attributes: Vec<Attribute> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let identifier = read_field_name(&args[i])?.to_owned();
        i += 1;
        let mut alias = identifier.clone();
        if args.get(i).is_some_and(|a| a.eq_ignore_ascii_case(b"AS")) {
            let given = args
                .get(i + 1)
                .ok_or_else(|| syntax("AS requires an argument"))?;
            alias = std::str::from_utf8(given)
                .map_err(|_| invalid("field aliases must be valid UTF-8"))?
                .to_owned();
            i += 2;
        }
        let Some(type_token) = args.get(i) else {
            return Err(syntax(format!("Field `{identifier}` does not have a type")));
        };
        let kind = match text(type_token).to_ascii_uppercase().as_str() {
            "TAG" => Kind::Tag,
            "NUMERIC" => Kind::Numeric,
            "TEXT" => Kind::Text,
            "GEO" | "VECTOR" | "GEOSHAPE" => {
                return Err(not_supported(&format!(
                    "the field type {}",
                    text(type_token).to_ascii_uppercase()
                )))
            }
            _ => {
                return Err(syntax(format!(
                    "Invalid field type for field `{identifier}`"
                )))
            }
        };
        i += 1;
        let (mut sortable, mut unf, mut noindex, mut casesensitive) = (false, false, false, false);
        let mut nostem = false;
        let mut suffixtrie = false;
        let mut weight = 1.0;
        let mut analyzer = None;
        let mut languages = Vec::new();
        let (mut indexmissing, mut indexempty) = (false, false);
        let mut separator = b',';
        while let Some(option) = args.get(i).filter(|word| is_field_option(word)) {
            match text(option).to_ascii_uppercase().as_str() {
                "SORTABLE" => sortable = true,
                "UNF" => unf = true,
                "NOINDEX" => noindex = true,
                // Like Redis, before `SORTABLE`, `UNF` and `NOINDEX` only: after them it
                // starts the next field.
                "INDEXMISSING" if !(sortable || unf || noindex) => indexmissing = true,
                // The same, on a `TAG` or `TEXT` only (T113): on a `NUMERIC` it starts the
                // next field too.
                "INDEXEMPTY" if kind != Kind::Numeric && !(sortable || unf || noindex) => {
                    indexempty = true;
                }
                "CASESENSITIVE" if kind == Kind::Tag => casesensitive = true,
                "SEPARATOR" if kind == Kind::Tag => {
                    i += 1;
                    let Some(value) = args.get(i) else {
                        return Err(syntax("SEPARATOR requires an argument"));
                    };
                    separator = match value.as_slice() {
                        [byte] => *byte,
                        // Redis's own text, its unfilled `%s` included.
                        _ => {
                            return Err(syntax(format!(
                                "Tag separator must be a single character. Got `%s`{}",
                                text(value)
                            )))
                        }
                    };
                }
                // The words of a `TEXT` are not stemmed (T164).
                "NOSTEM" if kind == Kind::Text => nostem = true,
                // Stored and shown, nothing more (T166).
                "WITHSUFFIXTRIE" if matches!(kind, Kind::Text | Kind::Tag) => suffixtrie = true,
                // What an occurrence of a word of the field counts in a score (T176).
                "WEIGHT" if kind == Kind::Text => {
                    i += 1;
                    weight = args
                        .get(i)
                        .and_then(|value| std::str::from_utf8(value).ok())
                        .and_then(|value| value.parse::<f64>().ok())
                        .filter(|weight| weight.is_finite() && *weight > 0.0)
                        .ok_or_else(|| syntax("weight must be a number above 0"))?;
                }
                // The analyzer of a `TEXT`, once: a built-in or a custom one, checked with the
                // definition.
                "ANALYZER" if kind == Kind::Text => {
                    if analyzer.is_some() {
                        return Err(not_supported(&format!(
                            "more than one ANALYZER on field `{alias}`"
                        )));
                    }
                    i += 1;
                    let name = args
                        .get(i)
                        .and_then(|value| std::str::from_utf8(value).ok())
                        .ok_or_else(|| syntax("ANALYZER requires an analyzer name"))?;
                    analyzer = Some(name.to_owned());
                }
                // The languages of a `TEXT`, once, each with its analyzer.
                LANGUAGES_WORD if kind == Kind::Text && is_count(args.get(i + 1)) => {
                    if !languages.is_empty() {
                        return Err(syntax(format!("Field `{alias}` has its languages twice")));
                    }
                    let (found, used) = read_languages(&alias, &args[i + 1..])?;
                    languages = found;
                    i += used;
                }
                "WEIGHT" if kind == Kind::Tag => {
                    return Err(not_supported("the option `weight` on a tag field"))
                }
                "NOSTEM" if kind == Kind::Tag => {
                    return Err(not_supported("the option `no_stem` on a tag field"))
                }
                "ANALYZER" if kind == Kind::Tag => {
                    return Err(not_supported("the option `analyzer` on a tag field"))
                }
                "PHONETIC" if kind != Kind::Numeric => {
                    return Err(not_supported(&format!(
                        "the {} option {}",
                        kind.name(),
                        text(option).to_ascii_uppercase()
                    )))
                }
                // An option that this field does not take here starts the next field.
                _ => break,
            }
            i += 1;
        }
        if nostem && analyzer.is_some() {
            return Err(syntax(format!(
                "Field `{alias}` has `no_stem` and an analyzer: `no_stem` means the analyzer `standard`, give one of them"
            )));
        }
        if !languages.is_empty() && (nostem || analyzer.is_some()) {
            let other = if nostem { "`no_stem`" } else { "an analyzer" };
            return Err(syntax(format!(
                "Field `{alias}` has languages and {other}: each language names its own analyzer, give one of them"
            )));
        }
        if noindex && indexmissing {
            return Err(syntax(format!(
                "Field `{alias}` cannot be defined with both `no_index` and `index_missing`"
            )));
        }
        // Like Redis: sorting a number, or a case-sensitive tag, is never normalized, so
        // SORTABLE implies UNF there.
        let unf =
            unf || (sortable && (kind == Kind::Numeric || (kind == Kind::Tag && casesensitive)));
        let field = Attribute {
            identifier,
            alias,
            kind,
            sortable,
            unf,
            noindex,
            casesensitive,
            separator,
            indexmissing,
            indexempty,
            // A sortable text field Redis lower-cases becomes a whole-value tag (T107).
            tokenized: kind == Kind::Tag || (kind == Kind::Text && sortable && !unf && !noindex),
            // A new `TEXT` is matched by its words (T161).
            words: kind == Kind::Text && !noindex,
            nostem,
            stems: kind == Kind::Text && !noindex && !nostem,
            suffixtrie,
            weight,
            analyzer,
            language: None,
        };
        // Each language version is a field of its own in the place of the field.
        let fields = if languages.is_empty() {
            vec![field]
        } else {
            languages
                .into_iter()
                .map(|(code, analyzer)| Attribute {
                    identifier: format!("{}.{code}", field.identifier),
                    alias: format!("{}.{code}", field.alias),
                    analyzer: Some(analyzer),
                    language: Some(code),
                    ..field.clone()
                })
                .collect()
        };
        if let Some(name) = fields.iter().find_map(|field| clash(&attributes, field)) {
            return Err(syntax(format!("Duplicate field in schema - {name}")));
        }
        attributes.extend(fields);
    }
    Ok(attributes)
}

/// Parses the words of an `alter_index` (`args` is the whole message of the wire) into the index
/// name and the fields to add (T156). A word that asks to leave out the hashes that exist is
/// accepted and ignored: Rations always indexes them.
pub(crate) fn parse_alter(args: &[Vec<u8>]) -> Result<(String, Vec<Attribute>)> {
    let name = args.get(1).ok_or_else(|| arity("FT.ALTER"))?;
    let name = std::str::from_utf8(name)
        .map_err(|_| invalid("index names must be valid UTF-8"))?
        .to_owned();
    let mut i = 2;
    if args
        .get(i)
        .is_some_and(|a| a.eq_ignore_ascii_case(b"SKIPINITIALSCAN"))
    {
        i += 1;
    }
    for word in ["SCHEMA", "ADD"] {
        match args.get(i) {
            Some(a) if a.eq_ignore_ascii_case(word.as_bytes()) => i += 1,
            Some(a) => {
                return Err(syntax(format!(
                    "Unknown argument `{}`",
                    String::from_utf8_lossy(a)
                )))
            }
            None => return Err(syntax("Fields arguments are missing")),
        }
    }
    Ok((name, parse_schema(&args[i..])?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::TagOptions;

    fn args(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|s| s.as_bytes().to_vec()).collect()
    }

    fn def(line: &str) -> IndexDef {
        parse_create(&args(line)).unwrap_or_else(|e| panic!("{line}: {e:?}"))
    }

    /// Only another language than English is in the bytes, and nothing else is read as one.
    #[test]
    fn a_language_is_stored_when_it_is_not_english() {
        let plain = encode(&def("FT.CREATE x SCHEMA a TEXT b TAG"));
        let english = encode(&def("FT.CREATE x LANGUAGE English SCHEMA a TEXT b TAG"));
        assert_eq!(english, plain);

        let spanish = def("FT.CREATE x LANGUAGE Spanish SCHEMA b TAG");
        assert_eq!(spanish.language.as_deref(), Some("spanish"));
        let bytes = encode(&spanish);
        assert_eq!(decode("x", &bytes), Some(spanish.clone()));

        let parts = |parts: &[&str]| {
            let mut out = bytes.clone();
            parts.iter().for_each(|part| put_part(&mut out, part));
            out
        };
        for more in [&["LANGUAGE", "french"][..], &["LANGUAGE"], &["OTHER"]] {
            assert_eq!(decode("x", &parts(more)), None, "{more:?}");
        }
        for language in ["english", "Spanish", "standard", "klingon", ""] {
            let given = IndexDef {
                language: Some(language.to_owned()),
                ..spanish.clone()
            };
            assert!(given.check_analyzers().is_err(), "{language}");
            assert_eq!(decode("x", &encode(&given)), None, "{language}");
        }
    }

    #[test]
    fn synonym_groups_round_trip_and_damage_is_seen() {
        let plain = def("FT.CREATE x SCHEMA a TEXT");
        for priority in [0, 7] {
            let mut given = IndexDef {
                priority,
                ..plain.clone()
            };
            let words = vec!["car".to_owned(), "auto".to_owned()];
            given.synonyms.set("g", words).unwrap();
            let bytes = encode(&given);
            assert_eq!(decode("x", &bytes), Some(given));
            assert_eq!(decode("x", &bytes[..bytes.len() - 8]), None);
        }
    }

    /// The error's text as the server shows it: `ERR ` before every error but a syntax one.
    fn error(line: &str) -> String {
        match parse_create(&args(line)) {
            Err(Error::Syntax(text)) => text,
            Err(other) => format!("ERR {other}"),
            Ok(other) => panic!("{line}: expected an error, got {other:?}"),
        }
    }

    #[test]
    fn an_option_needs_a_field_of_its_type() {
        for (option, on) in [
            ("separator", &[Kind::Tag][..]),
            ("case_sensitive", &[Kind::Tag]),
            ("with_suffix_trie", &[Kind::Tag, Kind::Text]),
            ("index_empty", &[Kind::Tag, Kind::Text]),
            ("index_missing", &[Kind::Tag, Kind::Text, Kind::Numeric]),
        ] {
            for kind in [Kind::Tag, Kind::Text, Kind::Numeric] {
                assert_eq!(
                    check_field_option("f", kind, option).is_ok(),
                    on.contains(&kind),
                    "{option} on {kind:?}"
                );
            }
        }
        assert_eq!(
            check_field_option("price", Kind::Numeric, "weight")
                .unwrap_err()
                .to_string(),
            "the option `weight` needs a text field, and field `price` is numeric"
        );
    }

    #[test]
    fn text_weight_is_read_stored_and_kept_in_the_definition() {
        let d = def("FT.CREATE x SCHEMA a TEXT WEIGHT 2.5 SORTABLE b TEXT c TEXT WEIGHT 1");
        let weights: Vec<f64> = d.attributes.iter().map(|a| a.weight).collect();
        assert_eq!(weights, [2.5, 1.0, 1.0]);
        // Stored with the definition, and an older one without a weight reads as 1.
        let back = decode("x", &encode(&d)).expect("decodes");
        assert_eq!(back, d);
        let plain = def("FT.CREATE x SCHEMA a TEXT b TEXT");
        assert_eq!(decode("x", &encode(&plain)), Some(plain));
        for bad in ["0", "-1", "abc", "inf", "NaN"] {
            assert_eq!(
                error(&format!("FT.CREATE x SCHEMA a TEXT WEIGHT {bad}")),
                "weight must be a number above 0",
                "{bad}"
            );
        }
        assert_eq!(
            error("FT.CREATE x SCHEMA a TEXT WEIGHT"),
            "weight must be a number above 0"
        );
    }

    #[test]
    fn tag_separator_and_case_options_follow_the_spec() {
        let d = def("FT.CREATE x SCHEMA a TAG SEPARATOR ; CASESENSITIVE b TAG SORTABLE c TAG SORTABLE UNF d TAG");
        let tags: Vec<(u8, bool, bool)> = d
            .attributes
            .iter()
            .map(|a| (a.separator, a.casesensitive, a.tag_options().fold_sort))
            .collect();
        // Only a SORTABLE tag that is neither UNF nor CASESENSITIVE sorts by its folded value.
        assert_eq!(
            tags,
            [
                (b';', true, false),
                (b',', false, true),
                (b',', false, false),
                (b',', false, false)
            ]
        );
        assert!(d.attributes.iter().all(|a| a.tokenized));
        assert_eq!(
            error("FT.CREATE x SCHEMA f TAG SEPARATOR"),
            "SEPARATOR requires an argument"
        );
        for bad in [";;", "ab"] {
            assert_eq!(
                error(&format!("FT.CREATE x SCHEMA f TAG SEPARATOR {bad}")),
                format!("Tag separator must be a single character. Got `%s`{bad}")
            );
        }
        // On another type it is the next field's name, as in Redis.
        assert_eq!(
            error("FT.CREATE x SCHEMA f TEXT SEPARATOR ;"),
            "Invalid field type for field `SEPARATOR`"
        );
        // The definition round-trips, separator and all.
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
    }

    #[test]
    fn a_sortable_text_field_lower_cases_is_a_whole_value_tag() {
        use crate::schema::FieldType;
        let d = def(
            "FT.CREATE x SCHEMA a TEXT SORTABLE b TEXT SORTABLE UNF c TEXT d TEXT SORTABLE NOINDEX",
        );
        let tokenized: Vec<bool> = d.attributes.iter().map(|a| a.tokenized).collect();
        assert_eq!(tokenized, [true, false, false, false]);
        // Since T161 a new `TEXT` is matched by its words (a `NOINDEX` one is not indexed);
        // a sortable one still sorts and groups by its lower-cased whole value.
        let words = |i: usize| d.attributes[i].library_tag();
        let by_words = TagOptions {
            fold_sort: true,
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        assert_eq!(words(0), Some(by_words.clone()));
        assert_eq!(
            words(1),
            Some(TagOptions {
                fold_sort: false,
                ..by_words.clone()
            })
        );
        assert_eq!(
            words(2),
            Some(TagOptions {
                fold_sort: false,
                ..by_words.clone()
            })
        );
        assert!(!d.attributes[3].words);
        // An index created before T161 reads as whole-value (bit 7 of its flags is clear).
        let mut d = d;
        d.attributes.iter_mut().for_each(|a| a.words = false);
        let whole = TagOptions {
            case_sensitive: true,
            fold_sort: true,
            whole: true,
            ..TagOptions::default()
        };
        assert_eq!(d.attributes[0].library_tag(), Some(whole.clone()));
        assert_eq!(d.attributes[1].library_tag(), None);
        // A NOINDEX field is not in the collection's schema.
        let types: Vec<FieldType> = d.schema().fields().map(|(_, t)| t).collect();
        assert_eq!(
            types,
            [FieldType::Tag(whole), FieldType::Text, FieldType::Text]
        );
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        // One of an index created before T107 (bit 4 clear) stays plain text.
        let mut legacy = d.clone();
        legacy.attributes[0].tokenized = false;
        let decoded = decode("x", &encode(&legacy)).expect("decodes");
        assert_eq!(decoded.attributes[0].library_tag(), None);
        assert_eq!(
            decoded.schema().fields().next().map(|(_, t)| t),
            Some(FieldType::Text)
        );
    }

    #[test]
    fn a_definition_from_before_words_keeps_whole_value_matching() {
        use crate::schema::FieldType;
        let d = def("FT.CREATE x SCHEMA a TEXT SORTABLE b TEXT INDEXEMPTY c TEXT NOINDEX n TAG");
        let words: Vec<bool> = d.attributes.iter().map(|a| a.words).collect();
        assert_eq!(words, [true, true, false, false]);
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        let kinds: Vec<FieldType> = d.schema().fields().map(|(_, t)| t).collect();
        let by_words = TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        assert_eq!(
            kinds[..3],
            [
                FieldType::Tag(TagOptions {
                    fold_sort: true,
                    ..by_words.clone()
                }),
                FieldType::Tag(TagOptions {
                    keep_empty: true,
                    ..by_words.clone()
                }),
                FieldType::Tag(TagOptions::default()),
            ]
        );
        // The blob of T107-T160: flags without bit 7. Its `TEXT` fields keep the whole value.
        let mut old = d.clone();
        old.attributes.iter_mut().for_each(|a| a.words = false);
        let blob = encode(&old);
        let decoded = decode("x", &blob).expect("decodes");
        assert!(decoded.attributes.iter().all(|a| !a.words));
        assert_eq!(decoded, old);
        assert_eq!(decoded.attributes[1].library_tag(), None);
    }

    #[test]
    fn create_commands_parse_as_specified() {
        let d = def("FT.CREATE idx ON HASH PREFIX 2 p: q: SCHEMA category TAG price NUMERIC SORTABLE rank AS r NUMERIC title TEXT NOINDEX");
        assert_eq!(d.name, "idx");
        assert_eq!(d.prefixes, ["p:", "q:"]);
        let a = &d.attributes;
        assert_eq!(a.len(), 4);
        assert_eq!(
            (a[0].identifier.as_str(), a[0].alias.as_str(), a[0].kind),
            ("category", "category", Kind::Tag)
        );
        assert!(
            a[1].sortable && a[1].unf,
            "SORTABLE on a number implies UNF"
        );
        assert_eq!(
            (a[2].identifier.as_str(), a[2].alias.as_str()),
            ("rank", "r")
        );
        assert!(a[3].noindex && a[3].kind == Kind::Text);
        // Case does not matter for keywords; the default is every key.
        let d = def("ft.create idx on hash schema f tag casesensitive");
        assert_eq!(d.prefixes, [""]);
        assert!(d.attributes[0].casesensitive);
        assert_eq!(def("FT.CREATE idx PREFIX 0 SCHEMA f TAG").prefixes, [""]);
    }

    #[test]
    fn create_errors_use_spec_texts_or_say_what_rations_lacks() {
        assert_eq!(
            error("FT.CREATE x SCHEMA f TAG f TAG"),
            "Duplicate field in schema - f"
        );
        assert_eq!(
            error("FT.CREATE x ON HASH SCHEMA"),
            "Fields arguments are missing"
        );
        assert_eq!(
            error("FT.CREATE x ON HASH PREFIX 1 c:"),
            "Fields arguments are missing"
        );
        assert_eq!(
            error("FT.CREATE x SCHEMA f"),
            "Field `f` does not have a type"
        );
        assert_eq!(
            error("FT.CREATE x SCHEMA f TAG BOGUS"),
            "Field `BOGUS` does not have a type"
        );
        assert_eq!(
            error("FT.CREATE x SCHEMA f BOGUS"),
            "Invalid field type for field `f`"
        );
        assert_eq!(error("FT.CREATE x SCHEMA f AS"), "AS requires an argument");
        assert_eq!(
            error("FT.CREATE x SCHEMA f AS g TAG h AS g TAG"),
            "Duplicate field in schema - g"
        );
        assert_eq!(
            error("FT.CREATE x PREFIX x a SCHEMA f TAG"),
            "Bad arguments for PREFIX: Could not convert argument to expected type"
        );
        assert_eq!(
            error("FT.CREATE x PREFIX 2 a SCHEMA f TAG"),
            "Unknown argument `f`"
        );
        assert_eq!(
            error("FT.CREATE x FOO 1 SCHEMA f TAG"),
            "Unknown argument `FOO`"
        );
        for unsupported in [
            "FT.CREATE x ON JSON SCHEMA f TAG",
            "FT.CREATE x LANGUAGE klingon SCHEMA f TAG",
            "FT.CREATE x LANGUAGE_FIELD l SCHEMA f TAG",
            "FT.CREATE x STOPWORDS 0 SCHEMA f TAG",
            "FT.CREATE x SCHEMA f GEO",
            "FT.CREATE x SCHEMA f VECTOR",
            "FT.CREATE x SCHEMA f TAG WEIGHT 2",
            "FT.CREATE x SCHEMA f TAG NOSTEM",
            "FT.CREATE x PREFIX 1 a: PREFIX 1 b: SCHEMA f TAG",
        ] {
            assert!(
                error(unsupported).contains("not supported by Rations"),
                "{unsupported}"
            );
        }
    }

    #[test]
    fn a_field_name_is_marked_only_where_an_option_could_stand() {
        for option in FIELD_OPTIONS {
            for name in [option.to_owned(), option.to_ascii_lowercase()] {
                let marked = [&[NAME_MARK], name.as_bytes()].concat();
                assert_eq!(field_name_word(&name, true), name.as_bytes());
                assert_eq!(field_name_word(&name, false), marked);
                assert_eq!(read_field_name(&marked).unwrap(), name);
                assert_eq!(read_field_name(name.as_bytes()).unwrap(), name);
            }
        }
        // Every other name is written as it always was.
        for name in [
            "", "title", "as", "TAG", "schema", "\0weight", "weights", "ÿweight",
        ] {
            assert_eq!(field_name_word(name, false), name.as_bytes(), "{name}");
        }
        // The mark counts only before an option word.
        for word in [&b"\xFF"[..], b"\xFFtitle", b"\xFF\xFFweight", b"weight\xFF"] {
            let error = read_field_name(word).unwrap_err().to_string();
            assert!(error.contains("field names must be valid UTF-8"), "{error}");
        }
    }

    #[test]
    fn a_definition_is_kept_without_the_mark() {
        let mut schema = args("FT.CREATE i SCHEMA a TAG");
        schema.push(field_name_word("weight", false));
        schema.push(b"TAG".to_vec());
        let blob = encode(&parse_create(&schema).unwrap());
        assert!(!blob.contains(&NAME_MARK));
        let kept = decode("i", &blob).unwrap();
        assert_eq!(kept.attributes[1].identifier, "weight");
        assert_eq!(kept.attributes[1].alias, "weight");
    }

    #[test]
    fn a_refused_field_named_like_an_option_is_shown_without_the_mark() {
        let refused = |rest: &[&str]| {
            let mut args = args("FT.CREATE i SCHEMA a TAG");
            args.push(field_name_word("weight", false));
            args.extend(rest.iter().map(|word| word.as_bytes().to_vec()));
            parse_create(&args).unwrap_err().to_string()
        };
        for (rest, wanted) in [
            (&[][..], "Field `weight` does not have a type"),
            (&["nothing"], "Invalid field type for field `weight`"),
            (&["TAG", "a", "TAG"], "Duplicate field in schema - a"),
            (
                &["TAG", "NOINDEX", "weight", "TAG"],
                "the option `weight` on a tag field",
            ),
            (
                &["TEXT", "NOSTEM", "ANALYZER", "english"],
                "Field `weight` has `no_stem` and an analyzer",
            ),
        ] {
            let error = refused(rest);
            assert!(error.contains(wanted), "{error}");
        }
    }

    #[test]
    fn a_huge_prefix_count_is_an_error_not_an_overflow() {
        for count in ["18446744073709551615", "9223372036854775807", "99"] {
            assert_eq!(
                error(&format!(
                    "FT.CREATE x ON HASH PREFIX {count} a SCHEMA f TAG"
                )),
                "Bad arguments for PREFIX: Could not convert argument to expected type"
            );
        }
    }

    #[test]
    fn a_damaged_definition_is_refused() {
        let d = def("FT.CREATE idx PREFIX 1 p: SCHEMA a TAG");
        let mut blob = encode(&d);
        let tag = blob.windows(3).position(|w| w == b"TAG").unwrap();
        blob[tag..tag + 3].copy_from_slice(b"BAD");
        assert_eq!(decode("idx", &blob), None);
    }

    #[test]
    fn definitions_round_trip_through_their_encoding() {
        let d = def("FT.CREATE idx PREFIX 2 p: q: SCHEMA a AS b TAG SORTABLE UNF CASESENSITIVE n NUMERIC NOINDEX t TEXT");
        assert_eq!(decode("idx", &encode(&d)), Some(d.clone()));
        let blob = encode(&d);
        for cut in 0..blob.len() {
            assert_eq!(decode("idx", &blob[..cut]), None, "cut {cut}");
        }
        let mut longer = blob;
        longer.push(0);
        assert_eq!(decode("idx", &longer), None);
    }

    #[test]
    fn a_filter_decides_which_hashes_an_index_holds() {
        let d = def("FT.CREATE idx PREFIX 1 u: FILTER @type=='doc'&&@n>1 SCHEMA n NUMERIC");
        let hash = |pairs: &[(&str, &str)]| -> Vec<(Vec<u8>, Vec<u8>)> {
            pairs
                .iter()
                .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
                .collect()
        };
        assert!(d.admits("u:1", &hash(&[("type", "doc"), ("n", "5")])));
        // A value that fails, a field that is missing, a number that is not one, or a key
        // outside the prefixes: not indexed.
        assert!(!d.admits("u:1", &hash(&[("type", "draft"), ("n", "5")])));
        assert!(!d.admits("u:1", &hash(&[("type", "doc"), ("n", "1")])));
        assert!(!d.admits("u:1", &hash(&[("type", "doc")])));
        assert!(!d.admits("u:1", &hash(&[("type", "doc"), ("n", "x")])));
        assert!(!d.admits("v:1", &hash(&[("type", "doc"), ("n", "5")])));
        // The last of a repeated field counts; `@__key` is the key.
        assert!(d.admits("u:1", &hash(&[("type", "x"), ("type", "doc"), ("n", "2")])));
        let by_key = def("FT.CREATE idx FILTER @__key=='k1' SCHEMA n NUMERIC");
        assert!(by_key.admits("k1", &[]));
        assert!(!by_key.admits("k2", &[]));
        // Without a filter every hash under the prefixes is indexed.
        assert!(def("FT.CREATE idx PREFIX 1 u: SCHEMA n NUMERIC").admits("u:1", &[]));
    }

    #[test]
    fn a_filter_is_checked_when_the_index_is_created_and_kept_with_it() {
        for (line, why) in [
            ("FT.CREATE idx FILTER @a== SCHEMA a TAG", "Syntax error"),
            (
                "FT.CREATE idx FILTER nofn(@a) SCHEMA a TAG",
                "Unknown function name",
            ),
            ("FT.CREATE idx FILTER", "FILTER requires an expression"),
        ] {
            let text = error(line);
            assert!(
                text.contains(why) || text.contains("Failed to parse the index filter"),
                "{line}: {text}"
            );
        }
        // The last one given wins, and the definition decodes as written, with and without
        // options and a score; one without a filter keeps its older bytes.
        let d = def("FT.CREATE idx FILTER @a==1 FILTER @b==2 SCHEMA a TAG");
        assert_eq!(d.filter.as_ref().map(HashFilter::source), Some("@b==2"));
        for line in [
            "FT.CREATE idx FILTER @a==1 SCHEMA a TAG",
            "FT.CREATE idx SCORE 0.5 NOHL FILTER @a==1 SCHEMA a TAG",
        ] {
            let d = def(line);
            assert_eq!(decode("idx", &encode(&d)), Some(d), "{line}");
        }
        let plain = def("FT.CREATE idx SCHEMA a TAG");
        assert!(plain.filter.is_none());
        assert_eq!(decode("idx", &encode(&plain)), Some(plain));
    }

    #[test]
    fn numeric_fields_must_hold_numbers_and_names_must_be_text() {
        let d = def("FT.CREATE idx SCHEMA price NUMERIC note TAG skip NUMERIC NOINDEX");
        let ok = |fields: &[(&str, &str)]| {
            let fields: Vec<_> = fields
                .iter()
                .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
                .collect();
            d.check_fields("k", &fields)
        };
        assert!(ok(&[
            ("price", "10.5"),
            ("note", "x"),
            ("other", "y"),
            ("skip", "not a number")
        ])
        .is_ok());
        assert!(ok(&[("price", "cheap")]).is_err());
        assert!(d.check_fields("k", &[(vec![0xff], b"v".to_vec())]).is_err());
    }

    #[test]
    fn score_is_a_number_from_0_to_1_and_the_last_one_wins() {
        assert_eq!(def("FT.CREATE x SCHEMA a TAG").default_score, 1.0);
        for (given, want) in [
            ("1", 1.0),
            ("1.0", 1.0),
            ("0", 0.0),
            ("0.5", 0.5),
            ("1e-1", 0.1),
        ] {
            let d = def(&format!("FT.CREATE x ON HASH SCORE {given} SCHEMA a TAG"));
            assert_eq!(d.default_score, want, "SCORE {given}");
        }
        assert_eq!(
            def("FT.CREATE x PREFIX 1 p: SCORE 0.2 SCORE 0.7 SCHEMA a TAG").default_score,
            0.7
        );
        // `-0` is 0, not a negative zero that would print as `-0`.
        assert!(def("FT.CREATE x SCORE -0 SCHEMA a TAG")
            .default_score
            .is_sign_positive());
        for bad in ["1.5", "-0.1", "2", "abc", "nan", "inf", ""] {
            assert_eq!(
                error(&format!("FT.CREATE x SCORE {bad} SCHEMA a TAG").replace("  ", " ")),
                "default_score must be a number from 0 to 1",
                "SCORE {bad}"
            );
        }
        assert_eq!(
            error("FT.CREATE x SCORE"),
            "default_score must be a number from 0 to 1"
        );
    }

    #[test]
    fn score_is_stored_with_the_definition_and_a_missing_one_is_1() {
        let d = def("FT.CREATE x SCORE 0.25 SCHEMA a TAG");
        assert_eq!(decode("x", &encode(&d)).as_ref(), Some(&d));
        // Without the option the bytes are the ones from before T151, which decode as score 1.
        let plain = def("FT.CREATE x SCHEMA a TAG");
        let mut longer = encode(&plain);
        assert_eq!(decode("x", &longer).map(|d| d.default_score), Some(1.0));
        assert!(encode(&d).len() > longer.len());
        longer.extend_from_slice(&[0, 1]);
        assert_eq!(decode("x", &longer), None);
    }

    #[test]
    fn analyzers_are_read_checked_and_kept_in_the_definition() {
        let d = def(
            "FT.CREATE x ANALYZERS 2 grams ngram 2 3 1 lowercase caps regex_capture (a)(b) 2 0 \
             SCHEMA a TEXT ANALYZER caps b TEXT ANALYZER english c TEXT NOSTEM",
        );
        assert_eq!(
            d.analyzers,
            [
                (
                    "grams".to_owned(),
                    AnalyzerDef {
                        tokenizer: Tokenizer::Ngram { min: 2, max: 3 },
                        filters: vec![Filter::Lowercase]
                    }
                ),
                (
                    "caps".to_owned(),
                    AnalyzerDef {
                        tokenizer: Tokenizer::RegexCapture {
                            pattern: "(a)(b)".to_owned(),
                            group: 2
                        },
                        filters: vec![]
                    }
                ),
            ]
        );
        let names: Vec<_> = d.attributes.iter().map(Attribute::analyzer_name).collect();
        assert_eq!(names, [Some("caps"), Some("english"), Some("standard")]);
        assert_eq!(decode("x", &encode(&d)), Some(d));

        // What is refused, and what the error says.
        let refused = |line: &str| match parse_create(&args(line)) {
            Err(e) => e.to_string(),
            Ok(other) => panic!("{line}: expected an error, got {other:?}"),
        };
        assert!(refused("FT.CREATE x SCHEMA a TEXT ANALYZER nope")
            .contains("english, standard, keyword"));
        assert!(
            refused("FT.CREATE x ANALYZERS 1 k standard 0 SCHEMA a TEXT ANALYZER nope")
                .contains("custom analyzers are k")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 1 english standard 0 SCHEMA a TEXT")
                .contains("built-in")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 2 k standard 0 k keyword 0 SCHEMA a TEXT")
                .contains("twice")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 1 k ngram 0 3 0 SCHEMA a TEXT").contains("at least 1")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 1 k regex_split a* 0 SCHEMA a TEXT")
                .contains("empty string")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 1 k whitespace 0 SCHEMA a TEXT")
                .contains("unknown tokenizer")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 1 k standard 1 shingles SCHEMA a TEXT")
                .contains("unknown filter")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 2 k standard 0 SCHEMA a TEXT").contains("ANALYZERS")
        );
        assert!(
            refused("FT.CREATE x ANALYZERS 0 ANALYZERS 0 SCHEMA a TEXT").contains("more than one")
        );
        assert!(refused("FT.CREATE x SCHEMA a TEXT NOSTEM ANALYZER keyword").contains("no_stem"));
        assert!(refused("FT.CREATE x SCHEMA a TAG ANALYZER keyword").contains("`analyzer`"));
    }

    #[test]
    fn decoding_compiles_no_pattern() {
        use crate::analyzer::COMPILED;

        // More distinct patterns than the cache of compiled ones holds (256).
        const PATTERNS: usize = 300;
        let mut line = format!("FT.CREATE x ANALYZERS {PATTERNS}");
        for n in 0..PATTERNS {
            line += &format!(" k{n} regex_split decoding{n}+ 0");
        }
        line += " SCHEMA a TEXT ANALYZER k7";
        let before = COMPILED.get();
        let d = def(&line);
        assert_eq!(
            COMPILED.get() - before,
            PATTERNS,
            "creating checks each pattern"
        );
        let bytes = encode(&d);
        let before = COMPILED.get();
        for _ in 0..3 {
            assert_eq!(decode("x", &bytes).as_ref(), Some(&d));
        }
        assert_eq!(COMPILED.get(), before, "decoding compiled a pattern");
    }

    #[test]
    fn decoding_still_refuses_what_needs_no_compiling() {
        let good = def("FT.CREATE x ANALYZERS 2 k ngram 2 3 0 r regex_split -+ 0 \
             SCHEMA a TEXT ANALYZER k");
        assert_eq!(decode("x", &encode(&good)).as_ref(), Some(&good));
        let refused = |what: &str, change: &dyn Fn(&mut IndexDef)| {
            let mut bad = good.clone();
            change(&mut bad);
            assert_eq!(decode("x", &encode(&bad)), None, "{what}");
        };
        refused("an empty name", &|d| d.analyzers[1].0.clear());
        refused("a built-in name", &|d| {
            d.analyzers[1].0 = "keyword".to_owned();
        });
        refused("a name twice", &|d| d.analyzers[1].0 = "k".to_owned());
        refused("a gram size", &|d| {
            d.analyzers[0].1.tokenizer = Tokenizer::Ngram { min: 0, max: 3 };
        });
        refused("a long pattern", &|d| {
            d.analyzers[1].1.tokenizer = Tokenizer::RegexSplit {
                pattern: "a".repeat(crate::analyzer::MAX_PATTERN_LEN + 1),
            };
        });
        refused("an unknown analyzer", &|d| {
            d.attributes[0].analyzer = Some("nope".to_owned());
        });
    }

    #[test]
    fn an_empty_filter_part_with_nothing_after_it_is_damage() {
        let mut bytes = encode(&def("FT.CREATE x SCHEMA a TEXT"));
        put_part(&mut bytes, &1.0f64.to_bits().to_string());
        put_part(&mut bytes, "0");
        assert!(decode("x", &bytes).is_some(), "a score and options");
        put_part(&mut bytes, "");
        assert_eq!(decode("x", &bytes), None);
        // No writer makes such a part: an empty expression is refused.
        assert!(HashFilter::parse("").is_err());
    }

    #[test]
    fn an_index_without_analyzers_keeps_its_older_bytes() {
        let plain = def("FT.CREATE x SCHEMA a TEXT b TEXT NOSTEM n NUMERIC");
        assert!(plain.analyzers.is_empty());
        assert!(plain.attributes.iter().all(|a| a.analyzer.is_none()));
        // No part names an analyzer, so an older node reads the bytes as before.
        let bytes = encode(&plain);
        assert!(!bytes.windows(7).any(|w| w == b"english"));
        assert_eq!(decode("x", &bytes), Some(plain));
        // A filter and analyzers together, and analyzers alone, read back.
        for line in [
            "FT.CREATE x FILTER @a>1 ANALYZERS 1 k keyword 0 SCHEMA a TEXT ANALYZER k",
            "FT.CREATE x ANALYZERS 1 k keyword 0 SCHEMA a TEXT ANALYZER k",
        ] {
            let d = def(line);
            assert_eq!(decode("x", &encode(&d)), Some(d), "{line}");
        }
    }

    #[test]
    fn a_definition_without_a_priority_keeps_its_older_bytes() {
        // The bytes as they were written before there was a priority.
        let part = |text: &str| [&(text.len() as u32).to_le_bytes()[..], text.as_bytes()].concat();
        let older: Vec<u8> = ["1", "p:", "1", "n", "n", "NUMERIC", "11264"]
            .into_iter()
            .flat_map(part)
            .collect();
        let read = decode("x", &older).expect("the older bytes read");
        assert_eq!(read.priority, 0);
        assert_eq!(encode(&read), older);
        for line in [
            "FT.CREATE x SCHEMA a TEXT",
            "FT.CREATE x SCORE 0.5 NOHL FILTER @a>1 SCHEMA a TEXT",
            "FT.CREATE x ANALYZERS 1 k keyword 0 SCHEMA a TEXT ANALYZER k",
        ] {
            let plain = def(line);
            let bytes = encode(&plain);
            assert_eq!(
                encode(&def(&line.replace("SCHEMA", "PRIORITY 0 SCHEMA"))),
                bytes
            );
            for priority in [7, -7, i32::MIN, i32::MAX] {
                let given = IndexDef {
                    priority,
                    ..plain.clone()
                };
                assert_eq!(
                    decode("x", &encode(&given)),
                    Some(given),
                    "{line} {priority}"
                );
            }
        }
    }
}
