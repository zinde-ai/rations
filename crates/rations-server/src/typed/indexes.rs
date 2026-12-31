//! The typed index calls (T212): `CreateIndex`, `AlterIndex`, `DropIndex`, `ListIndexes`,
//! `GetIndex`, the alias calls and `TagValues`.

use std::sync::Arc;

use rations::collection::MemoryEstimate;
use rations::index::{check_field_option, field_name_word, Attribute, IndexDef, Kind, OPTIONS};
use tonic::Status;

use super::{analyzers, bytes_of, expect_ok, items, refused, run, words};
use crate::commands::index;
use crate::{pb, Node};

/// The `IndexStorageOption`s and the words they are written as, in the order `index_info` shows
/// them.
const STORAGE: [(pb::IndexStorageOption, &str); 5] = [
    (pb::IndexStorageOption::MaxTextFields, "MAXTEXTFIELDS"),
    (pb::IndexStorageOption::NoOffsets, "NOOFFSETS"),
    (pb::IndexStorageOption::NoHl, "NOHL"),
    (pb::IndexStorageOption::NoFields, "NOFIELDS"),
    (pb::IndexStorageOption::NoFreqs, "NOFREQS"),
];

/// The schema words of fields: the name, the alias, the type and the options. The options go in the
/// order the parser reads them: those before `sortable`, `unf` and `no_index` come first.
fn schema(fields: &[pb::IndexField]) -> Result<Vec<Vec<u8>>, Status> {
    let mut schema = Vec::new();
    for field in fields {
        schema.push(field_name_word(&field.name, schema.is_empty()));
        let mut out = Vec::new();
        if !field.alias.is_empty() {
            out.push("AS".to_owned());
            out.push(field.alias.clone());
        }
        let kind = match pb::IndexFieldType::try_from(field.r#type) {
            Ok(pb::IndexFieldType::Text) => Kind::Text,
            Ok(pb::IndexFieldType::Tag) => Kind::Tag,
            Ok(pb::IndexFieldType::Numeric) => Kind::Numeric,
            _ => {
                return Err(Status::invalid_argument(format!(
                    "the field '{}' needs a type",
                    field.name
                )))
            }
        };
        for (given, option) in [
            (!field.separator.is_empty(), "separator"),
            (field.weight.is_some(), "weight"),
            (field.case_sensitive, "case_sensitive"),
            (field.no_stem, "no_stem"),
            (field.with_suffix_trie, "with_suffix_trie"),
            (field.index_empty, "index_empty"),
            (field.analyzer.is_some(), "analyzer"),
            (!field.languages.is_empty(), "languages"),
        ] {
            if given {
                check_field_option(&field.name, kind, option)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
            }
        }
        if field.language.is_some() {
            return Err(Status::invalid_argument(format!(
                "the field '{}' has the option `language`, which only shows a version of an \
                 index: declare the languages of a field with `languages`",
                field.name
            )));
        }
        out.push(kind.name().to_owned());
        if !field.separator.is_empty() {
            out.push("SEPARATOR".to_owned());
            out.push(field.separator.clone());
        }
        let flags = [
            (field.case_sensitive, "CASESENSITIVE"),
            (field.no_stem, "NOSTEM"),
            (field.with_suffix_trie, "WITHSUFFIXTRIE"),
            (field.index_missing, "INDEXMISSING"),
            (field.index_empty, "INDEXEMPTY"),
        ];
        if let Some(weight) = field.weight {
            out.push("WEIGHT".to_owned());
            out.push(weight.to_string());
        }
        if let Some(analyzer) = &field.analyzer {
            out.push("ANALYZER".to_owned());
            out.push(analyzer.clone());
        }
        if !field.languages.is_empty() {
            out.push("LANGUAGEVERSIONS".to_owned());
            out.push(field.languages.len().to_string());
            for language in &field.languages {
                out.extend([language.code.clone(), language.analyzer.clone()]);
            }
        }
        for (on, word) in flags {
            if on {
                out.push(word.to_owned());
            }
        }
        for (on, word) in [
            (field.sortable, "SORTABLE"),
            (field.unf, "UNF"),
            (field.no_index, "NOINDEX"),
        ] {
            if on {
                out.push(word.to_owned());
            }
        }
        schema.extend(words(out));
    }
    Ok(schema)
}

/// The words of `create_index` for a request.
fn create_words(request: &pb::CreateIndexRequest) -> Result<Vec<Vec<u8>>, Status> {
    let mut out = vec![
        "FT.CREATE".to_owned(),
        request.name.clone(),
        "ON".to_owned(),
        "HASH".to_owned(),
    ];
    if !request.prefixes.is_empty() {
        out.push("PREFIX".to_owned());
        out.push(request.prefixes.len().to_string());
        out.extend(request.prefixes.iter().cloned());
    }
    if !request.filter.is_empty() {
        out.push("FILTER".to_owned());
        out.push(request.filter.clone());
    }
    if !request.language.is_empty() {
        out.push("LANGUAGE".to_owned());
        out.push(request.language.clone());
    }
    if let Some(score) = request.default_score {
        out.push("SCORE".to_owned());
        out.push(score.to_string());
    }
    for option in &request.storage_options {
        let word = STORAGE
            .iter()
            .find(|(o, _)| *o as i32 == *option)
            .map(|(_, word)| *word)
            .ok_or_else(|| Status::invalid_argument("an unknown storage option"))?;
        out.push(word.to_owned());
    }
    if !request.analyzers.is_empty() {
        out.push("ANALYZERS".to_owned());
        out.extend(rations::wire::analyzer_words(&analyzers::custom(
            &request.analyzers,
        )?));
    }
    // Left out when it is 0, so that a pod of a version without priorities can read the words.
    if request.priority != 0 {
        out.extend(["PRIORITY".to_owned(), request.priority.to_string()]);
    }
    out.push("SCHEMA".to_owned());
    let mut out = words(out);
    out.extend(schema(&request.fields)?);
    Ok(out)
}

pub(crate) async fn create(
    node: &Arc<Node>,
    request: pb::CreateIndexRequest,
) -> Result<pb::CreateIndexResponse, Status> {
    let definition = create_words(&request)?;
    // What is wrong with the definition is a wrong argument, whatever the names in it read like.
    // The patterns of its analyzers are compiled here, away from the threads of the calls, and
    // found in the library's cache after that.
    let definition = crate::service::blocking(move || {
        rations::wire::parse_create(&definition).map_err(refused)?;
        Ok(definition)
    })
    .await?;
    let reply = run(node, definition).await?;
    expect_ok("create_index", &reply)?;
    Ok(pb::CreateIndexResponse {})
}

pub(crate) async fn alter(
    node: &Arc<Node>,
    request: pb::AlterIndexRequest,
) -> Result<pb::AlterIndexResponse, Status> {
    let mut out = words(["FT.ALTER", &request.name, "SCHEMA", "ADD"]);
    out.extend(schema(&request.add_fields)?);
    rations::wire::parse_alter(&out).map_err(refused)?;
    let reply = run(node, out).await?;
    expect_ok("alter_index", &reply)?;
    Ok(pb::AlterIndexResponse {})
}

/// The status of a call on the index `name`, which there is not.
fn missing_index(name: &str) -> Status {
    Status::not_found(format!("{name}: no such index"))
}

/// The reply of a command on the index `name`, or the status of its error reply. The error of a
/// missing index starts with the name, which may read like the word for a kind of error: it is
/// told by its whole text.
pub(super) fn answered_on_index(
    reply: &crate::commands::reply::Reply,
    name: &str,
) -> Result<super::Reply, Status> {
    if *reply == index::no_such_index(name) {
        return Err(missing_index(name));
    }
    super::answered(reply)
}

/// Runs a command on the index `name`, as [`run`] does, and reads its reply with
/// [`answered_on_index`].
pub(super) async fn run_on_index(
    node: &Arc<Node>,
    args: Vec<Vec<u8>>,
    name: &str,
) -> Result<super::Reply, Status> {
    answered_on_index(&crate::commands::command(node, &args).await, name)
}

pub(crate) async fn drop_index(
    node: &Arc<Node>,
    request: pb::DropIndexRequest,
) -> Result<pb::DropIndexResponse, Status> {
    let mut out = vec!["FT.DROPINDEX".to_owned(), request.name];
    if request.delete_documents {
        out.push("DD".to_owned());
    }
    let name = out[1].clone();
    let reply = run_on_index(node, words(out), &name).await?;
    expect_ok("drop_index", &reply)?;
    Ok(pb::DropIndexResponse {})
}

pub(crate) async fn list(node: &Arc<Node>) -> Result<pb::ListIndexesResponse, Status> {
    let reply = run(node, words(["FT._LIST"])).await?;
    let mut names = Vec::new();
    for item in items("list_indexes", &reply)? {
        names.push(String::from_utf8_lossy(&bytes_of("list_indexes", item)?).into_owned());
    }
    names.sort();
    Ok(pb::ListIndexesResponse { names })
}

/// A field of a definition as a message.
fn field_of(a: &Attribute) -> pb::IndexField {
    pb::IndexField {
        name: a.identifier.clone(),
        alias: if a.alias == a.identifier {
            String::new()
        } else {
            a.alias.clone()
        },
        r#type: match a.kind {
            Kind::Text => pb::IndexFieldType::Text,
            Kind::Tag => pb::IndexFieldType::Tag,
            Kind::Numeric => pb::IndexFieldType::Numeric,
        } as i32,
        sortable: a.sortable,
        unf: a.unf,
        no_index: a.noindex,
        separator: if a.kind == Kind::Tag {
            String::from_utf8_lossy(&[a.separator]).into_owned()
        } else {
            String::new()
        },
        case_sensitive: a.casesensitive,
        index_empty: a.indexempty,
        index_missing: a.indexmissing,
        no_stem: a.nostem,
        weight: (a.kind == Kind::Text).then_some(a.weight),
        with_suffix_trie: a.suffixtrie,
        analyzer: a.analyzer.clone(),
        languages: Vec::new(),
        language: a.language.clone(),
    }
}

/// An index's definition, its document count and its size as a response.
fn info_of(def: &IndexDef, docs: i64, size: MemoryEstimate) -> pb::GetIndexResponse {
    pb::GetIndexResponse {
        name: def.name.clone(),
        prefixes: if def.prefixes == [String::new()] {
            Vec::new()
        } else {
            def.prefixes.clone()
        },
        filter: def
            .filter
            .as_ref()
            .map(|f| f.source().to_owned())
            .unwrap_or_default(),
        default_score: def.default_score,
        storage_options: STORAGE
            .iter()
            .filter(|(_, word)| {
                OPTIONS
                    .iter()
                    .any(|(name, bit)| name == word && def.options & bit != 0)
            })
            .map(|(option, _)| *option as i32)
            .collect(),
        fields: def.attributes.iter().map(field_of).collect(),
        num_docs: u64::try_from(docs).unwrap_or(0),
        analyzers: def.analyzers.iter().map(analyzers::named).collect(),
        data_bytes: size.data_bytes,
        index_bytes: size.index_bytes,
        priority: def.priority,
    }
}

pub(crate) async fn get(
    node: &Arc<Node>,
    request: pb::GetIndexRequest,
) -> Result<pb::GetIndexResponse, Status> {
    let (def, docs, size) =
        index::describe(node, &request.name)
            .await
            .map_err(|reply| match reply {
                missing if missing == index::no_such_index(&request.name) => {
                    missing_index(&request.name)
                }
                crate::commands::reply::Reply::Error(text) => super::status_of(&text),
                other => Status::internal(format!("unexpected reply to get_index: {other:?}")),
            })?;
    Ok(info_of(&def, docs, size))
}

pub(crate) async fn set_synonym_group(
    node: &Arc<Node>,
    request: pb::SetSynonymGroupRequest,
) -> Result<pb::SetSynonymGroupResponse, Status> {
    let name = request.index;
    let mut out = vec!["FT.SYNSET".to_owned(), name.clone(), request.group];
    out.extend(request.words);
    let reply = run_on_index(node, words(out), &name).await?;
    expect_ok("set_synonym_group", &reply)?;
    Ok(pb::SetSynonymGroupResponse {})
}

pub(crate) async fn delete_synonym_group(
    node: &Arc<Node>,
    request: pb::DeleteSynonymGroupRequest,
) -> Result<pb::DeleteSynonymGroupResponse, Status> {
    let out = words(["FT.SYNDEL", &request.index, &request.group]);
    let reply = run_on_index(node, out, &request.index).await?;
    expect_ok("delete_synonym_group", &reply)?;
    Ok(pb::DeleteSynonymGroupResponse {})
}

pub(crate) async fn synonym_groups(
    node: &Arc<Node>,
    request: pb::SynonymGroupsRequest,
) -> Result<pb::SynonymGroupsResponse, Status> {
    let name = index::name_of(node, &request.index).await;
    let def = crate::commands::search::definition(node, &name).await;
    let def = def.map_err(|reply| match reply {
        crate::commands::reply::Reply::Error(text) => super::status_of(&text),
        other => Status::internal(format!("unexpected reply to synonym_groups: {other:?}")),
    })?;
    let groups = def.synonyms.groups().iter();
    let groups = groups.map(|(name, words)| pb::SynonymGroup {
        name: name.clone(),
        words: words.clone(),
    });
    Ok(pb::SynonymGroupsResponse {
        groups: groups.collect(),
    })
}

/// Adds, moves or deletes an alias.
pub(crate) async fn alias(
    node: &Arc<Node>,
    command: &str,
    request: pb::AliasRequest,
) -> Result<pb::AliasResponse, Status> {
    let mut out = vec![command.to_owned(), request.alias];
    if command != "FT.ALIASDEL" {
        out.push(request.index);
    }
    let reply = run(node, words(out)).await?;
    expect_ok("the alias call", &reply)?;
    Ok(pb::AliasResponse {})
}

pub(crate) async fn tag_values(
    node: &Arc<Node>,
    request: pb::TagValuesRequest,
) -> Result<pb::TagValuesResponse, Status> {
    let out = words(["FT.TAGVALS", &request.index, &request.field]);
    let reply = run_on_index(node, out, &request.index).await?;
    let mut values = Vec::new();
    for item in items("tag_values", &reply)? {
        values.push(bytes_of("tag_values", item)?);
    }
    values.sort();
    Ok(pb::TagValuesResponse { values })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// During a rolling upgrade a pod of the version before priorities checks and makes the index
    /// from these words. What it reads of the bytes that are stored is tested with
    /// `rations::index::encode`.
    #[test]
    fn an_index_without_a_priority_is_sent_as_before_there_was_one() {
        let words = |priority: i32| {
            let request = pb::CreateIndexRequest {
                name: "shop".to_owned(),
                prefixes: vec!["item:".to_owned()],
                fields: vec![pb::IndexField {
                    name: "cat".to_owned(),
                    r#type: pb::IndexFieldType::Tag as i32,
                    ..Default::default()
                }],
                priority,
                ..Default::default()
            };
            let words = create_words(&request).unwrap();
            String::from_utf8(words.join(&b' ')).unwrap()
        };
        assert_eq!(
            words(0),
            "FT.CREATE shop ON HASH PREFIX 1 item: SCHEMA cat TAG"
        );
        assert_eq!(
            words(-2),
            "FT.CREATE shop ON HASH PREFIX 1 item: PRIORITY -2 SCHEMA cat TAG"
        );
    }
}
