//! The index registry: the definitions of the indexes and their aliases,
//! kept as records in two collections of the database, and what creating, altering and
//! dropping an index does to the hashes it holds.
//!
//! A hash that exists when an index is created and that the index will hold moves into it
//! (or is copied, when another index holds it, T171); dropping an index gives them back to the
//! plain hashes, or deletes them. The caller serialises these calls against the hash writes of
//! [`crate::hash`] (the server holds a lock).
//!
//! ```
//! use std::sync::Arc;
//!
//! use rations::db::{Config, Database};
//! use rations::engine::{IndexDefinition, IndexField, Rations};
//! use rations::hash::Hashes;
//! use rations::registry;
//!
//! let db = Database::new(Config::default());
//! let hashes = Hashes::open(&db, "plain", Arc::new(Vec::new()))?;
//! hashes.hash_set("item:1", &[("cat", &b"red"[..])])?;
//!
//! // Creating the index moves the hash into it ...
//! let other = Rations::new(Config::default());
//! let shop = IndexDefinition::new("shop").prefix("item:").field(IndexField::tag("cat"));
//! other.create_index(&shop)?;
//! let def = other.definition("shop")?;
//! registry::create(&db, &def, "plain", &|_| false)?;
//! assert!(db.collection("shop")?.exists("item:1"));
//! assert_eq!(registry::definitions(&db)?.len(), 1);
//!
//! // ... and dropping it gives the hash back.
//! registry::drop_index(&db, "shop", false, "plain", &mut |_| {})?;
//! assert!(db.collection("plain")?.exists("item:1"));
//! assert!(registry::definitions(&db)?.is_empty());
//! # Ok::<(), rations::Error>(())
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;

use crate::collection::{Collection, MemoryEstimate};
use crate::db::Database;
use crate::deadline::Deadline;
use crate::hash::{self, Fields};
use crate::index::{
    check_addition, decode_stored, decode_stored_reusing, encode, Attribute, IndexDef, Synonyms,
};
use crate::log::LogOp;
use crate::query::filter::Filter;
use crate::query::{Query, Row};
use crate::schema::Schema;
use crate::{Error, Result};

/// The collection holding the index definitions.
pub const INDEXES: &str = "__rations_indexes";
/// The collection holding the index aliases (T157): the key is the alias, its field `index`
/// the name of the index it stands for.
pub const ALIASES: &str = "__rations_aliases";
const TARGET: &str = "index";
const DEF: &str = "def";
/// A definition's field with the one an [`alter`] is about to give the index. It is logged before
/// anything else of the alter, so that a pod that cannot run it stops with the index as it was, and
/// one that can keeps the index as it was until the alter is done ([`undo_unfinished_alters`]).
const NEXT: &str = "next";
/// A definition's field holding a random number drawn when the index was created (T111), so
/// a cursor can tell its index from one created later under the same name.
const MADE: &str = "made";

/// A fresh nonzero random number.
fn random_id() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
        | 1
}

fn syntax(message: impl Into<String>) -> Error {
    Error::Syntax(message.into())
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}

fn unsupported(what: &str) -> Error {
    Error::Unsupported(what.to_owned())
}

/// The records of the definitions collection of `db`; none if it is missing.
fn definition_rows(db: &Database) -> Result<Vec<Row>> {
    definition_rows_until(db, Deadline::default())
}

fn definition_rows_until(db: &Database, deadline: Deadline) -> Result<Vec<Row>> {
    let collection = match db.collection_until(INDEXES, deadline) {
        Ok(collection) => collection,
        Err(Error::UnknownCollection(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    if !deadline.limited() && collection.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = Query::new().filter(Filter::All);
    query.deadline = deadline;
    Ok(collection
        .query(&query)
        .map_err(|e| match e {
            Error::QueryTimeout(_) => e,
            _ => invalid(e.to_string()),
        })?
        .rows)
}

/// Decoded definitions are valid only for the stored bytes they came from. Keeping the last read
/// also lets a new definition loaded by a replica share the unchanged groups.
pub(crate) type ReadDefinitions = RwLock<BTreeMap<String, (Arc<Vec<u8>>, IndexDef)>>;

fn read_definition(db: &Database, name: &str, blob: &[u8]) -> Result<IndexDef> {
    read_definition_until(db, name, blob, Deadline::default())
}

fn read_definition_until(
    db: &Database,
    name: &str,
    blob: &[u8],
    deadline: Deadline,
) -> Result<IndexDef> {
    let kept = deadline.read(&db.read_definitions)?.get(name).cloned();
    if let Some((bytes, def)) = &kept {
        if bytes.as_slice() == blob {
            return Ok(def.clone());
        }
    }
    let previous = kept.as_ref().map(|(_, def)| &def.synonyms);
    let def = decode_stored_reusing(name, blob, previous)?.with_features(db.features());
    if !deadline.limited() {
        db.read_definitions
            .write()
            .insert(name.to_owned(), (Arc::new(blob.to_vec()), def.clone()));
    }
    deadline.check()?;
    Ok(def)
}

/// Every index definition on this db's database, in name order. A missing definitions
/// collection means none.
pub fn definitions(db: &Database) -> Result<Vec<IndexDef>> {
    definitions_until(db, Deadline::default())
}

pub(crate) fn definitions_until(db: &Database, deadline: Deadline) -> Result<Vec<IndexDef>> {
    let mut defs = Vec::new();
    for row in definition_rows_until(db, deadline)? {
        let blob = row
            .fields
            .iter()
            .find(|(n, _)| &**n == DEF)
            .map(|(_, v)| v.as_slice())
            .unwrap_or_default();
        defs.push(read_definition_until(db, &row.key, blob, deadline)?);
    }
    crate::deadline::sort(
        &mut defs,
        usize::MAX,
        |a, b| a.name.cmp(&b.name),
        deadline,
        true,
    )?;
    if !deadline.limited() {
        db.read_definitions
            .write()
            .retain(|name, _| defs.binary_search_by(|def| def.name.cmp(name)).is_ok());
    }
    Ok(defs)
}

/// Refuses the database if a definition in it names an analyzer that cannot run here, also for a
/// field that is not indexed.
pub(crate) fn check_analyzers(db: &Database) -> Result<()> {
    let rows = definition_rows(db).unwrap_or_default();
    rows.iter()
        .try_for_each(|row| check_logged(db, &row.key, &row.fields))
}

/// [`check_analyzers`] for the record of the index `name` in the definitions collection: the
/// definition, and the one an alter is about to give it.
pub(crate) fn check_logged<N: AsRef<str>>(
    db: &Database,
    name: &str,
    fields: &[(N, Vec<u8>)],
) -> Result<()> {
    fields
        .iter()
        .filter(|(field, _)| [DEF, NEXT].contains(&field.as_ref()))
        // A damaged definition is an error of the calls that need it.
        .filter_map(|(field, blob)| {
            if field.as_ref() == DEF {
                read_definition(db, name, blob).ok()
            } else {
                decode_stored(name, blob).ok()
            }
        })
        .try_for_each(|def| check_stored(db, &def))
}

/// Whether the definition of the index `name` announces an alter.
pub(crate) fn is_announced(db: &Database, name: &str) -> bool {
    let record = db.collection(INDEXES).ok().and_then(|c| c.get(name));
    record.is_some_and(|fields| fields.iter().any(|(field, _)| &**field == NEXT))
}

/// Whether there is an index `name`.
#[doc(hidden)]
pub fn is_defined(db: &Database, name: &str) -> bool {
    db.collection(INDEXES).is_ok_and(|c| c.exists(name))
}

/// The index that the logged change `op` gives its definition, or takes it from: an alter of it that
/// had begun is over.
pub(crate) fn settled(op: &LogOp) -> Option<&str> {
    match op {
        LogOp::Put {
            collection,
            key,
            fields,
            ..
        } if collection == INDEXES => {
            let announces = fields.iter().any(|(field, _)| field == NEXT);
            (!announces).then_some(key)
        }
        LogOp::Delete { collection, key } if collection == INDEXES => Some(key),
        _ => None,
    }
}

fn check_stored(db: &Database, def: &IndexDef) -> Result<()> {
    def.used_analyzers()
        .try_for_each(|analyzer| db.features().check_stored(&def.name, &analyzer))
}

fn overlaps(a: &str, b: &str) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// Why `def` cannot be created next to `existing`, if so. Prefixes may overlap (T171): a hash
/// under both is indexed in each.
fn conflict(
    db: &Database,
    def: &IndexDef,
    existing: &[IndexDef],
    is_reserved: &dyn Fn(&str) -> bool,
) -> Option<Error> {
    if existing.iter().any(|e| e.name == def.name) {
        return Some(syntax("Index already exists"));
    }
    if alias_target(db, &def.name).is_some() {
        return Some(unsupported("An index named like an alias"));
    }
    if db.collection(&def.name).is_ok() || is_reserved(&def.name) {
        return Some(invalid(format!(
            "a collection named '{}' already exists; index names share the namespace of collections",
            def.name
        )));
    }
    None
}

/// The keys of a collection.
fn all_keys(collection: &Collection) -> Result<Vec<String>> {
    Ok(collection
        .query(&Query::new().filter(Filter::All).keys_only())
        .map_err(|e| invalid(e.to_string()))?
        .rows
        .into_iter()
        .map(|row| row.key.to_string())
        .collect())
}

/// A hash that exists when an index is created and that the new index will hold.
struct Incoming {
    key: String,
    fields: Fields,
    ttl: Option<Duration>,
    /// Whether it is a plain hash, which moves into the index; one that already is in
    /// another index (T171) is copied, and the other copy stays.
    plain: bool,
}

/// The existing hashes (leaving ones too) under the prefixes of `def` that it will hold: the
/// plain hashes that pass its filter, which move into it, and the hashes of the `existing`
/// indexes with overlapping prefixes that pass it, which are copied (T171).
fn hashes_to_move(
    db: &Database,
    def: &IndexDef,
    existing: &[IndexDef],
    plain: &str,
) -> Result<Vec<Incoming>> {
    let mut found = Vec::new();
    if let Ok(hashes) = db.collection(plain).map(|c| c.with_leaving()) {
        for key in all_keys(&hashes)? {
            if def.covers(&key) {
                let fields = hash::read_blob(&hashes, &key)?;
                if def.admits(&key, &fields) {
                    let ttl = hashes.ttl(&key).flatten();
                    found.push(Incoming {
                        key,
                        fields,
                        ttl,
                        plain: true,
                    });
                }
            }
        }
    }
    let mut seen = std::collections::HashSet::new();
    for other in existing {
        let overlapping = other
            .prefixes
            .iter()
            .any(|q| def.prefixes.iter().any(|p| overlaps(p, q)));
        let Ok(collection) = db.collection(&other.name).map(|c| c.with_leaving()) else {
            continue;
        };
        if !overlapping {
            continue;
        }
        for key in all_keys(&collection)? {
            // A hash in two existing indexes is read once, from the first by name.
            if !def.covers(&key) || !seen.insert(key.clone()) {
                continue;
            }
            let fields = collection
                .get(&key)
                .unwrap_or_default()
                .into_iter()
                .map(|(n, v)| (n.as_bytes().to_vec(), v))
                .collect::<Vec<_>>();
            if def.admits(&key, &fields) {
                let ttl = collection.ttl(&key).flatten();
                found.push(Incoming {
                    key,
                    fields,
                    ttl,
                    plain: false,
                });
            }
        }
    }
    Ok(found)
}

/// Whether the name of a new index `def` is free on this partition: the error says what has it.
/// [`check_create`] checks it too.
pub fn check_name(db: &Database, def: &IndexDef, is_reserved: &dyn Fn(&str) -> bool) -> Result<()> {
    match conflict(db, def, &definitions(db)?, is_reserved) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// What `create_index` would do on this partition, without doing it: its errors, if any.
pub fn check_create(
    db: &Database,
    def: &IndexDef,
    plain: &str,
    is_reserved: &dyn Fn(&str) -> bool,
) -> Result<()> {
    def.check_analyzers()?;
    def.check_available(db.features())?;
    def.check_filter()?;
    let existing = definitions(db)?;
    if let Some(error) = conflict(db, def, &existing, is_reserved) {
        return Err(error);
    }
    for hash in hashes_to_move(db, def, &existing, plain)? {
        def.check_fields(&hash.key, &hash.fields)?;
    }
    Ok(())
}

/// Creates the index on this partition and moves the plain hashes under its prefixes into it
/// (copying those another index holds, T171).
/// Returns the newest LSN written.
pub fn create(
    db: &Database,
    def: &IndexDef,
    plain: &str,
    is_reserved: &dyn Fn(&str) -> bool,
) -> Result<Option<u64>> {
    // `def` may be built by hand: a stored definition that `decode` refuses would make every
    // index of the database unreadable.
    def.check_analyzers()?;
    def.check_available(db.features())?;
    def.check_filter()?;
    let existing = definitions(db)?;
    if let Some(error) = conflict(db, def, &existing, is_reserved) {
        return Err(error);
    }
    let movable = hashes_to_move(db, def, &existing, plain)?;
    for hash in &movable {
        def.check_fields(&hash.key, &hash.fields)?;
    }
    let definitions = open_definitions(db)?;
    let collection = db
        .create_collection(&def.name, def.schema())
        .map_err(|e| invalid(e.to_string()))?;
    let hashes = db.collection(plain).ok();
    // Fill the new collection first, leaving the plain hashes alone: if anything fails the
    // collection is dropped and the partition is as it was.
    let publish = || -> Result<()> {
        for hash in &movable {
            hash::store_indexed(&collection, &hash.key, &hash.fields, hash.ttl)?;
        }
        let made = random_id().to_string();
        definitions
            .insert_lsn(&def.name, &[(DEF, &encode(def)), (MADE, made.as_bytes())])
            .map_err(|e| invalid(e.to_string()))?;
        Ok(())
    };
    if let Err(error) = publish() {
        let _ = db.drop_collection(&def.name);
        return Err(error);
    }
    // The index is in place: now the hashes leave the plain collection. A key command cannot
    // see the two copies at once, because it needs the lock held here.
    if let Some(hashes) = &hashes {
        for hash in movable.iter().filter(|h| h.plain) {
            hashes.delete_lsn(&hash.key);
        }
    }
    Ok(Some(db.latest_lsn()))
}

/// Drops the index on this partition. Its hashes go back to the plain hashes (or are deleted
/// with `delete_hashes`). Returns the newest LSN written.
pub fn drop_index(
    db: &Database,
    name: &str,
    delete_hashes: bool,
    plain: &str,
    on_delete: &mut dyn FnMut(&str),
) -> Result<Option<u64>> {
    let defs = definitions(db)?;
    if !defs.iter().any(|d| d.name == name) {
        return Err(no_such_index(name));
    }
    // Else a replica takes the drop for that of an alter, and would put the index back beside the
    // hashes that left it.
    withdraw_alter(db, name);
    // Hashes that are leaving are stored too, and go where the others go.
    if let Ok(collection) = db.collection(name).map(|c| c.with_leaving()) {
        // The other indexes that may hold a copy of the same hashes (T171).
        let others: Vec<(&IndexDef, Collection)> = defs
            .iter()
            .filter(|d| d.name != name)
            .filter_map(|d| Some((d, db.collection(&d.name).ok()?.with_leaving())))
            .collect();
        if delete_hashes {
            // The hashes go, from every index that holds one: a `WATCH` on one of them
            // aborts (T090).
            for key in all_keys(&collection)? {
                on_delete(&key);
                for (other, copy) in &others {
                    if other.covers(&key) {
                        copy.delete_lsn(&key);
                    }
                }
            }
        } else {
            let plain = hash::open_plain(db, plain)?;
            for key in all_keys(&collection)? {
                // A hash another index holds stays there.
                if others.iter().any(|(_, copy)| copy.exists(&key)) {
                    continue;
                }
                let ttl = collection.ttl(&key).flatten();
                let fields = collection
                    .get(&key)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(n, v)| (n.as_bytes().to_vec(), v))
                    .collect::<Vec<_>>();
                hash::store_plain(&plain, &key, &fields, ttl)?;
            }
        }
        db.drop_collection(name)
            .map_err(|e| invalid(e.to_string()))?;
    }
    if let Ok(definitions) = db.collection(INDEXES) {
        definitions.delete_lsn(name);
        db.read_definitions.write().remove(name);
    }
    drop_aliases_of(db, name)?;
    Ok(Some(db.latest_lsn()))
}

/// The definition of the index `name`, which may not be an alias.
#[doc(hidden)]
pub fn definition_of(db: &Database, name: &str) -> Result<IndexDef> {
    db.collection(INDEXES)
        .ok()
        .and_then(|records| records.with_field(name, DEF, |blob| read_definition(db, name, blob)))
        .ok_or_else(|| no_such_index(name))?
}

/// What [`set_synonym_group`] would do on this database, without doing it: its errors, if any.
pub fn check_synonym_group(
    db: &Database,
    name: &str,
    group: &str,
    words: Vec<String>,
) -> Result<()> {
    definition_of(db, name)?
        .synonyms
        .check_set(group, &words)
        .map(|_| ())
}

/// Sets the synonym group `group` of the index `name` to `words`. Returns the newest LSN written.
///
/// ```
/// use rations::db::Config;
/// use rations::engine::{IndexDefinition, IndexField, Rations};
/// use rations::registry;
///
/// let engine = Rations::new(Config::default());
/// engine.create_index(&IndexDefinition::new("ads").field(IndexField::text("title")))?;
/// let words = vec!["car".to_owned(), "auto".to_owned()];
/// registry::check_synonym_group(engine.db(), "ads", "cars", words.clone())?;
/// registry::set_synonym_group(engine.db(), "ads", "cars", words)?;
/// registry::delete_synonym_group(engine.db(), "ads", "cars")?;
/// assert!(registry::delete_synonym_group(engine.db(), "ads", "cars").is_err());
/// # Ok::<(), rations::Error>(())
/// ```
pub fn set_synonym_group(
    db: &Database,
    name: &str,
    group: &str,
    words: Vec<String>,
) -> Result<Option<u64>> {
    change_synonyms(db, name, |synonyms| synonyms.set(group, words))?;
    Ok(Some(db.latest_lsn()))
}

/// Deletes the synonym group `group` of the index `name`; an error if either is missing. Returns
/// the newest LSN written.
pub fn delete_synonym_group(db: &Database, name: &str, group: &str) -> Result<Option<u64>> {
    change_synonyms(db, name, |synonyms| synonyms.delete(group))?;
    Ok(Some(db.latest_lsn()))
}

/// Changes the synonym groups of the index `name` with `change`. Nothing is written if it fails.
pub(crate) fn change_synonyms(
    db: &Database,
    name: &str,
    change: impl FnOnce(&mut Synonyms) -> Result<()>,
) -> Result<()> {
    let _write = db.synonym_writes.lock();
    let mut def = definition_of(db, name)?;
    change(&mut def.synonyms)?;
    let made = made(db, name).unwrap_or_default();
    let bytes = encode(&def);
    open_definitions(db)?
        .insert_lsn(name, &[(DEF, &bytes), (MADE, &made)])
        .map_err(|e| invalid(e.to_string()))?;
    db.read_definitions
        .write()
        .insert(name.to_owned(), (Arc::new(bytes), def));
    Ok(())
}

/// The definition of `name` with `added` after its fields, or why that is not possible.
fn altered(defs: &[IndexDef], name: &str, added: &[Attribute]) -> Result<IndexDef> {
    let mut def = defs
        .iter()
        .find(|d| d.name == name)
        .cloned()
        .ok_or_else(|| syntax("Unknown index name"))?;
    let added = def.in_its_language(added);
    for (i, a) in added.iter().enumerate() {
        // The versions of one added field share its name.
        let twice = added[..i]
            .iter()
            .find(|e| e.alias == a.alias || e.identifier == a.identifier)
            .map(|_| a.alias.as_str());
        check_addition(&def.attributes, a)?;
        if let Some(shown) = twice {
            return Err(syntax(format!("Duplicate field in schema - {shown}")));
        }
    }
    def.attributes.extend(added);
    // A new field may name a custom analyzer the index defines.
    def.check_altered()?;
    Ok(def)
}

/// Calls `visit` with each record of `collection`, also those that are leaving: its key, fields and
/// time to live.
///
/// The keys are listed one shard at a time, so the list stays small, and no shard is locked while
/// `visit` runs.
fn each_record(
    collection: &Collection,
    mut visit: impl FnMut(&str, &Fields, Option<Duration>) -> Result<()>,
) -> Result<()> {
    let collection = &collection.with_leaving();
    for shard in 0..collection.shard_count() {
        for key in collection.matching_keys(shard, |_| true) {
            // The time first: a record that expires in between is gone, not one without a time.
            let Some((ttl, fields)) = collection.ttl(&key).zip(collection.get(&key)) else {
                continue;
            };
            let fields = fields.into_iter();
            let fields = fields.map(|(n, v)| (n.as_bytes().to_vec(), v)).collect();
            visit(&key, &fields, ttl)?;
        }
    }
    Ok(())
}

/// Creates the collection of the index `def` with the records of `old`, the one it had.
fn build_from(db: &Database, def: &IndexDef, old: Option<&Collection>) -> Result<()> {
    let collection = db
        .create_collection(&def.name, def.schema())
        .map_err(|e| invalid(e.to_string()))?;
    let Some(old) = old else {
        return Ok(());
    };
    // The rebuilt collection leaves out the same records.
    if let Some(rule) = old.leaving_rule() {
        collection.set_leaving_rule(rule);
    }
    each_record(old, |key, fields, ttl| {
        hash::store_indexed(&collection, key, fields, ttl).map(|_| ())
    })
}

/// What `alter_index` would do on this partition, without doing it: its errors, if any.
pub fn check_alter(db: &Database, name: &str, added: &[Attribute]) -> Result<()> {
    let def = altered(&definitions(db)?, name, added)?;
    def.check_available(db.features())?;
    if let Ok(collection) = db.collection(name) {
        each_record(&collection, |key, fields, _| def.check_fields(key, fields))?;
    }
    Ok(())
}

/// Adds `added` to the schema of index `name` on this partition and indexes its hashes under
/// the new fields. The collection is rebuilt: it is dropped and created again with the longer
/// schema, and its records are written to the new one, all under the index
/// lock, so no command sees it between. The old collection is kept until the end, so both take
/// memory for that time.
///
/// For whoever applies the log this is one step: the new definition is announced in the record of the
/// old one first, and written last. In between a database keeps the index as it was; if the log
/// ends there, [`undo_unfinished_alters`] puts it back.
/// Returns the newest LSN written.
pub fn alter(db: &Database, name: &str, added: &[Attribute]) -> Result<Option<u64>> {
    let defs = definitions(db)?;
    let def = altered(&defs, name, added)?;
    def.check_available(db.features())?;
    let old = defs
        .iter()
        .find(|d| d.name == name)
        .ok_or_else(|| syntax("Unknown index name"))?;
    let records = db.collection(name).ok();
    if let Some(records) = &records {
        each_record(records, |key, fields, _| def.check_fields(key, fields))?;
    }
    let definitions = open_definitions(db)?;
    let made = made(db, name).unwrap_or_default();
    let define = |fields: &[(&str, &[u8])]| {
        let written = definitions.insert_lsn(name, fields);
        written.map_err(|e| invalid(e.to_string()))
    };
    define(&[(DEF, &encode(old)), (MADE, &made), (NEXT, &encode(&def))])?;
    if records.is_some() {
        db.hold(name, None).map_err(|e| invalid(e.to_string()))?;
    }
    let built = build_from(db, &def, records.as_ref());
    if built.is_err() {
        // Back to the schema it had, with its hashes.
        let _ = db.drop_collection(name);
        let _ = build_from(db, old, records.as_ref());
    }
    let now = if built.is_ok() { &def } else { old };
    let defined = define(&[(DEF, &encode(now)), (MADE, &made)]);
    db.release(name);
    built?;
    defined?;
    Ok(Some(db.latest_lsn()))
}

/// Rebuilds the collection of every index that lacks fields of its definition. A snapshot is
/// consistent per shard only: one written while an index was altered can have the collection from
/// before and the definition from after it. An alter that has not ended is left alone.
///
/// A record can have a value that does not fit an added field, from before it was changed to allow
/// the alter. No record is dropped: the collection stays, and if `last`, as no log follows that
/// could repair it, the definition goes back to the fields that the collection has. The alter is
/// then not done, and can be repeated.
///
/// Nothing is logged but that change of a definition, whose entry the caller drops. Returns whether
/// an index was changed.
pub(crate) fn complete_schemas(db: &Database, last: bool) -> bool {
    let mut changed = false;
    for mut def in definitions(db).unwrap_or_default() {
        let Ok(collection) = db.collection(&def.name) else {
            continue;
        };
        if db.is_held(&def.name) {
            continue;
        }
        let has = collection.schema();
        let lacks = |def: &IndexDef| {
            let schema = def.schema();
            let lacking = schema
                .fields()
                .any(|(field, _)| !has.iter().any(|(name, _)| &**name == field));
            lacking
        };
        if !lacks(&def) {
            continue;
        }
        if db.rebuild(&def.name, def.schema()).is_ok() {
            changed = true;
            continue;
        }
        if !last {
            continue;
        }
        // An alter adds its fields at the end.
        while lacks(&def) && def.attributes.pop().is_some() {}
        let made = made(db, &def.name).unwrap_or_default();
        let reverted = !def.attributes.is_empty()
            && open_definitions(db).is_ok_and(|definitions| {
                let fields: [(&str, &[u8]); 2] = [(DEF, &encode(&def)), (MADE, &made)];
                definitions.insert(&def.name, &fields).is_ok()
            });
        // The library has no logger, and this must not pass unnoticed. The error itself is left out,
        // as it quotes a value of a record; a failed write to stderr changes nothing.
        let _ = std::io::Write::write_fmt(
            &mut std::io::stderr(),
            format_args!(
                "rations: a snapshot written while index {:?} was altered has records that do not \
                 fit its new fields; {}\n",
                def.name,
                if reverted {
                    "the alter is not done, repeat it"
                } else {
                    "its collection lacks them"
                }
            ),
        );
        changed |= reverted;
    }
    changed
}

/// Puts back every index whose [`alter`] had begun in the log that was applied to this database, but
/// had not ended: with the fields and the records it had before. An index that then lacks fields of
/// its definition, as a snapshot written during an alter can leave it, gets them, or, if a record
/// does not fit them, loses them from its definition. Returns whether it changed an index either
/// way.
///
/// Call it when no more of that log will come, before anything else is written: when a replica
/// becomes the master, or a restore has applied the last entry. The log does not tell of this,
/// so its entries are dropped if there was such an index, and every database that follows this one
/// needs a snapshot ([`Database::snapshot_to`]).
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::engine::{IndexDefinition, IndexField, Rations};
/// use rations::registry::undo_unfinished_alters;
///
/// let config = Config { log_enabled: true, ..Config::default() };
/// let master = Rations::new(config);
/// master.create_index(&IndexDefinition::new("shop").field(IndexField::tag("cat")))?;
/// master.hash_set("lamp", &[("cat", &b"home"[..])])?;
/// let before = master.db().latest_lsn();
/// master.alter_index("shop", &[IndexField::numeric("price")])?;
///
/// // The master dies when the replica has the first entries of the alter.
/// let replica = Database::new(Config::default());
/// for entry in master.db().log_from(1).expect("buffered") {
///     if entry.lsn <= before + 2 {
///         replica.apply(&entry)?;
///     }
/// }
/// assert!(replica.collection("shop").is_err());
/// assert!(undo_unfinished_alters(&replica));
/// assert!(replica.collection("shop")?.exists("lamp"));
/// # Ok::<(), rations::Error>(())
/// ```
pub fn undo_unfinished_alters(db: &Database) -> bool {
    let unfinished = db.unfinished();
    for (name, old) in &unfinished {
        // A snapshot that was written during the alter may have the definition from after it. The
        // index then gets the fields that this one has.
        let later = (!is_announced(db, name))
            .then(|| definitions(db).ok()?.into_iter().find(|d| d.name == *name))
            .flatten();
        let rebuilt = later.is_some_and(|def| {
            let _ = db.drop_collection(name);
            build_from(db, &def, Some(old)).is_ok()
        });
        if rebuilt {
            db.release(name);
        } else {
            db.put_back(name);
        }
        withdraw_alter(db, name);
    }
    let changed = complete_schemas(db, true) || !unfinished.is_empty();
    if changed {
        db.reset_log(db.latest_lsn());
    }
    changed
}

/// Drops the collection `name` for a caller of the database, not as a part of an index change; it
/// may be the collection of an index, whose definition stays. Call it under the lock that keeps
/// alters away.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::schema::Schema;
///
/// let db = Database::new(Config::default());
/// db.create_collection("items", Schema::new())?;
/// rations::registry::drop_collection(&db, "items")?;
/// assert!(db.list_collections().is_empty());
/// # Ok::<(), rations::Error>(())
/// ```
pub fn drop_collection(db: &Database, name: &str) -> Result<()> {
    // Else a replica takes the drop for that of an alter, and would undo it when it leads.
    withdraw_alter(db, name);
    db.drop_collection(name)?;
    // A restore whose snapshot has the definitions from after the drop keeps the collection too,
    // until a later entry gives the index its definition: here is one.
    let record = db.collection(INDEXES).ok().and_then(|c| {
        let fields = c.get(name)?;
        Some((c, fields))
    });
    if let Some((definitions, fields)) = record {
        let fields: Vec<(&str, &[u8])> = fields.iter().map(|(n, v)| (&**n, v.as_slice())).collect();
        definitions
            .insert_lsn(name, &fields)
            .map_err(|e| invalid(e.to_string()))?;
    }
    Ok(())
}

/// Takes the announcement of an [`alter`] that did not follow out of the definition of the index
/// `name`, if there is one: a master may die right after it. Call it before the collection of an index
/// is dropped for another reason than an alter, under the lock that keeps alters away.
///
/// ```
/// use rations::db::{Config, Database};
///
/// let db = Database::new(Config::default());
/// // Nothing is announced, so nothing changes.
/// rations::registry::withdraw_alter(&db, "shop");
/// assert!(db.list_collections().is_empty());
/// ```
pub fn withdraw_alter(db: &Database, name: &str) {
    if !is_announced(db, name) {
        return;
    }
    if let Ok(definitions) = db.collection(INDEXES) {
        definitions.remove_fields(name, &[NEXT]);
    }
}

/// The index the alias `name` stands for on this partition, if it is one (T157).
pub fn alias_target(db: &Database, name: &str) -> Option<String> {
    alias_target_until(db, name, Deadline::default())
        .ok()
        .flatten()
}

pub(crate) fn alias_target_until(
    db: &Database,
    name: &str,
    deadline: Deadline,
) -> Result<Option<String>> {
    let collection = match db.collection_until(ALIASES, deadline) {
        Ok(collection) => collection,
        Err(Error::UnknownCollection(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(collection
        .read_key_until(name, deadline, |shard, view| shard.get_at(name, view))?
        .and_then(|fields| fields.into_iter().find(|(n, _)| &**n == TARGET))
        .and_then(|(_, v)| String::from_utf8(v).ok()))
}

fn open_aliases(db: &Database) -> Result<Collection> {
    db.collection(ALIASES).or_else(|_| {
        db.create_collection(ALIASES, Schema::new())
            .or_else(|_| db.collection(ALIASES))
            .map_err(|e| invalid(e.to_string()))
    })
}

/// Why the alias command could not be done on this partition, or `Ok`.
pub fn alias_plan(db: &Database, op: &str, alias: &str, index: Option<&str>) -> Result<()> {
    let defs = definitions(db)?;
    let current = alias_target(db, alias);
    if op == "aliasdel" {
        return match current {
            Some(_) => Ok(()),
            None => Err(syntax("Alias does not exist")),
        };
    }
    if !defs.iter().any(|d| Some(d.name.as_str()) == index) {
        return Err(syntax("Unknown index name"));
    }
    if defs.iter().any(|d| d.name == alias) {
        return Err(unsupported("An alias named like an index"));
    }
    if op == "aliasadd" && current.is_some() {
        return Err(syntax("Alias already exists"));
    }
    Ok(())
}

/// Runs `add_alias`, `update_alias` or `delete_alias` on this partition (T157). Returns the
/// newest LSN written.
pub fn alias(db: &Database, op: &str, alias: &str, index: Option<&str>) -> Result<Option<u64>> {
    alias_plan(db, op, alias, index)?;
    let aliases = open_aliases(db)?;
    match index {
        Some(index) => {
            aliases
                .insert_lsn(alias, &[(TARGET, index.as_bytes())])
                .map_err(|e| invalid(e.to_string()))?;
        }
        None => {
            aliases.delete_lsn(alias);
        }
    }
    Ok(Some(db.latest_lsn()))
}

/// Removes every alias of index `name` on this partition.
fn drop_aliases_of(db: &Database, name: &str) -> Result<()> {
    let Ok(aliases) = db.collection(ALIASES) else {
        return Ok(());
    };
    for alias in all_keys(&aliases)? {
        if alias_target(db, &alias).as_deref() == Some(name) {
            aliases.delete_lsn(&alias);
        }
    }
    Ok(())
}

/// How many hashes the index holds on this partition.
pub fn count(db: &Database, name: &str) -> Result<usize> {
    if !definitions(db)?.iter().any(|d| d.name == name) {
        return Err(no_such_index(name));
    }
    Ok(db.collection(name).map_or(0, |c| c.len()))
}

/// About how much memory the index `name` takes; nothing if there is no such index.
pub fn memory_estimate(db: &Database, name: &str) -> MemoryEstimate {
    let collection = db.collection(name);
    collection.map_or_else(|_| MemoryEstimate::default(), |c| c.memory_estimate())
}

/// Which index named `name` this db holds (T111): the random number its definition got when
/// it was created (empty for an index created before T111), or `None` if there is none. An
/// index dropped and created again under the same name has another.
pub fn made(db: &Database, name: &str) -> Option<Vec<u8>> {
    made_until(db, name, Deadline::default()).ok().flatten()
}

pub(crate) fn made_until(db: &Database, name: &str, deadline: Deadline) -> Result<Option<Vec<u8>>> {
    match db.collection_until(INDEXES, deadline) {
        Ok(collection) => collection.with_field_until(name, MADE, deadline, <[u8]>::to_vec),
        Err(Error::UnknownCollection(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The error for an index that does not exist.
pub fn no_such_index(name: &str) -> Error {
    syntax(format!("{name}: no such index"))
}

/// The error for a key prefix that is not the one prefix of any index.
pub(crate) fn no_index_over(prefix: &str) -> Error {
    syntax(format!(
        "no such index: none has `{prefix}` as its one key prefix"
    ))
}

fn open_definitions(db: &Database) -> Result<Collection> {
    db.collection(INDEXES).or_else(|_| {
        db.create_collection(INDEXES, Schema::new())
            .or_else(|_| db.collection(INDEXES))
            .map_err(|e| invalid(e.to_string()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzer::{AnalyzerDef, Features, Tokenizer};
    use crate::db::Config;
    use crate::log::LogEntry;
    use crate::schema::TagOptions;

    fn def(line: &str) -> IndexDef {
        let words: Vec<Vec<u8>> = line.split(' ').map(|w| w.as_bytes().to_vec()).collect();
        crate::index::parse_create(&words).unwrap()
    }

    #[test]
    fn each_record_locks_no_shard_while_it_visits() {
        let db = Database::new(Config {
            shards_per_collection: 8.try_into().unwrap(),
            ..Config::default()
        });
        let records = db.create_collection("c", Default::default()).unwrap();
        for i in 0..10_000 {
            records.insert(&format!("k{i}"), &[]).unwrap();
        }

        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut visited = std::collections::HashMap::new();
            each_record(&records, |key, _, _| {
                *visited.entry(key.to_owned()).or_insert(0) += 1;
                // Reads, overwrites and deletes: each takes the lock of the key's shard.
                assert!(records.get(key).is_some());
                records.insert(key, &[]).unwrap();
                if key.ends_with('7') {
                    records.delete(key);
                }
                Ok(())
            })
            .unwrap();
            done.send(visited).unwrap();
        });
        let visited = finished
            .recv_timeout(Duration::from_secs(60))
            .expect("each_record did not finish: a deadlock or a panic");

        assert_eq!(visited.len(), 10_000);
        assert!(visited.values().all(|&times| times == 1));
    }

    #[test]
    fn prefixes_cover_keys_and_overlap_either_way() {
        let d = def("FT.CREATE idx PREFIX 2 user: order: SCHEMA a TAG");
        assert!(
            d.covers("user:1") && d.covers("order:") && !d.covers("use") && !d.covers("x:user:1")
        );
        assert!(def("FT.CREATE idx SCHEMA a TAG").covers("anything"));
        assert!(
            overlaps("user:", "user:1")
                && overlaps("user:1", "user:")
                && overlaps("", "x")
                && !overlaps("a:", "b:")
        );
    }

    #[test]
    fn a_hand_built_definition_with_a_bad_analyzer_is_refused() {
        let db = Database::new(Config::default());
        create(&db, &def("FT.CREATE good SCHEMA a TEXT"), "plain", &|_| {
            false
        })
        .unwrap();

        let mut unknown = def("FT.CREATE unknown SCHEMA a TEXT");
        unknown.attributes[0].analyzer = Some("klingon".to_owned());
        let mut broken = def("FT.CREATE broken SCHEMA a TEXT");
        broken.analyzers.push((
            "parts".to_owned(),
            AnalyzerDef {
                tokenizer: Tokenizer::RegexSplit {
                    pattern: "(".to_owned(),
                },
                filters: Vec::new(),
            },
        ));
        broken.attributes[0].analyzer = Some("parts".to_owned());

        for (bad, named) in [(&unknown, "klingon"), (&broken, "parts")] {
            for error in [
                check_create(&db, bad, "plain", &|_| false).unwrap_err(),
                create(&db, bad, "plain", &|_| false).unwrap_err(),
            ] {
                assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
                assert!(error.to_string().contains(named), "{error}");
            }
            assert!(db.collection(&bad.name).is_err(), "nothing is created");
            let names: Vec<String> = definitions(&db)
                .unwrap()
                .into_iter()
                .map(|d| d.name)
                .collect();
            assert_eq!(names, ["good"]);
        }
    }

    /// Every built-in name but the first three was a free name before: such an index must be read,
    /// also for the sake of all the others, and keeps its own analyzer.
    #[test]
    fn an_older_custom_analyzer_keeps_a_name_that_became_a_builtin() {
        let later = crate::analyzer::BUILTIN_NAMES
            .iter()
            .filter(|name| !["english", "standard", "keyword"].contains(name));
        for &name in later {
            let mut old = def("FT.CREATE i ANALYZERS 1 own keyword 0 SCHEMA a TEXT ANALYZER own");
            old.analyzers[0].0 = name.to_owned();
            old.attributes[0].analyzer = Some(name.to_owned());
            let read = crate::index::decode("i", &crate::index::encode(&old));
            assert_eq!(read.as_ref(), Some(&old));
            let own = old.analyzers[0].1.clone();
            assert_eq!(old.analyzer_named(name).unwrap(), own);
            let options = old.field_options(&old.attributes[0]).unwrap();
            assert_eq!(options, TagOptions::analyzed(own).unwrap());
            // It can get a field, and no new index can take the name.
            let added = def("FT.CREATE i SCHEMA b TEXT").attributes;
            let altered = altered(&[old.clone()], "i", &added).unwrap();
            assert_eq!(altered.attributes.len(), 2);
            let db = Database::new(Config::default());
            let error = create(&db, &old, "plain", &|_| false).unwrap_err();
            assert!(error.to_string().contains("built-in"), "{error}");
        }
    }

    /// The same for a name whose built-in analyzer this database cannot run: the index does not need it.
    #[test]
    fn an_older_custom_analyzer_called_chinese_needs_no_dictionary() -> Result<()> {
        use crate::engine::{IndexField, Rations};

        let dir = std::env::temp_dir().join(format!("rations-own-chinese-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = |snapshot_dir| Config {
            features: Features::none(),
            log_enabled: true,
            snapshot_dir,
            snapshot_interval: None,
            ..Config::default()
        };
        let mut old = def("FT.CREATE i ANALYZERS 1 own keyword 0 SCHEMA a TEXT ANALYZER own");
        let db = Database::open(config(Some(dir.clone())))?;
        create(&db, &old, "plain", &|_| false)?;
        old.analyzers[0].0 = "chinese".to_owned();
        old.attributes[0].analyzer = Some("chinese".to_owned());
        let blob = encode(&old);
        db.collection(INDEXES)?.insert("i", &[(DEF, &blob)])?;
        check_logged(&db, "i", &[(DEF, blob)])?;
        check_analyzers(&db)?;
        let engine = Rations::over(db);
        engine.hash_set("k", &[("a", b"Two Words")])?;
        let db = engine.db();

        let mut bytes = Vec::new();
        db.snapshot_to(&mut bytes)?;
        let restored = Database::new(config(None));
        restored.restore_bytes(&bytes, &[])?;
        let replayed = Database::new(config(None));
        for entry in db.log_from(1).expect("buffered") {
            replayed.apply(&entry)?;
        }
        db.snapshot()?;
        drop(engine);
        let opened = Database::open(config(Some(dir.clone())))?;
        for db in [opened, restored, replayed] {
            let engine = Rations::over(db);
            let db = engine.db();
            let before = db.latest_lsn();
            engine.alter_index("i", &[IndexField::text("b")])?;
            let log = db.log_from(before + 1).expect("buffered");
            // What the alter announces needs no dictionary either.
            assert!(matches!(&log[0].op, LogOp::Put { fields, .. }
                if check_logged(db, "i", fields).is_ok() && fields.iter().any(|(f, _)| f == NEXT)));
            let now = &definitions(db)?[0];
            assert_eq!(now.attributes.len(), 2);
            assert_eq!(now.attributes[0].analyzer.as_deref(), Some("chinese"));
            assert_eq!(now.analyzers, old.analyzers);
            // Still the one term of `keyword`.
            let options = crate::engine::SearchOptions::new();
            for (query, total) in [("@a:Two\\ Words", 1), ("@a:two", 0)] {
                assert_eq!(engine.search("i", query, &options)?.total, total, "{query}");
            }
        }
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A database without the dictionary that an alter needs refuses it before it changes anything.
    #[cfg(feature = "chinese")]
    #[test]
    fn an_alter_is_announced_before_the_index_is_dropped() -> Result<()> {
        use crate::engine::{IndexDefinition, IndexField, Rations};

        let database = |features| {
            Database::new(Config {
                log_enabled: true,
                features,
                ..Config::default()
            })
        };
        let chinese = || IndexField::text("t").analyzer("chinese");
        // The second is only in the definition, not in the schema of the collection.
        for field in [chinese(), chinese().no_index()] {
            let master = Rations::over(database(Features::default()));
            master.create_index(&IndexDefinition::new("i").field(IndexField::text("a")))?;
            for n in 0..5 {
                master.hash_set(
                    &format!("k:{n}"),
                    &[("a", b"word"), ("t", "大学".as_bytes())],
                )?;
            }
            let before = master.db().latest_lsn();
            master.alter_index("i", std::slice::from_ref(&field))?;
            let log = master.db().log_from(1).expect("buffered");
            let (old, new) = log.split_at(usize::try_from(before).expect("small"));

            // Without the dictionary: refused at the first entry, with all there was.
            let without = database(Features::none());
            old.iter().try_for_each(|entry| without.apply(entry))?;
            let error = without.apply(&new[0]).unwrap_err();
            assert!(matches!(error, Error::MissingAnalyzer { .. }), "{error}");
            assert_eq!(count(&without, "i")?, 5);
            assert_eq!(definitions(&without)?[0].attributes.len(), 1);

            // With it, and the master gone after that entry: the index is as it was ...
            let with = database(Features::default());
            old.iter().try_for_each(|entry| with.apply(entry))?;
            let made_before = made(&with, "i");
            with.apply(&new[0])?;
            assert_eq!(count(&with, "i")?, 5);
            assert_eq!(definitions(&with)?[0].attributes.len(), 1);
            assert_eq!(made(&with, "i"), made_before);
            // ... its snapshot is still refused, as the drop may be next in the log ...
            let mut bytes = Vec::new();
            with.snapshot_to(&mut bytes)?;
            let error = database(Features::none())
                .restore_bytes(&bytes, &[])
                .unwrap_err();
            assert!(matches!(error, Error::MissingAnalyzer { .. }), "{error}");
            // ... and the same call does it all, and leaves no announcement.
            let engine = Rations::over(with);
            engine.alter_index("i", &[field])?;
            assert_eq!(count(engine.db(), "i")?, 5);
            assert_eq!(definitions(engine.db())?[0].attributes.len(), 2);
            let record = engine.db().collection(INDEXES)?.get("i").expect("defined");
            assert!(record.iter().all(|(name, _)| &**name != NEXT));
        }
        Ok(())
    }

    fn logged() -> Database {
        Database::new(Config {
            log_enabled: true,
            ..Config::default()
        })
    }

    /// An index `i` of 20 hashes, one of them with a time to live.
    fn twenty() -> Result<crate::engine::Rations> {
        use crate::engine::{IndexDefinition, IndexField, Rations};
        let engine = Rations::over(logged());
        engine.create_index(&IndexDefinition::new("i").field(IndexField::tag("a")))?;
        for n in 0..20 {
            let number = n.to_string();
            engine.hash_set(
                &format!("k:{n}"),
                &[("a", b"red"), ("n", number.as_bytes())],
            )?;
        }
        assert!(engine.expire("k:3", Duration::from_secs(3600)));
        Ok(engine)
    }

    /// The hashes of `i`, all found by its first field, and how many fields the index has. The
    /// definition and the collection agree about those.
    fn whole(db: &Database) -> Result<(Vec<(String, Fields)>, usize)> {
        let def = definitions(db)?.remove(0);
        let collection = db.collection("i")?;
        assert_eq!(collection.schema().len(), def.attributes.len());
        let red = Filter::eq("a", "red");
        assert_eq!(collection.query(&Query::new().filter(red))?.total, 20);
        assert!(collection.ttl("k:3").flatten().is_some());
        let mut records = Vec::new();
        for key in all_keys(&collection)? {
            let fields = collection.get(&key).expect("stored").into_iter();
            records.push((key, fields.map(|(n, v)| (n.as_bytes().into(), v)).collect()));
        }
        records.sort();
        Ok((records, def.attributes.len()))
    }

    #[test]
    fn an_alter_cut_off_at_any_entry_keeps_the_records() -> Result<()> {
        use crate::engine::{IndexField, Rations};
        let master = twenty()?;
        let (records, _) = whole(master.db())?;
        let before = master.db().latest_lsn();
        master.alter_index("i", &[IndexField::numeric("n")])?;
        let log = master.db().log_from(1).expect("buffered");
        let start = usize::try_from(before).expect("small");
        assert!(log.len() > start + 22);
        for cut in start..=log.len() {
            let replica = logged();
            log[..cut].iter().try_for_each(|e| replica.apply(e))?;
            // Also if it is stopped there and opened again, or feeds another pod.
            let mut bytes = Vec::new();
            replica.snapshot_to(&mut bytes)?;
            let copy = logged();
            copy.restore_bytes(&bytes, &log[..cut])?;
            for db in [replica, copy] {
                // From the drop on, the announcement before it changes nothing.
                let begun = cut > start + 1 && cut < log.len();
                assert_eq!(undo_unfinished_alters(&db), begun, "cut at {cut}");
                assert_eq!(is_announced(&db, "i"), cut == start + 1);
                let fields = if cut == log.len() { 2 } else { 1 };
                assert_eq!(whole(&db)?, (records.clone(), fields), "cut at {cut}");
                // It goes on like any other: a write, and the same alter again.
                let engine = Rations::over(db);
                let from = engine.db().latest_lsn();
                engine.hash_set("k:0", &[("n", b"0")])?;
                assert!(engine.db().latest_lsn() > from, "logged");
                if fields == 1 {
                    engine.alter_index("i", &[IndexField::numeric("n")])?;
                }
                assert_eq!(whole(engine.db())?, (records.clone(), 2), "cut at {cut}");
                assert!(!undo_unfinished_alters(engine.db()));
            }
        }
        Ok(())
    }

    /// Full syncs that begin and end anywhere in an alter, with the entries between the shards.
    #[test]
    fn a_snapshot_taken_during_an_alter_keeps_the_records() -> Result<()> {
        use crate::db::SnapshotPart;
        use crate::engine::IndexField;
        let master = twenty()?;
        let (records, _) = whole(master.db())?;
        let start = usize::try_from(master.db().latest_lsn()).expect("small");
        master.alter_index("i", &[IndexField::numeric("n")])?;
        let log = master.db().log_from(1).expect("buffered");
        // `source` has the first entries; it gets some more before each shard, up to `end`.
        for begin in start..=log.len() {
            for step in [0, 1, 7] {
                let source = Database::new(Config {
                    log_enabled: true,
                    shards_per_collection: std::num::NonZeroUsize::new(3).expect("3"),
                    ..Config::default()
                });
                let mut rest = log.iter();
                for entry in rest.by_ref().take(begin) {
                    source.apply(entry)?;
                }
                let mut next = source.snapshot_lsn() + 1;
                let (mut bytes, mut parts) = (Vec::new(), Vec::new());
                source.snapshot_between_shards(&mut bytes, |bytes, lsn| {
                    let mut entries = source.log_from(next).expect("buffered");
                    entries.retain(|entry| entry.lsn <= lsn);
                    next = next.max(lsn + 1);
                    parts.push(SnapshotPart::Bytes(std::mem::take(*bytes)));
                    parts.push(SnapshotPart::Entries(entries));
                    for entry in rest.by_ref().take(step) {
                        source.apply(entry).map_err(std::io::Error::other)?;
                    }
                    Ok(())
                })?;
                parts.push(SnapshotPart::Bytes(bytes));
                let replica = logged();
                let mut restored = replica.restore_with_entries(parts.into_iter().map(Ok))?;
                let end = source.latest_lsn();
                for entry in source.log_from(next).expect("buffered") {
                    replica.apply_restored(&mut restored, &entry)?;
                }
                replica.reset_log(end);
                // What it saves is numbered like the log it follows.
                assert_eq!(replica.snapshot_lsn(), source.snapshot_lsn());
                let mut saved = Vec::new();
                replica.snapshot_to(&mut saved)?;
                let again = logged();
                again.restore_bytes(&saved, &source.log_from(1).expect("buffered"))?;
                let done = end == log.len() as u64;
                for db in [replica, again] {
                    undo_unfinished_alters(&db);
                    let fields = if done { 2 } else { 1 };
                    let what = format!("from {begin} to {end} by {step}");
                    assert_eq!(whole(&db)?, (records.clone(), fields), "{what}");
                }
            }
        }
        Ok(())
    }

    /// The snapshot has the definition from after the alter, the log only a part of the alter.
    #[test]
    fn a_log_that_ends_before_its_snapshot_keeps_the_records() -> Result<()> {
        use crate::engine::IndexField;
        let master = twenty()?;
        let (records, _) = whole(master.db())?;
        let before = usize::try_from(master.db().latest_lsn()).expect("small");
        let mut bytes = Vec::new();
        let mut altered = false;
        master.db().snapshot_between_shards(&mut bytes, |_, _| {
            // The definitions come first.
            if !std::mem::replace(&mut altered, true) {
                let added = [IndexField::numeric("n")];
                master
                    .alter_index("i", &added)
                    .map_err(std::io::Error::other)?;
            }
            Ok(())
        })?;
        let log = master.db().log_from(1).expect("buffered");
        for cut in before + 2..=log.len() {
            let db = logged();
            db.restore_bytes(&bytes, &log[..cut])?;
            undo_unfinished_alters(&db);
            let (found, fields) = whole(&db)?;
            assert_eq!(found, records, "cut at {cut}");
            assert!(fields == 2 || cut < log.len());
        }
        Ok(())
    }

    /// While the master alters, snapshots of it and what it deletes are as if it had not begun.
    #[test]
    fn what_goes_during_an_alter_does_not_come_back() -> Result<()> {
        use crate::engine::IndexField;
        let master = twenty()?;
        let start = usize::try_from(master.db().latest_lsn()).expect("small");
        master.alter_index("i", &[IndexField::numeric("n")])?;
        let log = master.db().log_from(1).expect("buffered");
        let replica = logged();
        log[..log.len() - 1]
            .iter()
            .try_for_each(|e| replica.apply(e))?;
        // The master removes records that are due whenever that is.
        let op = LogOp::Delete {
            collection: "i".into(),
            key: "k:7".into(),
        };
        let lsn = log.len() as u64;
        replica.apply(&LogEntry { lsn, op })?;
        assert_eq!(replica.snapshot_lsn(), start as u64 + 1);
        assert!(undo_unfinished_alters(&replica));
        assert_eq!(replica.snapshot_lsn(), replica.latest_lsn());
        assert_eq!(count(&replica, "i")?, 19);
        assert!(!replica.collection("i")?.exists("k:7"));
        Ok(())
    }

    /// The log of a version that announces no such alter is applied as before, and that version, which
    /// drops the index at the drop, gets all of it from this log too.
    #[test]
    fn a_whole_alter_needs_no_announcement() -> Result<()> {
        use crate::engine::IndexField;
        let master = twenty()?;
        master.alter_index("i", &[IndexField::numeric("n")])?;
        let expected = whole(master.db())?;
        let mut log = master.db().log_from(1).expect("buffered");
        log.retain(|entry| match &entry.op {
            LogOp::Put { fields, .. } => fields.iter().all(|(field, _)| field != NEXT),
            _ => true,
        });
        let replica = logged();
        log.iter().try_for_each(|entry| replica.apply(entry))?;
        assert_eq!(whole(&replica)?, expected);
        assert!(!undo_unfinished_alters(&replica));
        assert_eq!(replica.snapshot_lsn(), replica.latest_lsn());
        Ok(())
    }

    /// Dropped on purpose, by the copy of slots that begins anew or by a caller, an index does not come
    /// back, whatever an alter had announced.
    #[test]
    fn what_is_dropped_after_an_alter_was_cut_off_stays_away() -> Result<()> {
        use crate::engine::IndexField;
        let master = twenty()?;
        let before = usize::try_from(master.db().latest_lsn()).expect("small");
        master.alter_index("i", &[IndexField::numeric("n")])?;
        let log = master.db().log_from(1).expect("buffered");
        // All of it goes, in the middle of the alter: the pod that did it, and one that follows it.
        let (pod, replica) = (logged(), logged());
        log[..before + 9].iter().try_for_each(|e| pod.apply(e))?;
        for name in pod.list_collections() {
            pod.drop_collection(&name)?;
        }
        let own = pod.log_from(1).expect("buffered");
        own.iter().try_for_each(|e| replica.apply(e))?;
        for db in [pod, replica] {
            assert_eq!(db.snapshot_lsn(), db.latest_lsn());
            assert!(!undo_unfinished_alters(&db));
            assert!(db.list_collections().is_empty());
        }
        // The next master had only the announcement, and drops the collection.
        let (next, replica) = (logged(), logged());
        log[..=before].iter().try_for_each(|e| next.apply(e))?;
        assert!(is_announced(&next, "i") && !undo_unfinished_alters(&next));
        withdraw_alter(&next, "i");
        next.drop_collection("i")?;
        let own = next.log_from(1).expect("buffered");
        own.iter().try_for_each(|e| replica.apply(e))?;
        assert_eq!(replica.snapshot_lsn(), replica.latest_lsn());
        assert!(!undo_unfinished_alters(&replica));
        assert!(replica.collection("i").is_err());
        Ok(())
    }

    /// `A` sorts before the definitions, so a snapshot can have its records from before an alter and
    /// its definition from after it.
    #[test]
    fn a_snapshot_alone_has_the_fields_of_its_definitions() -> Result<()> {
        use crate::engine::{IndexDefinition, IndexField, Rations};
        let master = Rations::over(logged());
        master.create_index(&IndexDefinition::new("A").field(IndexField::tag("a")))?;
        for n in 0..20 {
            let number = n.to_string();
            let fields = [("a", &b"red"[..]), ("n", number.as_bytes())];
            master.hash_set(&format!("k:{n}"), &fields)?;
        }
        assert!(master.expire("k:3", Duration::from_secs(3600)));
        let start = usize::try_from(master.db().latest_lsn()).expect("small");
        master.alter_index("A", &[IndexField::numeric("n")])?;
        let log = master.db().log_from(1).expect("buffered");

        // Every record, found by every field of the definition that the database has.
        let check = |db: &Database, what: &str| -> Result<()> {
            let fields = definitions(db)?.remove(0).attributes.len();
            let collection = db.collection("A")?;
            assert_eq!(collection.schema().len(), fields, "{what}");
            let mut filters = vec![(Filter::eq("a", "red"), 20)];
            if fields == 2 {
                filters.push((Filter::eq("n", "7"), 1));
            }
            for (filter, total) in filters {
                let found = collection.query(&Query::new().filter(filter))?;
                assert_eq!(found.total, total, "{what}");
            }
            assert!(collection.ttl("k:3").flatten().is_some(), "{what}");
            Ok(())
        };

        // The snapshot begins after `begin` entries and gets `step` more before each shard.
        for begin in start..=log.len() {
            for step in [0, 1, 7, log.len()] {
                let source = logged();
                let mut rest = log.iter();
                for entry in rest.by_ref().take(begin) {
                    source.apply(entry)?;
                }
                let mut bytes = Vec::new();
                source.snapshot_between_shards(&mut bytes, |_, _| {
                    for entry in rest.by_ref().take(step) {
                        source.apply(entry).map_err(std::io::Error::other)?;
                    }
                    Ok(())
                })?;
                let what = format!("from {begin} by {step}");

                let restored = logged();
                restored.restore_bytes(&bytes, &[])?;
                check(&restored, &what)?;

                // A replica that loaded it and leads before anything more came.
                let replica = logged();
                replica.restore_by_shard(bytes.as_slice())?;
                undo_unfinished_alters(&replica);
                check(&replica, &what)?;

                let dir = std::env::temp_dir().join(format!(
                    "rations-alone-{}-{begin}-{step}",
                    std::process::id()
                ));
                std::fs::create_dir_all(&dir)?;
                std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), &bytes)?;
                let config = Config {
                    log_enabled: true,
                    snapshot_dir: Some(dir.clone()),
                    snapshot_interval: None,
                    ..Config::default()
                };
                let opened = Database::open(config)?;
                let base = opened.recovered().expect("loaded").base_lsn;
                assert_eq!(opened.latest_lsn(), base, "nothing is logged: {what}");
                check(&opened, &what)?;
                // A pod that follows the log from there is none the worse for it.
                for entry in &log {
                    if entry.lsn > base {
                        opened.apply_resuming(entry)?;
                    }
                }
                undo_unfinished_alters(&opened);
                check(&opened, &what)?;
                assert_eq!(definitions(&opened)?[0].attributes.len(), 2, "{what}");
                drop(opened);
                std::fs::remove_dir_all(dir)?;
            }
        }
        Ok(())
    }

    /// The record that kept the alter from being accepted was in its shard before it was changed.
    #[test]
    fn a_record_that_does_not_fit_an_added_field_leaves_the_alter_not_done() -> Result<()> {
        use crate::engine::{IndexDefinition, IndexField, Rations};
        let config = Config {
            log_enabled: true,
            shards_per_collection: std::num::NonZeroUsize::MIN,
            ..Config::default()
        };
        let master = Rations::new(config.clone());
        master.create_index(&IndexDefinition::new("A").field(IndexField::tag("a")))?;
        master.hash_set("k:7", &[("a", &b"red"[..]), ("n", b"abc")])?;
        let mut bytes = Vec::new();
        let mut altered = false;
        master.db().snapshot_between_shards(&mut bytes, |_, _| {
            if !altered {
                altered = true;
                let change = || {
                    master.hash_set("k:7", &[("n", &b"7"[..])])?;
                    master.alter_index("A", &[IndexField::numeric("n")])
                };
                change().map_err(std::io::Error::other)?;
            }
            Ok(())
        })?;

        let fields = |db: &Database| -> Result<(usize, usize, Vec<u8>)> {
            let collection = db.collection("A")?;
            let n = collection.get("k:7").into_iter().flatten();
            let n = n.filter(|(name, _)| &**name == "n").map(|(_, v)| v);
            Ok((
                definitions(db)?[0].attributes.len(),
                collection.schema().len(),
                n.collect::<Vec<_>>().concat(),
            ))
        };
        let dir = std::env::temp_dir().join(format!("rations-unfit-{}", std::process::id()));
        // Only this snapshot: a database that closes writes one of its own.
        let alone = || -> std::io::Result<()> {
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir)?;
            std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), &bytes)
        };
        for log_enabled in [false, true] {
            alone()?;
            let opened = Database::open(Config {
                log_enabled,
                snapshot_dir: Some(dir.clone()),
                snapshot_interval: None,
                ..config.clone()
            })?;
            if log_enabled {
                // A log may still repair it.
                assert_eq!(fields(&opened)?, (2, 1, b"abc".to_vec()));
                assert!(undo_unfinished_alters(&opened));
            }
            assert_eq!(fields(&opened)?, (1, 1, b"abc".to_vec()));
            // The alter can be repeated.
            let engine = Rations::over(opened);
            engine.hash_set("k:7", &[("n", &b"7"[..])])?;
            engine.alter_index("A", &[IndexField::numeric("n")])?;
            assert_eq!(fields(engine.db())?, (2, 2, b"7".to_vec()));
        }
        // The log that follows the snapshot repairs it too.
        alone()?;
        let follower = Database::open(Config {
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..config.clone()
        })?;
        let base = follower.recovered().expect("loaded").base_lsn;
        for entry in master.db().log_from(base + 1).expect("buffered") {
            follower.apply_resuming(&entry)?;
        }
        assert!(!undo_unfinished_alters(&follower));
        assert_eq!(fields(&follower)?, (2, 2, b"7".to_vec()));
        drop(follower);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    /// The database that alters the index itself writes snapshots meanwhile.
    #[test]
    fn a_snapshot_of_the_master_during_its_alter_has_every_record() -> Result<()> {
        use crate::engine::IndexField;
        let master = twenty()?;
        for n in 0..3000 {
            master.hash_set(&format!("more:{n}"), &[("a", b"blue")])?;
        }
        let mut during = 0;
        for round in 0..50 {
            let done = std::sync::atomic::AtomicBool::new(false);
            std::thread::scope(|scope| -> Result<()> {
                let altering = scope.spawn(|| {
                    let field = IndexField::numeric(&format!("n{round}"));
                    let altered = master.alter_index("i", &[field]);
                    done.store(true, std::sync::atomic::Ordering::Release);
                    altered
                });
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    let db = master.db();
                    let begun = db.snapshot_lsn() < db.latest_lsn();
                    let mut bytes = Vec::new();
                    db.snapshot_to(&mut bytes)?;
                    let copy = logged();
                    copy.restore_bytes(&bytes, &[])?;
                    assert_eq!(count(&copy, "i")?, 3020);
                    during += usize::from(begun);
                }
                altering.join().expect("no panic")
            })?;
            assert_eq!(count(master.db(), "i")?, 3020);
            if during > 3 {
                return Ok(());
            }
        }
        panic!("no snapshot began during an alter");
    }

    /// The new fields do not fit: the index stays as it was, here and where the log is applied.
    #[test]
    fn an_alter_that_fails_leaves_the_index_to_everyone() -> Result<()> {
        use crate::engine::{IndexField, Rations};
        let config = || Config {
            log_enabled: true,
            max_field_names: 6,
            ..Config::default()
        };
        let master = Rations::over(Database::new(config()));
        let index = crate::engine::IndexDefinition::new("i").field(IndexField::tag("a"));
        master.create_index(&index)?;
        master.hash_set("k", &[("a", b"red")])?;
        let many: Vec<_> = (0..9).map(|n| IndexField::tag(&format!("f{n}"))).collect();
        assert!(master.alter_index("i", &many).is_err());
        master.hash_set("later", &[("a", b"red")])?;
        let replica = Database::new(config());
        let log = master.db().log_from(1).expect("buffered");
        assert!(log
            .iter()
            .any(|e| matches!(e.op, LogOp::DropCollection { .. })));
        log.iter().try_for_each(|e| replica.apply(e))?;
        for db in [master.db(), &replica] {
            assert!(!undo_unfinished_alters(db) && !is_announced(db, "i"));
            assert_eq!(
                (count(db, "i")?, definitions(db)?[0].attributes.len()),
                (2, 1)
            );
        }
        Ok(())
    }

    #[test]
    fn a_hand_built_definition_with_a_filter_of_other_fields_is_refused() {
        let db = Database::new(Config::default());
        let engine = crate::engine::Rations::new(Config::default());
        let field = crate::engine::IndexField::text("a")
            .languages(&[("en", "english"), ("es", "standard")]);
        let index = crate::engine::IndexDefinition::new("i").field(field);
        engine
            .create_index(&index.filter("@a.en != 'draft'"))
            .unwrap();
        let good = engine.definition("i").unwrap();
        create(&db, &good, "plain", &|_| false).unwrap();

        // Without languages the filter does not parse; without `en` it reads nothing.
        let mut plain = def("FT.CREATE plain SCHEMA a TEXT");
        plain.filter = good.filter.clone();
        let mut spanish = good.clone();
        spanish.name = "spanish".to_owned();
        spanish
            .attributes
            .retain(|a| a.language.as_deref() == Some("es"));
        for (bad, why) in [(&plain, "Failed to parse"), (&spanish, "`en`")] {
            for error in [
                check_create(&db, bad, "plain", &|_| false).unwrap_err(),
                create(&db, bad, "plain", &|_| false).unwrap_err(),
            ] {
                assert!(error.to_string().contains(why), "{error}");
            }
            assert!(db.collection(&bad.name).is_err(), "nothing is created");
            assert_eq!(definitions(&db).unwrap(), std::slice::from_ref(&good));
        }
    }
}
