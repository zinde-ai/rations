//! Hashes with named fields (`hash_set`, `hash_get`, `hash_remove`, `hash_increment`,
//! `hash_get_all`) and expiry, kept under the indexes.
//!
//! A hash whose key an index covers (by prefix, and its `filter` if it has one, T170) is a
//! record of that index's collection, one copy for each index (T171), so it is searchable as
//! soon as the write returns. A hash no index holds is kept in one plain collection, as a
//! single blob of its fields.
//!
//! ```
//! use std::sync::Arc;
//!
//! use rations::db::{Config, Database};
//! use rations::engine::{IndexDefinition, IndexField, Rations};
//! use rations::hash::Hashes;
//! use rations::schema::Schema;
//!
//! let shop = IndexDefinition::new("shop")
//!     .prefix("item:")
//!     .field(IndexField::tag("cat"))
//!     .field(IndexField::numeric("price"));
//! let other = Rations::new(Config::default());
//! other.create_index(&shop)?;
//! let def = other.definition("shop")?;
//!
//! let db = Database::new(Config::default());
//! let items = db.create_collection("shop", def.schema())?;
//! let hashes = Hashes::open(&db, "hashes", Arc::new(vec![(def, items.clone())]))?;
//!
//! assert_eq!(hashes.hash_set("item:1", &[("cat", &b"red"[..]), ("price", &b"10"[..])])?, 2);
//! assert_eq!(hashes.hash_get("item:1", "cat")?, Some(b"red".to_vec()));
//! assert_eq!(hashes.hash_increment("item:1", "price", 5)?, 15);
//! assert_eq!(hashes.hash_remove("item:1", &["cat"])?, 1);
//! assert_eq!(hashes.hash_get_all("item:1")?, vec![(b"price".to_vec(), b"15".to_vec())]);
//! assert!(items.exists("item:1")); // indexed as soon as `hash_set` returned
//! # let _ = Schema::new();
//! # Ok::<(), rations::Error>(())
//! ```

mod many;
pub mod number;

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use crate::collection::{Collection, RecordFields};
use crate::db::Database;
use crate::index::IndexDef;
use crate::query::filter::Filter;
use crate::query::Query;
use crate::schema::Schema;
use crate::{Error, Result};

pub use many::{HashSetManyReport, ManyOutcome};

/// The field of the plain collection's record that holds a hash's fields.
const HASH: &str = "hash";

/// A hash field: name and value, any bytes.
pub type Field = (Vec<u8>, Vec<u8>);
/// A hash's fields in insertion order.
pub type Fields = Vec<Field>;

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}

/// A hash's fields as `len name len value …` (little-endian `u32` lengths), in order.
pub fn encode<B: AsRef<[u8]>>(fields: &[(B, B)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, value) in fields {
        for part in [name.as_ref(), value.as_ref()] {
            out.extend_from_slice(&(part.len() as u32).to_le_bytes());
            out.extend_from_slice(part);
        }
    }
    out
}

/// One length-prefixed part from the start of `blob`, and the rest.
fn take_part(blob: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let (len, rest) = blob.split_first_chunk::<4>()?;
    let len = u32::from_le_bytes(*len) as usize;
    Some((rest.get(..len)?.to_vec(), &rest[len..]))
}

/// A hash's fields, or `None` if the value is not exactly a whole number of fields (damaged
/// by something other than this code): a damaged hash is reported, never quietly truncated.
pub fn decode(mut blob: &[u8]) -> Option<Fields> {
    let mut fields = Vec::new();
    while !blob.is_empty() {
        let (name, rest) = take_part(blob)?;
        let (value, rest) = take_part(rest)?;
        fields.push((name, value));
        blob = rest;
    }
    Some(fields)
}

/// The fields of the plain hash whose record is `record`, `None` if it is damaged.
fn decode_record(record: RecordFields) -> Option<Fields> {
    let blob = record
        .into_iter()
        .find(|(n, _)| &**n == HASH)
        .map(|(_, v)| v)
        .unwrap_or_default();
    decode(&blob)
}

/// Sets `pairs` in `fields` (the last of a repeated name wins) and returns how many were new.
fn merge<'a, B>(fields: &mut Vec<(B, B)>, pairs: &[(&'a str, &'a [u8])]) -> usize
where
    B: AsRef<[u8]> + From<&'a [u8]>,
{
    let mut added = 0;
    for &(name, value) in pairs {
        match fields
            .iter_mut()
            .find(|(n, _)| n.as_ref() == name.as_bytes())
        {
            Some((_, slot)) => *slot = value.into(),
            None => {
                fields.push((name.as_bytes().into(), value.into()));
                added += 1;
            }
        }
    }
    added
}

/// The fields of the plain hash `key` in `hashes`.
pub fn read_blob(hashes: &Collection, key: &str) -> Result<Fields> {
    let blob = hashes
        .get(key)
        .and_then(|fields| fields.into_iter().find(|(n, _)| &**n == HASH))
        .map(|(_, v)| v)
        .unwrap_or_default();
    decode(&blob).ok_or_else(|| invalid(format!("the stored hash '{key}' is damaged")))
}

/// Writes `fields` as the plain hash `key`, keeping a TTL if given; the log position of the
/// write.
pub fn store_plain(
    hashes: &Collection,
    key: &str,
    fields: &[Field],
    ttl: Option<Duration>,
) -> Result<Option<u64>> {
    let blob = encode(fields);
    match ttl {
        Some(ttl) => hashes.insert_with_ttl_lsn(key, &[(HASH, &blob)], ttl),
        None => hashes.insert_lsn(key, &[(HASH, &blob)]),
    }
}

/// Writes a hash as the record `key` of an index's collection, keeping a TTL if given; the
/// log position of the write.
pub fn store_indexed(
    collection: &Collection,
    key: &str,
    fields: &[Field],
    ttl: Option<Duration>,
) -> Result<Option<u64>> {
    let named: Vec<(&str, &[u8])> = fields
        .iter()
        .map(|(n, v)| {
            std::str::from_utf8(n)
                .map(|n| (n, v.as_slice()))
                .map_err(|_| invalid("indexed hashes need text field names"))
        })
        .collect::<Result<_>>()?;
    match ttl {
        Some(ttl) => collection.insert_with_ttl_lsn(key, &named, ttl),
        None => collection.insert_lsn(key, &named),
    }
}

/// The plain collection `name`, created if missing (only for writes).
pub fn open_plain(db: &Database, name: &str) -> Result<Collection> {
    db.collection(name).or_else(|_| {
        db.create_collection(name, Schema::new())
            .or_else(|_| db.collection(name))
    })
}

/// The hashes of a database: the indexes that hold them and the plain collection for the
/// rest.
#[derive(Debug)]
pub struct Hashes {
    plain: Option<Collection>,
    indexes: Arc<Vec<(IndexDef, Collection)>>,
    /// Serialises the read-modify-write calls (`hash_set`, `hash_remove`, `hash_increment`).
    write: Mutex<()>,
}

impl Hashes {
    /// Hashes over `indexes` (each with its collection) and the plain collection, if it
    /// exists: with none, a hash no index holds cannot be stored.
    pub fn new(plain: Option<Collection>, indexes: Arc<Vec<(IndexDef, Collection)>>) -> Hashes {
        Hashes {
            plain,
            indexes,
            write: Mutex::new(()),
        }
    }

    /// Hashes over `indexes`, with the plain collection `plain` of `db`, created if missing.
    pub fn open(
        db: &Database,
        plain: &str,
        indexes: Arc<Vec<(IndexDef, Collection)>>,
    ) -> Result<Hashes> {
        Ok(Hashes::new(Some(open_plain(db, plain)?), indexes))
    }

    /// The definitions of the indexes, by name.
    pub(crate) fn definitions(&self) -> impl Iterator<Item = &IndexDef> {
        self.indexes.iter().map(|(def, _)| def)
    }

    /// The indexes whose prefixes cover `key`, with their collections, by name. A hash that
    /// passes the indexes' filters (T170) has a copy in each of them (T171).
    pub fn covering<'a, 'k>(
        &'a self,
        key: &'k str,
    ) -> impl Iterator<Item = &'a (IndexDef, Collection)> + use<'a, 'k> {
        self.indexes.iter().filter(move |(def, _)| def.covers(key))
    }

    /// The plain hashes, when a hash under `key` can be in them: no index covers its key, or
    /// every index that does has a `filter`, which the hash may fail (T170). An index without
    /// a filter holds every hash it covers.
    pub fn plain_for_covered(&self, key: &str) -> Option<&Collection> {
        if self.covering(key).all(|(def, _)| def.filter.is_some()) {
            self.plain.as_ref()
        } else {
            None
        }
    }

    /// Where the hash under `key` is stored, if there is one: the first index (by name) that
    /// holds it, or the plain hashes (where the hash of a key no index covers, or that fails
    /// the `filter` of every index that does, lives).
    pub fn home(&self, key: &str) -> Option<&Collection> {
        self.covering(key)
            .map(|(_, collection)| collection)
            .find(|c| c.exists(key))
            .or_else(|| self.plain_for_covered(key).filter(|c| c.exists(key)))
    }

    /// Every collection that holds a copy of the hash `key`, also one that is
    /// [leaving](Collection::set_leaving): a write must reach them all, so the handles see it.
    pub fn holders(&self, key: &str) -> Vec<Collection> {
        self.stored_in(key).collect()
    }

    /// The collections of [`holders`](Self::holders), the first one the hash's home.
    fn stored_in<'a>(&'a self, key: &'a str) -> impl Iterator<Item = Collection> + 'a {
        self.covering(key)
            .map(|(_, c)| c)
            .chain(self.plain_for_covered(key))
            .map(Collection::with_leaving)
            .filter(move |c| c.exists(key))
    }

    /// The fields of the hash `key`, `None` if there is none.
    pub fn get(&self, key: &str) -> Result<Option<Fields>> {
        self.read(key, |c| c.get(key))
    }

    /// The stored fields of the hash `key`, also of one that is
    /// [leaving](Collection::set_leaving), which [`get`](Self::get) does not see. A call that
    /// writes the hash back reads it here: what it does not see, it would lose.
    fn get_stored(&self, key: &str) -> Result<Option<Fields>> {
        self.read(key, |c| c.with_leaving().get(key))
    }

    /// The fields of the hash `key` from the first collection where `get` finds its record.
    fn read(
        &self,
        key: &str,
        get: impl Fn(&Collection) -> Option<RecordFields>,
    ) -> Result<Option<Fields>> {
        if let Some(fields) = self.covering(key).find_map(|(_, c)| get(c)) {
            return Ok(Some(
                fields
                    .into_iter()
                    .map(|(name, value)| (name.as_bytes().to_vec(), value))
                    .collect(),
            ));
        }
        if let Some(fields) = self.plain_for_covered(key).and_then(get) {
            return decode_record(fields)
                .map(Some)
                .ok_or_else(|| invalid("the stored hash is damaged"));
        }
        Ok(None)
    }

    /// Deletes the hash under `key`, wherever it is stored: whether there was one, and the
    /// log position of the last delete.
    pub fn delete(&self, key: &str) -> (bool, Option<u64>) {
        let mut deleted = false;
        let mut lsn = None;
        for collection in self
            .covering(key)
            .map(|(_, c)| c)
            .chain(self.plain_for_covered(key))
        {
            let (gone, at) = collection.delete_lsn(key);
            deleted |= gone;
            lsn = lsn.max(at);
        }
        (deleted, lsn)
    }

    /// Stores a hash's fields (keeping its expiry); no fields deletes the key.
    /// Returns the log position of the last write.
    pub fn put(&self, key: &str, fields: &[Field]) -> Result<Option<u64>> {
        if fields.is_empty() {
            return Ok(self.delete(key).1);
        }
        let covering: Vec<&(IndexDef, Collection)> = self.covering(key).collect();
        if covering.is_empty() {
            let blob = encode(fields);
            return self.plain()?.set_fields_lsn(key, &[(HASH, &blob)]);
        }
        // The hash goes to every index that covers and admits it, one copy each (T171), and
        // to the plain hashes when none does (T170). It keeps its expiry wherever it was.
        let admitting: Vec<&(IndexDef, Collection)> = self
            .admitting(key, fields)?
            .into_iter()
            .map(|i| &self.indexes[i])
            .collect();
        let ttl = self
            .stored_in(key)
            .next()
            .and_then(|c| c.ttl(key))
            .flatten();
        let mut lsn: Option<u64> = None;
        let plain = self.plain_for_covered(key);
        if admitting.is_empty() {
            let hashes = self.plain()?;
            lsn = if hashes.with_leaving().exists(key) {
                hashes.set_fields_lsn(key, &[(HASH, &encode(fields))])?
            } else {
                store_plain(hashes, key, fields, ttl)?
            };
        }
        for (_, collection) in &admitting {
            lsn = lsn.max(store_indexed(collection, key, fields, ttl)?);
        }
        // Then the copies the hash no longer belongs in.
        let stale = covering
            .iter()
            .filter(|(def, _)| !admitting.iter().any(|(d, _)| d.name == def.name))
            .map(|(_, c)| c)
            .chain(plain.filter(|_| !admitting.is_empty()));
        for collection in stale {
            lsn = lsn.max(collection.delete_lsn(key).1);
        }
        Ok(lsn)
    }

    /// The numbers of the indexes that cover and admit the hash `key` with `fields`; fails if
    /// one of them cannot hold the fields.
    fn admitting<B: AsRef<[u8]>>(&self, key: &str, fields: &[(B, B)]) -> Result<Vec<usize>> {
        let admitting: Vec<usize> = (0..self.indexes.len())
            .filter(|&i| self.indexes[i].0.admits_fields(key, fields))
            .collect();
        for &i in &admitting {
            self.indexes[i].0.check(key, fields)?;
        }
        Ok(admitting)
    }

    /// The collection of index number `place`, or for the number of indexes the plain one.
    fn collection_at(&self, place: usize) -> Result<&Collection> {
        match self.indexes.get(place) {
            Some((_, collection)) => Ok(collection),
            None => self.plain(),
        }
    }

    fn plain(&self) -> Result<&Collection> {
        self.plain
            .as_ref()
            .ok_or_else(|| invalid("the hash collection is missing"))
    }

    /// Sets the fields (the last of a repeated name wins) and returns how many were
    /// new.
    pub fn hash_set(&self, key: &str, pairs: &[(&str, &[u8])]) -> Result<usize> {
        let _write = self.write.lock();
        Ok(self.set_locked(key, pairs)?.0)
    }

    /// [`hash_set`](Self::hash_set) with the write lock held: how many fields were new, and the
    /// log position of the last write.
    fn set_locked(&self, key: &str, pairs: &[(&str, &[u8])]) -> Result<(usize, Option<u64>)> {
        let mut fields = self.get_stored(key)?.unwrap_or_default();
        let added = merge(&mut fields, pairs);
        let lsn = self.put(key, &fields)?;
        Ok((added, lsn))
    }

    /// The value of `field`, `None` if the hash or the field is missing.
    pub fn hash_get(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .get(key)?
            .and_then(|fields| fields.into_iter().find(|(n, _)| n == field.as_bytes()))
            .map(|(_, v)| v))
    }

    /// Every field in insertion order (none for a missing hash).
    pub fn hash_get_all(&self, key: &str) -> Result<Fields> {
        Ok(self.get(key)?.unwrap_or_default())
    }

    /// Removes the fields and returns how many existed; a hash left with none is
    /// deleted.
    pub fn hash_remove(&self, key: &str, names: &[&str]) -> Result<usize> {
        let _write = self.write.lock();
        let Some(mut fields) = self.get_stored(key)? else {
            return Ok(0);
        };
        let before = fields.len();
        fields.retain(|(n, _)| !names.iter().any(|name| n == name.as_bytes()));
        let removed = before - fields.len();
        if removed > 0 {
            self.put(key, &fields)?;
        }
        Ok(removed)
    }

    /// Adds `by` to the integer in `field` (0 if missing) and returns the result.
    pub fn hash_increment(&self, key: &str, field: &str, by: i64) -> Result<i64> {
        let _write = self.write.lock();
        let mut fields = self.get_stored(key)?.unwrap_or_default();
        let at = fields.iter().position(|(n, _)| n == field.as_bytes());
        let current = match at {
            Some(at) => std::str::from_utf8(&fields[at].1)
                .ok()
                .and_then(|t| t.parse::<i64>().ok())
                .ok_or_else(|| invalid("hash value is not an integer"))?,
            None => 0,
        };
        let next = current
            .checked_add(by)
            .ok_or_else(|| invalid("increment or decrement would overflow"))?;
        let text = next.to_string().into_bytes();
        match at {
            Some(at) => fields[at].1 = text,
            None => fields.push((field.as_bytes().to_vec(), text)),
        }
        self.put(key, &fields)?;
        Ok(next)
    }

    /// Sets `field` only if it does not exist; whether it was set.
    pub fn hash_set_if_absent(&self, key: &str, field: &str, value: &[u8]) -> Result<bool> {
        let _write = self.write.lock();
        let mut fields = self.get_stored(key)?.unwrap_or_default();
        if fields.iter().any(|(n, _)| n == field.as_bytes()) {
            return Ok(false);
        }
        fields.push((field.as_bytes().to_vec(), value.to_vec()));
        self.put(key, &fields)?;
        Ok(true)
    }

    /// The values of `names`, `None` for a missing hash or field.
    pub fn hash_get_many(&self, key: &str, names: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        let fields = self.get(key)?.unwrap_or_default();
        Ok(names
            .iter()
            .map(|name| {
                fields
                    .iter()
                    .find(|(n, _)| n == name.as_bytes())
                    .map(|(_, v)| v.clone())
            })
            .collect())
    }

    /// Whether `field` exists in the hash.
    pub fn hash_has(&self, key: &str, field: &str) -> Result<bool> {
        Ok(self
            .get(key)?
            .is_some_and(|f| f.iter().any(|(n, _)| n == field.as_bytes())))
    }

    /// The number of fields.
    pub fn hash_len(&self, key: &str) -> Result<usize> {
        Ok(self.get(key)?.map_or(0, |f| f.len()))
    }

    /// The field names in insertion order.
    pub fn hash_field_names(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        Ok(self
            .get(key)?
            .unwrap_or_default()
            .into_iter()
            .map(|(n, _)| n)
            .collect())
    }

    /// The values in insertion order.
    pub fn hash_field_values(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        Ok(self
            .get(key)?
            .unwrap_or_default()
            .into_iter()
            .map(|(_, v)| v)
            .collect())
    }

    /// The length of a field's value (0 when missing).
    pub fn hash_field_len(&self, key: &str, field: &str) -> Result<usize> {
        Ok(self.hash_get(key, field)?.map_or(0, |v| v.len()))
    }

    /// Adds `by` to the float in `field` (0 if missing); the new value as
    /// text.
    pub fn hash_increment_float(&self, key: &str, field: &str, by: f64) -> Result<String> {
        if !by.is_finite() {
            return Err(invalid("value is NaN or Infinity"));
        }
        let _write = self.write.lock();
        let mut fields = self.get_stored(key)?.unwrap_or_default();
        let at = fields.iter().position(|(n, _)| n == field.as_bytes());
        let current = match at {
            Some(at) => number::parse_float(&fields[at].1)
                .ok_or_else(|| invalid("hash value is not a float"))?,
            None => 0.0,
        };
        let next = current + by;
        if !next.is_finite() {
            return Err(invalid("increment would produce NaN or Infinity"));
        }
        // The text is also the canonical form of an indexed NUMERIC field, so the reply is
        // what the field then holds.
        let text = number::float_text(next);
        match at {
            Some(at) => fields[at].1 = text.clone().into_bytes(),
            None => fields.push((field.as_bytes().to_vec(), text.clone().into_bytes())),
        }
        self.put(key, &fields)?;
        Ok(text)
    }

    /// Random fields: without a `count`, one field (none for a missing hash); a positive count
    /// gives distinct fields, at most all of them; a negative count gives exactly that many,
    /// drawn independently. A count beyond a million fields is refused, so one call cannot build
    /// a reply of billions of fields.
    pub fn hash_random_fields(&self, key: &str, count: Option<i64>) -> Result<Fields> {
        const MAX_RANDOM_FIELDS: i64 = 1_000_000;
        let mut rng = number::Rng::new();
        let mut fields = self.get(key)?.unwrap_or_default();
        let Some(count) = count else {
            if fields.is_empty() {
                return Ok(Vec::new());
            }
            let at = rng.below(fields.len());
            return Ok(vec![fields.swap_remove(at)]);
        };
        if count == i64::MIN {
            return Err(invalid(
                "value is out of range, value must between -9223372036854775807 and 9223372036854775807",
            ));
        }
        if fields.is_empty() || count == 0 {
            return Ok(Vec::new());
        }
        if count < -MAX_RANDOM_FIELDS {
            return Err(invalid("value is out of range"));
        }
        Ok(number::random_picks(&mut rng, fields.len(), count)
            .into_iter()
            .map(|i| fields[i].clone())
            .collect())
    }

    /// Every field whose name matches the glob `pattern` (all when `None`), in
    /// insertion order. One call returns them all (owner decision, `docs/DECISIONS.md`).
    pub fn hash_fields_matching(&self, key: &str, pattern: Option<&[u8]>) -> Result<Fields> {
        Ok(self
            .get(key)?
            .unwrap_or_default()
            .into_iter()
            .filter(|(name, _)| pattern.is_none_or(|p| p == b"*" || number::glob(p, name)))
            .collect())
    }

    /// Whether the hash exists.
    pub fn exists(&self, key: &str) -> bool {
        self.home(key).is_some()
    }

    /// Removes the expiry of the hash; whether there was one.
    pub fn persist(&self, key: &str) -> bool {
        let mut had = false;
        for collection in self.holders(key) {
            had |= collection.persist_lsn(key).0;
        }
        had
    }

    /// The hash is deleted at `at` (in every copy); whether there is one.
    pub fn expire_at(&self, key: &str, at: std::time::SystemTime) -> bool {
        let holders = self.holders(key);
        for collection in &holders {
            collection.expire_at(key, at);
        }
        !holders.is_empty()
    }

    /// The keys of the hashes that match the glob `pattern`, sorted, each once.
    pub fn list_keys(&self, pattern: &[u8]) -> Result<Vec<String>> {
        let mut found = std::collections::BTreeSet::new();
        let collections = self
            .indexes
            .iter()
            .map(|(_, c)| c)
            .chain(self.plain.as_ref());
        for collection in collections {
            let rows = collection
                .query(&Query::new().filter(Filter::All).keys_only())?
                .rows;
            for row in rows {
                if number::glob(pattern, row.key.as_bytes()) {
                    found.insert(row.key.to_string());
                }
            }
        }
        Ok(found.into_iter().collect())
    }

    /// The hash is deleted `ttl` from now (in every copy); whether there is one.
    pub fn expire(&self, key: &str, ttl: Duration) -> bool {
        let holders = self.holders(key);
        for collection in &holders {
            collection.expire(key, ttl);
        }
        !holders.is_empty()
    }

    /// The time left, `None` if the hash is missing or does not expire.
    pub fn ttl(&self, key: &str) -> Option<Duration> {
        self.home(key).and_then(|c| c.ttl(key)).flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Config;
    use crate::index::parse_create;

    fn words(line: &str) -> Vec<Vec<u8>> {
        line.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    fn setup() -> (Hashes, Collection, Collection) {
        let db = Database::new(Config::default());
        let def = parse_create(&words(
            "FT.CREATE shop ON HASH PREFIX 1 item: SCHEMA cat TAG price NUMERIC",
        ))
        .unwrap();
        let items = db.create_collection("shop", def.schema()).unwrap();
        let hashes = Hashes::open(&db, "plain", Arc::new(vec![(def, items.clone())])).unwrap();
        let plain = db.collection("plain").unwrap();
        (hashes, items, plain)
    }

    #[test]
    fn encoding_round_trips_and_a_damaged_blob_is_refused() {
        let fields = vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), Vec::new())];
        assert_eq!(decode(&encode(&fields)), Some(fields));
        assert_eq!(decode(&[1, 0, 0, 0]), None);
    }

    #[test]
    fn a_hash_goes_to_the_index_that_covers_it_else_to_the_plain_collection() {
        let (hashes, items, plain) = setup();
        hashes.hash_set("item:1", &[("cat", b"red")]).unwrap();
        hashes.hash_set("other", &[("x", b"1")]).unwrap();
        assert!(items.exists("item:1") && !plain.exists("item:1"));
        assert!(plain.exists("other") && !items.exists("other"));
        assert_eq!(
            hashes
                .hash_set("other", &[("x", b"2"), ("y", b"3")])
                .unwrap(),
            1
        );
        assert_eq!(hashes.hash_get("other", "x").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn hincrby_counts_from_zero_and_refuses_text_and_overflow() {
        let (hashes, _, _) = setup();
        assert_eq!(hashes.hash_increment("h", "n", 3).unwrap(), 3);
        assert_eq!(hashes.hash_increment("h", "n", -5).unwrap(), -2);
        hashes.hash_set("h", &[("t", b"abc")]).unwrap();
        assert!(hashes.hash_increment("h", "t", 1).is_err());
        hashes
            .hash_set("h", &[("big", i64::MAX.to_string().as_bytes())])
            .unwrap();
        assert!(hashes.hash_increment("h", "big", 1).is_err());
    }

    #[test]
    fn deleting_the_last_field_deletes_the_hash_and_expiry_reaches_every_copy() {
        let (hashes, items, _) = setup();
        hashes.hash_set("item:1", &[("cat", b"red")]).unwrap();
        assert!(hashes.expire("item:1", Duration::from_secs(60)));
        assert!(hashes.ttl("item:1").is_some());
        // A write keeps the expiry.
        hashes.hash_set("item:1", &[("price", b"3")]).unwrap();
        assert!(hashes.ttl("item:1").is_some());
        assert_eq!(
            hashes
                .hash_remove("item:1", &["cat", "price", "nope"])
                .unwrap(),
            2
        );
        assert!(!items.exists("item:1"));
        assert!(!hashes.expire("item:1", Duration::from_secs(1)));
    }

    #[test]
    fn the_other_hash_commands_follow_the_spec() {
        let (hashes, items, _) = setup();
        assert!(hashes.hash_set_if_absent("h", "a", b"1").unwrap());
        assert!(!hashes.hash_set_if_absent("h", "a", b"2").unwrap());
        hashes.hash_set("h", &[("b", b"x"), ("c", b"yz")]).unwrap();
        assert_eq!(
            hashes.hash_get_many("h", &["a", "nope", "b"]).unwrap(),
            [Some(b"1".to_vec()), None, Some(b"x".to_vec())]
        );
        assert!(hashes.hash_has("h", "c").unwrap() && !hashes.hash_has("h", "z").unwrap());
        assert_eq!(hashes.hash_len("h").unwrap(), 3);
        assert_eq!(
            hashes.hash_field_names("h").unwrap(),
            [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(
            hashes.hash_field_values("h").unwrap(),
            [b"1".to_vec(), b"x".to_vec(), b"yz".to_vec()]
        );
        assert_eq!(hashes.hash_field_len("h", "c").unwrap(), 2);
        assert_eq!(hashes.hash_increment_float("h", "f", 1.5).unwrap(), "1.5");
        assert_eq!(hashes.hash_increment_float("h", "f", 1.0).unwrap(), "2.5");
        assert!(hashes.hash_increment_float("h", "b", 1.0).is_err());
        assert!(hashes.hash_increment_float("h", "f", f64::NAN).is_err());
        // HRANDFIELD: one, distinct up to all, repeated for a negative count.
        assert_eq!(hashes.hash_random_fields("h", None).unwrap().len(), 1);
        assert_eq!(hashes.hash_random_fields("h", Some(2)).unwrap().len(), 2);
        assert_eq!(hashes.hash_random_fields("h", Some(10)).unwrap().len(), 4);
        assert_eq!(hashes.hash_random_fields("h", Some(-7)).unwrap().len(), 7);
        assert!(hashes
            .hash_random_fields("missing", Some(3))
            .unwrap()
            .is_empty());
        // HSCAN with a glob.
        let matched = hashes.hash_fields_matching("h", Some(b"[ab]")).unwrap();
        assert_eq!(matched.len(), 2);
        // Keys, existence and expiry.
        hashes.hash_set("item:1", &[("cat", b"red")]).unwrap();
        assert_eq!(hashes.list_keys(b"*").unwrap(), ["h", "item:1"]);
        assert_eq!(hashes.list_keys(b"item:*").unwrap(), ["item:1"]);
        assert!(hashes.exists("h") && !hashes.exists("nope"));
        assert!(hashes.expire("item:1", Duration::from_secs(60)));
        assert!(hashes.persist("item:1"));
        assert!(!hashes.persist("item:1"));
        let later = std::time::SystemTime::now() + Duration::from_secs(100);
        assert!(hashes.expire_at("item:1", later));
        assert!(hashes.ttl("item:1").is_some());
        assert!(items.exists("item:1"));
    }

    #[test]
    fn a_numeric_field_must_hold_a_number() {
        let (hashes, items, _) = setup();
        assert!(hashes.hash_set("item:1", &[("price", b"cheap")]).is_err());
        assert!(!items.exists("item:1"));
    }
}
