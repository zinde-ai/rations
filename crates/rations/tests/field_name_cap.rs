//! The per-database cap on distinct field names.

use std::num::NonZeroUsize;

use rations::db::{Config, Database};
use rations::schema::{Schema, DEFAULT_MAX_FIELD_NAMES};
use rations::Error;

fn database(max_field_names: usize) -> Database {
    Database::new(Config {
        shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
        max_field_names,
        ..Config::default()
    })
}

#[test]
fn default_config_caps_at_65536() {
    assert_eq!(Config::default().max_field_names, 65_536);
    assert_eq!(DEFAULT_MAX_FIELD_NAMES, 65_536);
}

#[test]
fn default_cap_is_enforced() -> rations::Result<()> {
    let db = Database::new(Config::default());
    let items = db.create_collection("items", Schema::new())?;
    // One record per 256 new names, so the test stays fast.
    let names: Vec<String> = (0..DEFAULT_MAX_FIELD_NAMES)
        .map(|i| format!("evt_{i}"))
        .collect();
    for (n, chunk) in names.chunks(256).enumerate() {
        let fields: Vec<(&str, &[u8])> = chunk.iter().map(|f| (f.as_str(), &b"1"[..])).collect();
        items.insert(&format!("k{n}"), &fields)?;
    }
    assert!(matches!(
        items.set_fields("k0", &[("evt_new", b"1")]),
        Err(Error::TooManyFields(name)) if name == "evt_new"
    ));
    items.set_fields("k0", &[("evt_65535", b"2")])?;
    assert_eq!(items.len(), DEFAULT_MAX_FIELD_NAMES / 256);
    Ok(())
}

#[test]
fn cap_is_shared_by_collections_and_survives_drop() -> rations::Result<()> {
    let db = database(3);
    let a = db.create_collection("a", Schema::new().text("color"))?;
    a.insert("k", &[("color", b"red"), ("note", b"x")])?;
    db.drop_collection("a")?;

    // "color" and "note" are still counted after the drop: one name left.
    let b = db.create_collection("b", Schema::new().numeric("note"))?;
    b.insert("k", &[("note", b"1"), ("color", b"blue"), ("third", b"t")])?;
    assert!(matches!(
        b.insert("j", &[("fourth", b"x")]),
        Err(Error::TooManyFields(name)) if name == "fourth"
    ));
    assert!(!b.exists("j"));
    assert_eq!(b.len(), 1);
    // Known names keep working at the cap.
    b.set_fields("k", &[("third", b"u")])?;
    db.create_collection("c", Schema::new().text("third").text("color"))?;
    Ok(())
}

#[test]
fn rejected_schema_registers_and_interns_nothing() -> rations::Result<()> {
    let db = database(2);
    db.create_collection("a", Schema::new().text("x"))?;
    assert!(matches!(
        db.create_collection("b", Schema::new().text("x").text("y").numeric("z")),
        Err(Error::TooManyFields(name)) if name == "z"
    ));
    assert_eq!(db.list_collections(), vec!["a"]);
    // "y" was not interned by the rejected schema, so it still fits.
    let b = db.create_collection("b", Schema::new().numeric("y"))?;
    b.insert("k", &[("x", b"x"), ("y", b"1")])?;
    assert!(matches!(
        b.insert("k", &[("z", b"z")]),
        Err(Error::TooManyFields(name)) if name == "z"
    ));
    assert_eq!(b.get("k").map(|f| f.len()), Some(2));
    Ok(())
}
