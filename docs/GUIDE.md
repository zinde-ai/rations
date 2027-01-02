# Rations guide

Rations is an in-memory search and aggregation engine, shipped as a Rust library and a Go
library (and a gRPC server, with a network client for Rust and for Go: see
[Using a cluster](#using-a-cluster)). You write hashes, define indexes over them, and query with a
query string plus typed options. This page shows the usage in Rust and Go. `FEATURES.md` lists
every supported operation, query feature and option with its notes.
The Rust examples below are compiled and run as tests (`cargo test --doc`).

## Quick start

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::query::Order;

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::text("title"))
    .field(IndexField::tag("cat"))
    .field(IndexField::numeric("price").sortable()))?;
engine.hash_set("item:1", &[("title", &b"red shoes"[..]), ("cat", b"shoes"), ("price", b"30")])?;
engine.hash_set("item:2", &[("title", &b"blue shoes"[..]), ("cat", b"shoes"), ("price", b"20")])?;

let options = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 10);
let found = engine.search("shop", "@cat:{shoes}", &options)?;
assert_eq!(found.total, 2);
assert_eq!(found.documents[0].key, "item:2");
# Ok::<(), rations::Error>(())
```

The same in Go (`go/`, built with `make go-build` as `go/README.md` shows):

```go
e := rations.New()
defer e.Close()
e.CreateIndex(rations.IndexDefinition{
    Name:     "shop",
    Prefixes: []string{"item:"},
    Fields: []rations.IndexField{
        {Name: "title", Type: rations.TextField},
        {Name: "cat", Type: rations.TagField},
        {Name: "price", Type: rations.NumericField, Sortable: true},
    },
})
e.HashSet("item:1", rations.Field{Name: "title", Value: []byte("red shoes")})
sortBy := rations.Asc("price")
found, _ := e.Search("shop", "@cat:{shoes}", &rations.SearchOptions{
    SortBy: &sortBy,
    Limit:  &rations.Limit{Offset: 0, Count: 10},
})
```

The options are typed in both languages. In Rust you build `SearchOptions` with methods
(`sort_by`, `limit`), in Go you fill the fields of `SearchOptions` (`SortBy`, `Limit`).

## Hashes

A hash is a key with named fields. `hash_set`, `hash_get`, `hash_get_all`, `hash_remove`,
`hash_increment`, `delete`, `expire` and `ttl` are the Rust methods. In Go they are `HashSet`,
`HashGet`, `HashGetAll`, `HashRemove`, `HashIncrement`, `Delete`, `Expire` and `TTL`. A hash whose
key starts with a `prefix` of an index is part of that index as soon as `hash_set` returns. A value
that is not a number is refused when the index has a `numeric` field for it.

```rust
use std::time::Duration;
use rations::db::Config;
use rations::engine::Rations;

let engine = Rations::new(Config::default());
assert_eq!(engine.hash_set("user:1", &[("name", &b"Ada"[..]), ("visits", b"1")])?, 2);
assert_eq!(engine.hash_increment("user:1", "visits", 4)?, 5);
assert_eq!(engine.hash_get("user:1", "name")?, Some(b"Ada".to_vec()));
assert_eq!(engine.hash_remove("user:1", &["name"])?, 1);
assert!(engine.expire("user:1", Duration::from_secs(60)));
assert!(engine.ttl("user:1").is_some());
assert!(engine.delete("user:1"));
# Ok::<(), rations::Error>(())
```

A hash is flat: there is no nested document or array type. To store a nested document, give each
leaf its own field name (`user_name`, `address_city`) and write a list as the comma-separated value
of a `tag` field (`colors` = `red,blue`), so each part can be filtered. Keep the same names in the
index definition.

`hash_set_many` writes many hashes in one call. An entry that `hash_set` would refuse is left out and
listed in `rejected`, and the others are written:

```rust
use rations::db::Config;
use rations::engine::Rations;

let engine = Rations::new(Config::default());
let report = engine.hash_set_many(&[
    ("user:1", &[("name", b"Ada"), ("visits", b"1")]),
    ("user:2", &[("name", b"Bob")]),
])?;
assert_eq!((report.written, report.new_fields), (2, 3));
assert!(report.rejected.is_empty());
# Ok::<(), rations::Error>(())
```

The same in Go:

```go
report, err := e.HashSetMany([]rations.HashEntry{
    {Key: "user:1", Fields: []rations.Field{{Name: "name", Value: []byte("Ada")}}},
    {Key: "user:2", Fields: []rations.Field{{Name: "name", Value: []byte("Bob")}}},
})
if err != nil {
    return err
}
for _, r := range report.Rejected {
    fmt.Println(r.Key, "was not saved:", r.Reason)
}
```

## Indexes

`create_index` takes an `IndexDefinition`. `prefix` picks the hashes, `filter` keeps only those for
which an expression is true, and `default_score` sets the number that scores are multiplied by.
`field` adds a field: `IndexField::text` (words, with `weight` and an [analyzer](#analyzers) or
[languages](#one-field-in-several-languages)), `IndexField::tag`
(with `separator` and `case_sensitive`) or `IndexField::numeric`. A field can have another name in
queries (`alias`), be stored and not indexed (`no_index`), or sort without regard to case
(`sortable`). Hashes that exist when an index is created move into it. When the index is dropped
they become plain hashes again, or are deleted with `delete_docs`. Several indexes may cover the same
hashes, and each keeps its own copy of them; `priority` says which one answers a
[search by key prefix](#search-by-key-prefix).

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations};

let engine = Rations::new(Config::default());
engine.hash_set("item:1", &[("cat", &b"red"[..]), ("price", b"5")])?;
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .filter("@price > 1")
    .field(IndexField::tag("cat"))
    .field(IndexField::numeric("price")))?;
assert_eq!(engine.list_indexes()?, ["shop"]);

// Add a field later: existing hashes are indexed under it.
engine.alter_index("shop", &[IndexField::text("note")])?;
engine.drop_index("shop", false)?;
assert_eq!(engine.hash_get("item:1", "cat")?, Some(b"red".to_vec()));
# Ok::<(), rations::Error>(())
```

### Analyzers

The analyzer of a text field decides which terms a value is found by. The built-in ones are:

| Analyzer | `Running Shoes` is found by |
|---|---|
| `english` (the default) | its words in any case and their other forms: `running`, `runs`, `shoe` |
| another language | for texts in it: with `spanish`, `zapato` finds `¿Zapatos?` |
| `chinese` | for Chinese texts, which have no spaces: `大学` and `清华大学` find `我来到北京清华大学` |
| `japanese` | for Japanese texts, by the base form of each word: `食べる` finds `寿司を食べました` |
| `korean` | for Korean texts, without particles and endings: `학교` finds `학교에서` |
| `standard` | its words in any case without stems: `running`, `shoes` |
| `keyword` | the whole value with its case: `Running\ Shoes` |

With `english` and `standard`, `cafe` finds `café` and `café` finds `cafe`. Highlights show the spelling
in the stored text.

The other languages are:

- `spanish`
- `german`
- `french`
- `italian`
- `portuguese`
- `russian`
- `turkish`
- `arabic`
- `danish`
- `dutch`
- `finnish`
- `hungarian`
- `norwegian`
- `romanian`
- `swedish`
- `tamil`

If all the texts of an index are in one language, name it once, as the `language` of the index. Every text field
without an analyzer of its own then has the analyzer of that name, also one that you add later:

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("tienda")
    .prefix("item:")
    .language("spanish")
    .field(IndexField::text("title"))
    .field(IndexField::text("code").analyzer("keyword")))?; // keeps its own
engine.hash_set("item:1", &[("title", &b"zapatos rojos"[..])])?;
assert_eq!(engine.search("tienda", "zapato", &SearchOptions::new())?.total, 1);
# Ok::<(), rations::Error>(())
```

In Go it is `Language: "spanish"` in the `IndexDefinition`. `chinese`, `japanese` and `korean` work too; `standard`,
`keyword` and your own analyzers are no languages. A field with `no_stem` stays `standard`. The language of an index
cannot be changed later. On a cluster, use another language than `english` only once every pod runs a version that
has this option: an older pod cannot read such an index.

Each language drops its own stopwords, such as `the` in English and `el` in Spanish; `standard` drops the
English ones. In English a word under 4 bytes has no stem, so `run` does not find `Running Shoes`; in
`spanish` a word needs 3 letters, so `mes` finds `meses`, and in the others 2: with `turkish`, `ev` finds
`evler`. In all of them, `english` and `standard` too, quotation marks, dashes, `…`, `?` and no-break spaces are
no part of a word: `shoes` finds `shoes?`, `“shoes”` and `red—shoes`. Some languages have rules of their own:

- `french` and `italian` cut off an article with an apostrophe: `homme` finds `l'homme`.
- `turkish` knows that `ı` is the small `I` and `i` the small `İ`: `ısparta` finds `Isparta`, and
  `isparta` does not. An apostrophe ends the word: `ankara` finds `Ankara'da`.
- `romanian` finds a word with `ș` and `ț` also where they are written `ş` and `ţ`, by its stem.

Inside a word of a query string a plain `'` must be escaped (`Ankara\'da`) or stand in quotes
(`"Ankara'da"`), or the search fails; `’` can stay as it is.
In [`text`](#filters-and-text-without-a-query-string) both can.

`chinese` cuts a text into words with a dictionary, which adds about 3 megabytes to a program and
takes about 16 megabytes of memory once the first text is cut. So it is a Cargo feature that you turn on
(`features = ["chinese"]` where you depend on `rations`). A program with it must carry the notice in
`crates/rations/src/analyzer/COPYING.jieba`. Without the feature the name is refused, and a database that has
an index with it does not open.

`japanese` and `korean` (the Cargo features of the same names) take their dictionaries from files, about 48 and
86 megabytes, so a program does not grow by them. Download `lindera-ipadic-<version>.zip` and
`lindera-ko-dic-<version>.zip` from the [release of `lindera`](https://github.com/lindera/lindera/releases) with
the version in your `Cargo.lock`, unpack both in one directory and name it:

```rust
use rations::db::Config;
use rations::engine::Rations;

let engine = Rations::new(Config {
    // It holds the folders `lindera-ipadic` and `lindera-ko-dic`, or the one you need.
    dictionary_dir: Some("/usr/share/dictionaries".into()),
    ..Config::default()
});
# let _ = engine;
```

A dictionary is checked and opened when an index first needs it, which takes some tenths of a second. Its
files are mapped, so the system can take their memory back. Do not change them while a database is open. The
notice of each dictionary is in its folder (`NOTICE.txt`): pass it on with the files.

The dictionaries set some limits. A Japanese name inside a long row of nouns may not be found (`京都` in
`京都大学図書館`). A Korean verb is found by its dictionary form (`가다` finds `갔다`), but not in the few forms that the
dictionary takes for another verb (`가는`). A name that looks like such a form (`기시다`) may be
taken for the verb at the end of a text: look for the name alone, not with a particle (`기시다는`). Write texts
with composed letters (`が` as one character): the file names of macOS have two, and are not found.

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shoes")
    .prefix("shoe:")
    .field(IndexField::text("en").analyzer("english"))
    .field(IndexField::text("std").analyzer("standard"))
    .field(IndexField::text("key").analyzer("keyword")))?;
let title = &b"Running Shoes"[..];
engine.hash_set("shoe:1", &[("en", title), ("std", title), ("key", title)])?;

let found = |query: &str| {
    engine.search("shoes", query, &SearchOptions::new()).map(|found| found.total == 1)
};
for query in ["@en:running", "@en:runs", "@en:shoe", "@std:running", "@std:shoes", r"@key:Running\ Shoes"] {
    assert!(found(query)?, "{query}");
}
for query in ["@en:run", "@std:runs", "@std:shoe", "@key:Running", r"@key:running\ shoes"] {
    assert!(!found(query)?, "{query}");
}
# Ok::<(), rations::Error>(())
```

A custom analyzer is one tokenizer, which cuts the text, and filters, which change the terms in the
order you list them. Define it in the index and name it on a field:

| Tokenizer | Its terms | Use it for |
|---|---|---|
| `Standard` | the words | words with filters of your choice |
| `Keyword` | the whole value | codes and names, in any case with `Lowercase` |
| `EdgeNgram { min, max }` | the starts of each word | search as you type |
| `Ngram { min, max }` | all the pieces of each word | a part of a word |
| `RegexSplit { pattern }` | the text between the matches | codes and paths with their own separators |
| `RegexCapture { pattern, group }` | one group of each match | one part of a code or an address |

The filters are `Lowercase`, `EnglishStopwords`, `EnglishStem` and `FoldAccents`. `analyze` shows the
terms, so you can try a definition before you make an index with it.

```rust
use rations::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};

let engine = Rations::new(Config::default());
let prefixes = AnalyzerDef {
    tokenizer: Tokenizer::EdgeNgram { min: 2, max: 6 },
    filters: vec![Filter::Lowercase],
};
let codes = AnalyzerDef {
    tokenizer: Tokenizer::RegexSplit { pattern: "[-_/]+".to_owned() },
    filters: vec![Filter::Lowercase, Filter::FoldAccents],
};
let terms = engine.analyze(AnalyzerRef::Inline(codes.clone()), "Àb-12/x".as_bytes())?;
let terms: Vec<_> = terms.iter().map(|term| term.text.as_slice()).collect();
assert_eq!(terms, [&b"ab"[..], b"12", b"x"]);

engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .analyzer("prefixes", prefixes)
    .analyzer("codes", codes)
    .field(IndexField::text("title").analyzer("prefixes"))
    .field(IndexField::text("sku").analyzer("codes"))
    .field(IndexField::text("maker").analyzer("keyword")))?;
engine.hash_set("item:1", &[("title", &b"Search lamp"[..]), ("sku", "Àb-12/x".as_bytes()), ("maker", b"New York")])?;

let total = |query: &str| engine.search("shop", query, &SearchOptions::new()).map(|found| found.total);
assert_eq!(total("@title:sea")?, 1); // the start of a word
assert_eq!(total("@title:arch")?, 0); // not its middle: that needs `Ngram`
assert_eq!(total("@sku:12")?, 1);
assert_eq!(total("@sku:ab")?, 1);
assert_eq!(total(r"@maker:New\ York")?, 1);
assert_eq!(total("@maker:York")?, 0);

// A word longer than `max` is cut too, so `searching` finds `Search`. Read the words with
// `standard` to look for them whole.
let whole = |words: &str| {
    let text = TextQuery {
        words: words.to_owned(),
        fields: vec!["title".to_owned()],
        analyzer: Some(AnalyzerRef::Builtin("standard".to_owned())),
        language: None,
    };
    engine.search("shop", "", &SearchOptions::new().text(text)).map(|found| found.total)
};
assert_eq!(total("@title:searching")?, 1);
assert_eq!(whole("searching")?, 0);
assert_eq!(whole("sea")?, 1);
# Ok::<(), rations::Error>(())
```

The same in Go:

```go
prefixes := rations.AnalyzerDef{
    Tokenizer: rations.Tokenizer{Kind: rations.EdgeNgramTokenizer, Min: 2, Max: 6},
    Filters:   []rations.AnalyzerFilter{rations.Lowercase},
}
terms, err := e.Analyze(rations.InlineAnalyzer(prefixes), []byte("Sea"))
if err != nil {
    return err
}
for _, term := range terms {
    fmt.Println(string(term.Text)) // se, then sea
}
err = e.CreateIndex(rations.IndexDefinition{
    Name:      "shop",
    Prefixes:  []string{"item:"},
    Analyzers: []rations.NamedAnalyzer{{Name: "prefixes", Definition: prefixes}},
    Fields: []rations.IndexField{
        {Name: "title", Type: rations.TextField, Analyzer: "prefixes"},
        {Name: "maker", Type: rations.TextField, Analyzer: "keyword"},
    },
})
```

- **Size:** grams make an index larger, the more so the wider `min` to `max` is. `max` is at most 15.
- **Long words:** only the first 256 characters of a word are cut into grams. The value is stored whole, but
  the rest of the word is not found, and a longer query word finds what its first 256 characters find.
- **Regex:** a pattern has the syntax of the Rust `regex` crate and may not match the empty string. Its
  time has no limit and is at worst quadratic in the length of the text, so keep it simple where values
  are long.
- **Changes:** the analyzer of a field is fixed. For another one, or for a new custom analyzer, create the
  index again.
- **Phrases:** a phrase, `slop` and `in_order` do not work on a `keyword` or gram field.

`SPEC.md` §3 has the exact rules.

## Queries

The query is a string:

| You write | It matches |
|---|---|
| `*` | every document |
| `red shoes` | both words (a space is AND) |
| `red \| blue` | either |
| `-red` | not red |
| `shoes ~red` | what `shoes` matches; a document with `red` too gets a higher score (a should word) |
| `"red shoes"` | the words next to each other (phrase) |
| `hel*`, `*ing`, `*ell*`, `%helo%` | prefix, suffix, infix, and fuzzy (1 to 3 edits) |
| `@title:red` | a word in one text field, or `@title\|note:red` in either |
| `@cat:{red \| blue}` | a tag value |
| `@price:[10 20]`, `@price:[(10 +inf]` | a number range (`(` excludes) |
| `@price:[$lo $hi]` | parameters given with `params` (dialect 2 and later) |

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::text("title"))
    .field(IndexField::tag("cat"))
    .field(IndexField::numeric("price")))?;
for (i, (title, cat, price)) in [("red shoes", "shoes", "30"), ("blue shoes", "shoes", "20"),
    ("red hat", "hats", "10")].iter().enumerate() {
    engine.hash_set(&format!("item:{i}"),
        &[("title", title.as_bytes()), ("cat", cat.as_bytes()), ("price", price.as_bytes())])?;
}
let total = |query: &str, options: &SearchOptions| engine.search("shop", query, options).map(|r| r.total);
let none = SearchOptions::new();
assert_eq!(total("red", &none)?, 2);
assert_eq!(total("red shoes", &none)?, 1);
assert_eq!(total("red | blue", &none)?, 3);
assert_eq!(total("-red", &none)?, 1);
assert_eq!(total("sho*", &none)?, 2);
// A should word changes the order, not what is found: the red shoes come first.
let red_first = engine.search("shop", "shoes ~red", &none)?;
assert_eq!(red_first.total, total("shoes", &none)?);
assert_eq!(red_first.documents[0].key, "item:0");
assert_eq!(total("\"red shoes\"", &none)?, 1);
assert_eq!(total("@cat:{hats | shoes}", &none)?, 3);
assert_eq!(total("@price:[10 20]", &none)?, 2);
assert_eq!(total("@price:[(10 +inf]", &none)?, 2);
let by_param = SearchOptions::new().params(&[("lo", "15"), ("hi", "35")]).dialect(2);
assert_eq!(total("@price:[$lo $hi]", &by_param)?, 2);
# Ok::<(), rations::Error>(())
```

## Search options

`SearchOptions` builds the options of a `search`: `limit`, `sort_by`, `return_fields` and
`return_as`, `no_content`, `with_scores` and `explain_score` (BM25 scores), `with_sort_keys`,
`filters`, `text` and `should` (see below), `in_fields`, `in_keys`, `filter` (a numeric range), `params`,
`dialect`, `verbatim` (no stemming), `slop` and `in_order` (how near the words of a plain query
stand, and in which order), `timeout_ms`, `summarize`, `highlight`, and `with_page_token` and `after` (see below).
The result has the total of the matches and
the key, score, sort key and fields of each document.

The Rust and embedded Go libraries enforce the query time limit, including time spent waiting for
shards. Zero or an omitted limit allows the query to run to completion. When the limit expires,
the library returns an error with the requested milliseconds and no partial result. The server
enforces the limit too, on every partition ([Rations clients](CLIENTS.md), "Timeouts").

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::query::Order;

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::text("title"))
    .field(IndexField::numeric("price").sortable()))?;
engine.hash_set("item:1", &[("title", &b"red shoes"[..]), ("price", b"30")])?;
engine.hash_set("item:2", &[("title", &b"red hat"[..]), ("price", b"10")])?;

let options = SearchOptions::new()
    .sort_by("price", Order::Desc)
    .return_fields(&["price"])
    .with_scores()
    .with_sort_keys()
    .timeout_ms(30_000)
    .limit(0, 1);
let found = engine.search("shop", "red", &options)?;
assert_eq!(found.total, 2); // the page holds one document, the total counts both
let doc = &found.documents[0];
assert_eq!(doc.key, "item:1");
assert!(doc.score.is_some());
assert_eq!(doc.fields, vec![(b"price".to_vec(), b"30".to_vec())]);
# Ok::<(), rations::Error>(())
```

### Reading page after page

`limit(offset, count)` jumps to any page, but it is slow for a deep one (every shard and partition
supplies `offset + count` rows), and a write between two pages shifts the rows, so one can come twice
or be skipped. To read on from page to page, ask for a page token and continue after it:

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::query::Order;

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::numeric("price").sortable()))?;
for i in 0..5 {
    engine.hash_set(&format!("item:{i}"), &[("price", i.to_string().as_bytes())])?;
}

let options = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 2);
let mut page = engine.search("shop", "*", &options.clone().with_page_token())?;
let mut seen = Vec::new();
loop {
    seen.extend(page.documents.iter().map(|doc| doc.key.clone()));
    engine.delete("item:0"); // a write on an earlier page shifts nothing
    let Some(token) = &page.page_token else { break };
    page = engine.search("shop", "*", &options.clone().after(token))?;
}
assert_eq!(seen, ["item:0", "item:1", "item:2", "item:3", "item:4"]);
# Ok::<(), rations::Error>(())
```

- **Same search:** give the same query, filters, sort and every other option that chooses the
  documents with every token. The page size and what is returned of each document may change. An
  offset together with a token is refused.
- **Order without `sort_by`:** by score, the best first, on an index with a text field; by key on any
  other index.
- **End:** a page that is not full has no token. When the last page is full it has one, and the page
  after it is empty.
- **What it does not do:** it is not a frozen view. A document whose own price (or words, in a search
  by score) changes while you read can come twice or not at all, and one added before the place you
  have reached is not seen. A token cannot go back or jump; use `limit` for that.
- **Freed memory:** a token stays right when `free_unused_memory` runs between two pages. A listing with
  `Collection::scan_keys` of the Rust library, which lists the keys of a shard in pages, does not: after the
  shard's memory was freed, its next page fails with `Error::OutdatedPosition`. Drop the keys you have of
  that shard and begin it again from `KeyPosition::default()`, or use `Collection::matching_keys`, which
  does that itself. The Go library lists keys only at once, with `ListKeys`.
- **Ends early:** `alter_index` makes the tokens of its index invalid. Start again from the first page.
- **Size:** a token of a search by score holds the word statistics of the query, about 24 bytes for
  each word that a pattern such as `sh*` matches.

`PageToken::as_bytes` and `PageToken::from_bytes` store a token and read it back. It is not
encrypted: it holds the last key and what it was sorted by. In Go set `WithPageToken` for the first
page and `After` for the next ones, while `len(found.PageToken) > 0`.

### Filters and text without a query string

A search can also take its conditions typed. `filters` is a list of `FieldFilter`: `Tag` (the field
has one of the values) or `Range` (a number range). `text` is a `TextQuery`: words that must all be
found, each in any of the `fields` named. Everything given must hold, the query string too unless it
is empty. Values and words are data, so they need no escape. In Go the filters are `FieldFilters`,
built with `TagFilter` and `RangeFilter`, and the text is `Text`.

```rust
use rations::analyzer::AnalyzerRef;
use rations::db::Config;
use rations::engine::{FieldFilter, IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::tag("brand"))
    .field(IndexField::tag("color"))
    .field(IndexField::text("title"))
    .field(IndexField::text("category"))
    .field(IndexField::text("description")))?;
for (key, color, title, category, description) in [
    ("item:1", "red", "Dash", "running shoes", "light"),
    ("item:2", "red", "Trail", "socks", "for your running shoe"),
    ("item:3", "red", "Shoes", "books", "a novel"),
    ("item:4", "blue", "Dash", "running shoes", "light"),
] {
    engine.hash_set(key, &[("brand", &b"acme"[..]), ("color", color.as_bytes()),
        ("title", title.as_bytes()), ("category", category.as_bytes()),
        ("description", description.as_bytes())])?;
}
let is = |field: &str, value: &str| FieldFilter::Tag {
    field: field.to_owned(),
    values: vec![value.to_owned()],
};
let text = TextQuery {
    words: "shoes".to_owned(),
    fields: vec!["category".to_owned(), "description".to_owned()],
    analyzer: None, // each field reads the words with its own analyzer
    language: None,
};
let options = SearchOptions::new().filters(vec![is("brand", "acme"), is("color", "red")]);
let found = engine.search("shop", "", &options.clone().text(text.clone()))?;
assert_eq!(found.total, 2); // item:1 and item:2; item:3 has the word in its title only
let same = "@brand:{acme} @color:{red} @category|description:(shoes)";
assert_eq!(engine.search("shop", same, &SearchOptions::new())?.total, 2);

// `standard` reads the words without stems: `shoes` no longer finds `shoe`.
let analyzer = Some(AnalyzerRef::Builtin("standard".to_owned()));
let exact = options.text(TextQuery { analyzer, ..text });
assert_eq!(engine.search("shop", "", &exact)?.total, 1);
# Ok::<(), rations::Error>(())
```

The same in Go:

```go
found, err := e.Search("shop", "", &rations.SearchOptions{
    FieldFilters: []rations.FieldFilter{
        rations.TagFilter("brand", "acme"), rations.TagFilter("color", "red"),
    },
    Text: &rations.TextQuery{Words: "shoes", Fields: []string{"category", "description"}},
})
```

Words that a result should have, but need not, go into `should`, a second `TextQuery`. Each of them raises the
score of the documents that have it, as `~word` does in a query string, and none changes which are found:

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop").field(IndexField::text("title")))?;
for (key, title) in [("1", "blue shoes"), ("2", "red shoes"), ("3", "red leather shoes"), ("4", "red hat")] {
    engine.hash_set(key, &[("title", title.as_bytes())])?;
}
let words = |words: &str| TextQuery { words: words.to_owned(), ..TextQuery::default() };
let options = SearchOptions::new().text(words("shoes")).should(words("red leather"));
let found = engine.search("shop", "", &options)?;
let keys: Vec<&str> = found.documents.iter().map(|d| d.key.as_str()).collect();
assert_eq!(keys, ["3", "2", "1"]);
let same = engine.search("shop", "shoes ~red ~leather", &SearchOptions::new())?;
assert_eq!(same.total, found.total);

// Alone it finds every document, those with a word first.
let all = engine.search("shop", "", &SearchOptions::new().should(words("hat")))?;
assert_eq!((all.total, all.documents[0].key.as_str()), (4, "4"));
# Ok::<(), rations::Error>(())
```

In Go:

```go
found, err := e.Search("shop", "", &rations.SearchOptions{
    Text:   &rations.TextQuery{Words: "shoes"},
    Should: &rations.TextQuery{Words: "red leather"},
})
```

### One field in several languages

A text field can hold a version for each language. The definition names the languages, each with its
analyzer, and a record stores each version in the hash field `name.code`. The hash field `name` itself
is not indexed.

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions, TextQuery};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop").prefix("item:").field(
    IndexField::text("description").languages(&[("en", "english"), ("es", "spanish")]),
))?;
engine.hash_set("item:1", &[
    ("description.en", &b"running shoes"[..]),
    ("description.es", b"zapatillas para correr"),
])?;
engine.hash_set("item:2", &[("description.es", &b"shoes para correr"[..])])?;

let total = |language: Option<&str>| {
    let text = TextQuery {
        words: "shoes".to_owned(),
        fields: vec!["description".to_owned()],
        language: language.map(str::to_owned),
        ..TextQuery::default()
    };
    engine.search("shop", "", &SearchOptions::new().text(text)).map(|found| found.total)
};
assert_eq!(total(Some("en"))?, 1); // item:1: item:2 has no English text
assert_eq!(total(Some("es"))?, 1); // item:2
assert_eq!(total(None)?, 2);
assert!(total(Some("fr")).is_err()); // the error lists en and es

// In a query string a version has its full name, and the name of the field is all of them.
let search = |query| engine.search("shop", query, &SearchOptions::new()).map(|found| found.total);
assert_eq!(search("@description.en:(shoes)")?, 1);
assert_eq!(search("@description:(shoes)")?, 2);
assert_eq!(search("@description.es:(zapatilla)")?, 1); // each version has the stems of its language

// A field that has languages can get more of them: name only the new ones.
let french = IndexField::text("description").languages(&[("fr", "french")]);
engine.alter_index("shop", &[french])?;
engine.hash_set("item:3", &[("description.fr", &b"chaussures de course"[..])])?;
assert_eq!(search("@description.fr:(chaussure)")?, 1);
# Ok::<(), rations::Error>(())
```

In Go the languages of a field are `Languages`, and the text has a `Language`:

```go
err := e.CreateIndex(rations.IndexDefinition{
    Name:     "shop",
    Prefixes: []string{"item:"},
    Fields: []rations.IndexField{{
        Name: "description", Type: rations.TextField,
        Languages: []rations.FieldLanguage{
            {Code: "en", Analyzer: "english"}, {Code: "es", Analyzer: "spanish"},
        },
    }},
})
if err != nil {
    return err
}
found, err := e.Search("shop", "", &rations.SearchOptions{
    Text: &rations.TextQuery{Words: "shoes", Fields: []string{"description"}, Language: "en"},
})
```

A record without the version in the language that is asked for is not found: there is no fallback to
another language. The language also decides what a score counts and what a highlight marks:

- A score counts only the fields that the search looks in, without the versions in another language. So
  Spanish text never changes the score or the order of an English search. A search without a language
  counts all the text fields of the index.
- A highlight marks words only in the version in that language, as each field marks only the words
  that are looked for in it.

An expression names a version the same way. The `filter` of an index definition can be
`@description.en != 'draft'`, and an aggregation can use `upper(@description.en)` after
`load(&["description.en"])`, or without the `load` if the field is `sortable`. Put a space before a
minus sign that follows a version: `@description.pt-br` is one name.

When you add a language, give the field its other options (`alias`, `weight` and so on) as they are in
the index: one that differs is an error, and one that is left out counts as its default. Records that
already hold the new version are found without being written again. A field without languages cannot get
any: create the index again.

A field has at most 64 languages. `SearchOptions::language` is something else, the language of the
stems of the query, and `english` is its only value.

### Synonyms

An index can have groups of words that find each other. A search or an aggregation
for one word of a group also finds the documents with another one, ranked and highlighted as
`(car|auto)` would be.

```rust
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop").field(IndexField::text("title")))?;
engine.hash_set("item:1", &[("title", &b"red auto"[..])])?;

engine.set_synonym_group("shop", "cars", &["car", "auto"])?;
assert_eq!(engine.search("shop", "red car", &SearchOptions::new())?.total, 1); // finds "red auto"
assert_eq!(engine.synonym_groups("shop")?[0].0, "cars");
engine.delete_synonym_group("shop", "cars")?;
# Ok::<(), rations::Error>(())
```

The same in Go:

```go
err := e.SetSynonymGroup("shop", "cars", "car", "auto")
groups, err := e.SynonymGroups("shop") // [{Name: "cars", Words: ["car", "auto"]}]
err = e.DeleteSynonymGroup("shop", "cars")
```

A server has the same calls in both clients (`set_synonym_group` and `SetSynonymGroup`, and so on;
`CLIENTS.md`). Setting a group again replaces its words. Only plain words are widened: `"car"` in quotes, `car*`,
`%car%`, `@cat:{car}` and `verbatim` searches match what was typed.

## Aggregation

`AggregateOptions` builds a pipeline in the order you add the steps: `load`, `group_by` with
reducers (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT_DISTINCT`, `STDDEV`, `QUANTILE`,
`TOLIST`, `FIRST_VALUE`, `RANDOM_SAMPLE`, `COUNT_DISTINCTISH`), `apply` and `filter` with
expressions and functions, `sort_by` and `limit`. Rows are lists of named values. In Go the steps
are functions (`Load`, `GroupBy`, `Apply`, `Filter`, `SortBy`, `LimitRows`) and stand in
`AggregateOptions.Steps`.
`aggregate_cursor` gives the rows in batches, and `cursor_read` reads the next batch.

If a document lacks a field that an `apply` or `filter` step reads, the rows end there, and `warnings` of the
result names the field; a cursor gives it with its last batch. `SPEC.md` section 4 has the rules.

```rust
use rations::db::Config;
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, Reduce};
use rations::expr::Val;
use rations::query::Order;

let engine = Rations::new(Config::default());
engine.create_index(
    &IndexDefinition::new("shop")
        .prefix("item:")
        .field(IndexField::tag("cat"))
        .field(IndexField::numeric("price")),
)?;
for (i, (cat, price)) in [("a", "1"), ("a", "2"), ("b", "5")].iter().enumerate() {
    engine.hash_set(&format!("item:{i}"), &[("cat", cat.as_bytes()), ("price", price.as_bytes())])?;
}
let pipeline = AggregateOptions::new()
    .group_by(&["cat"], &[Reduce::count().alias("n"), Reduce::new("SUM", &["@price"]).alias("total")])
    .apply("@total * 2", "double")
    .sort_by(&[("double", Order::Desc)], None);
let result = engine.aggregate("shop", "*", &pipeline)?;
assert_eq!(result.total, 2);
assert_eq!(result.rows[0][0], ("cat".to_owned(), Val::Text(b"b".to_vec())));
# Ok::<(), rations::Error>(())
```

## Search by key prefix

`search_prefix`, `aggregate_prefix` and `aggregate_prefix_cursor` take a key prefix in place of an index.
Rations picks the index, and the `index` of the result names it. A call that names an index works as before.

```rust
use rations::db::Config;
use rations::engine::{AggregateOptions, IndexDefinition, IndexField, Rations, Reduce, SearchOptions};

let engine = Rations::new(Config::default());
engine.create_index(&IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::text("title"))
    .field(IndexField::tag("cat"))
    .field(IndexField::numeric("price")))?;
engine.create_index(&IndexDefinition::new("cats").prefix("item:").field(IndexField::tag("cat")))?;
engine.hash_set("item:1", &[("title", &b"red shoes"[..]), ("cat", b"shoes"), ("price", b"30")])?;
engine.hash_set("item:2", &[("title", &b"red hat"[..]), ("cat", b"hats"), ("price", b"10")])?;

let picked = |query: &str| {
    engine.search_prefix("item:", query, &SearchOptions::new()).map(|found| found.index)
};
assert_eq!(picked("@title:red")?, "shop"); // the only one with `title`
assert_eq!(picked("@cat:{hats}")?, "cats"); // both have `cat`, and `cats` has fewer fields

// A priority comes before the number of fields.
engine.create_index(&IndexDefinition::new("stock")
    .prefix("item:")
    .priority(1)
    .field(IndexField::tag("cat"))
    .field(IndexField::numeric("price")))?;
assert_eq!(picked("@cat:{hats}")?, "stock");

// No index has `color`: an error that names it, not an empty result.
let error = picked("@color:{red}").unwrap_err().to_string();
assert!(error.contains("`color`"));

let by_cat = AggregateOptions::new().group_by(&["cat"], &[Reduce::count().alias("n")]);
let groups = engine.aggregate_prefix("item:", "*", &by_cat)?;
assert_eq!((groups.index.as_str(), groups.rows.len()), ("stock", 2));

// Read the rest of a cursor through the index that its batch names.
let first = engine.aggregate_prefix_cursor("item:", "*", &by_cat, Some(1), None)?;
let next = engine.cursor_read(&first.index, first.id, None)?;
assert_eq!((first.rows.len(), next.rows.len()), (1, 1));
# Ok::<(), rations::Error>(())
```

The same in Go, where the calls are `SearchPrefix`, `AggregatePrefix` and `AggregatePrefixCursor`:

```go
err := e.CreateIndex(rations.IndexDefinition{
    Name:     "stock",
    Prefixes: []string{"item:"},
    Priority: 1,
    Fields: []rations.IndexField{
        {Name: "cat", Type: rations.TagField},
        {Name: "price", Type: rations.NumericField},
    },
})
if err != nil {
    return err
}
found, err := e.SearchPrefix("item:", "@cat:{hats}", nil)
if err != nil {
    return err
}
fmt.Println(found.Total, "from", found.Index)
```

**You rarely need several indexes.** Every index keeps its own copy of the hashes, so each one costs
memory. A search is about as fast on a wide index as on a narrow one (measured
with eight indexed fields against four, on 100,000 records). One index with all the fields is the usual
choice. The pick saves you from naming an index; it does not make a search faster.

How the index is picked:

1. Its one key prefix is exactly the prefix you give. An index over `item:` does not answer for
   `item:1`, and one with several prefixes is never picked. The empty prefix stands for the indexes over all
   keys.
2. It has no `filter`, because a filter leaves hashes out.
3. It has every field that the query, the filters and the sort name, and in an aggregation every field that
   the steps up to the first `group_by` read. A word without a field (`red`) looks in every text field, so it
   needs an index with all the text fields that the indexes over the prefix have. Name the field
   (`@title:red`) if there is none.
4. It can run the call: one with `no_offsets` is passed over for a phrase, for example.
5. Of those left, the highest `priority` answers, then the one with the fewest indexed fields, then the
   first by name.

What to know:

- **Priority:** a whole number, 0 without one, and it may be negative. It is fixed: for another one, drop the
  index and create it again. In a cluster, set one only once every pod runs a version that knows priorities
  (`OPERATIONS.md`, "Upgrade and uninstall").
- **Different definitions:** two indexes can read one field in different ways (another type, analyzer,
  separator or weight). The answer is then that of the index picked. Use the priority to say which one you
  want.
- **Page tokens stay with their index.** The next page comes from the index of the first one, also if a
  better one was created since. If that index is dropped or altered, the call fails: start again from the
  first page.
- **Highlighting never limits the pick,** and neither does `summarize`. If the index picked does not have
  a field that `highlight` names, the field comes back unmarked, without an error.
- **Returned fields** do not limit the pick either, because every index keeps the whole hash. Only a name that
  is not that of the hash field (an alias, a field with languages) needs an index that has it. The same goes
  for `load`. But if one of the indexes has a loaded field as `numeric`, a step that reads it needs an index
  that has the field. One that has it as `tag` may still be picked and compares it as text; use the priority.
- **In a cluster, an index that is being created, altered or dropped is passed over** while the partitions
  differ, and the next index that can answers. The rules then apply to the indexes left, so a word without a
  field may be looked for in fewer text fields; the `index` of the result tells. If no other index can answer,
  the call fails (`CLIENTS.md`, "Connecting from a pod").

`SPEC.md` §3 has the exact rules.

## Using a cluster

The library above runs inside your process: its data is a private cache. To share data between
many pods, keep it past a restart, or hold more than one process's memory, run `rations-server`
(Helm chart in `deploy/helm/rations`, `docs/OPERATIONS.md`) and call it with a network client,
`rations-client` for Rust and `github.com/zinde-ai/rations/go/client` for Go. The client has the
calls of the library with the same names and options (`search`, `aggregate`, cursors, hashes,
suggestions), spreads calls over the pods, and tries a call again when a pod is unavailable and
trying again is safe. The typed gRPC calls are the API.

`docs/CLIENTS.md` says when to use the library and when the client, how an app in Kubernetes
connects (the addresses, balancing, timeouts, retries and errors), and has Rust and Go examples
that run as tests.

## Query language and compatibility

The query syntax and the scores (BM25) follow RediSearch, though corner cases can differ.
Rations is a library and a gRPC server with its own typed calls. It does not speak the wire protocol
of another server. An option that is not supported fails with a clear error instead of answering
differently. `FEATURES.md` lists what is supported.
