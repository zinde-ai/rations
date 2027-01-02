# Rations clients

Rations ships as an embedded library (Rust, and Go over cgo) and as a server, `rations-server`,
with a network client for Rust and for Go. `docs/GUIDE.md` shows the library; this page shows the
clients, which an app running next to the server pods (in Kubernetes, say) uses to reach them. The
Rust examples are compiled and run as tests (`cargo test --doc -p rations-client`; the lines that
start with `#` start an in-process server and are hidden in rendered docs). The Go examples are
the code of `go/client/guide_test.go`, which runs them against real `rations-server` processes
(`make go-client-test`) and fails if this page and that file differ.

## Library or client

| | Embedded library | Network client |
|---|---|---|
| Where the data lives | In your process: a private cache that is gone when the process ends. | In the cluster's pods: shared by every app, kept by replicas and snapshots. |
| A call costs | A function call. | A network round trip (a pod forwards a key to its partition's master and gathers a search from every partition). |
| Size | The process's memory. | The cluster's memory: more partitions, more room, and partitions can be added while it serves (`SPEC.md` §8.2). |
| Fits | An in-process cache, a test, a tool, data that one process owns. | Data many pods share, data that must outlive a restart. |

Both take the same query strings and give the same results. The calls have the same names
(`Search`, `Aggregate`, `HashSet`, `CreateIndex`, cursors, suggestions; in Rust `hash_set`,
`create_index`), so code moves from one to the other with the plumbing around it: the client's
calls take a `context.Context` in Go and are `async` in Rust, and they can fail with a network
error. An app can use both: a client for the shared data, and an embedded engine as a cache in
front of it.

## Connecting from a pod

Any pod answers any call: it sends a key to the master of its partition and gathers a search or an
aggregation from every partition. A client therefore needs no map of the cluster. It needs the
addresses of the pods, so that it can spread its calls over them and go on when one fails.

- **Address.** Give the client one DNS name that resolves to the pods, as `host:port`. The chart
  makes a headless client Service for this, `<release>-headless`, whose name resolves to every
  **ready** pod of every partition: in namespace `rations`, release `rations`, the address is
  `rations-headless.rations.svc:50051`. The client's own balancing needs it: the ordinary client
  Service of the chart (`<release>`, a ClusterIP) gives one address, and Kubernetes balances
  connections, not calls, so a client connected through it keeps one pod. Use that one only
  for a single connection, such as `grpcurl`. (The per-partition headless Services,
  `<release>-p<n>`, also list pods that are not ready; they are for the pods' own routing.)
- **Balancing.** The client keeps a connection to every address it has found and sends each call to
  the next one. It resolves the names again every 30 seconds (and when a connection fails), so pods
  that were added or replaced are found, and it leaves out a pod whose connection broke.
  The Rust client also sets a pod aside for 2 seconds when it did not answer in time.
- **Quiet connections.** A pod pings a connection after 30 seconds and closes it when no answer comes within 20 seconds.
  Every gRPC library answers by itself, so an idle client keeps its connections.
- **Timeouts.** One deadline covers the whole call, retries included: 10 seconds by default
  (`ClientConfig::timeout` in Rust, `WithTimeout` in Go, where a context with a deadline replaces
  it). When it passes, the call fails with `DEADLINE_EXCEEDED` and is not tried again, and neither is
  a call that the server itself answered with `DEADLINE_EXCEEDED`. If an earlier try had failed, the error text
  says why. A write that failed so may have been applied.
- **Time limit of a query.** `timeout_ms` (`Timeout` in Go) limits one search, aggregation or opening of a cursor. The
  server stops its work on every partition when it passes, or when the deadline of the call does, and you get
  `DEADLINE_EXCEEDED` and no rows. `is_query_timeout()` in Rust and `IsQueryTimeout(err)` in Go are true only when
  `timeout_ms` passed. In a client of your own, look for the metadata key `rations-time-limit` with the value
  `timeout_ms`. Neither client tries such a call again. After an `UNAVAILABLE` the next try has the full
  `timeout_ms` again, within the deadline of the call. Reading an open cursor has no query limit.
- **Retries.** Both clients follow one rule. Before the deadline, a call that failed with
  `UNAVAILABLE` (a pod went away, also in the middle of its answer, or a partition is failing over) is tried
  again on another pod when that is safe. By default there are at most 20 tries, with growing waits between them
  (50 ms, doubling, at most 500 ms, each shortened by up to half at random). The waits add up to between 4 and
  8 seconds, longer than a failover with the chart's default lease takes. A read is tried again, and so is a
  write that gives the same result when done twice (`HashSet`, `HashSetMany`, `HashRemove`, `Delete`, `Expire`, `SuggestAdd` without `incr`, `SetSynonymGroup`).
  A write that would count twice (`HashIncrement`, `HashSetIfAbsent`, `SuggestAdd` with `incr`, creating an
  index or a cursor, reading a cursor, deleting an alias or a synonym group) is never sent a second time once
  a pod may have started it. It fails with `UNAVAILABLE`, also during a failover, and you decide.
- **A quick error.** If the cluster stays down, your app gets the error after up to 10 seconds. To get it sooner, set
  fewer tries: `RetryPolicy::max_attempts` in Rust, `WithMaxAttempts` (1 to 100) in Go. With 4 the waits add up to
  at most 0.35 seconds, and with 1 nothing is tried again. Writes then fail during a failover.
- **Reads while a master is away.** A replica answers them until a new master leads, with no change in your app.
  Such an answer may miss the last writes, also your own, and nothing in it says so. Writes that are safe to
  repeat are tried again by the client until a new master leads or the time limit passes; those that would count
  twice can fail with `UNAVAILABLE`. See [Failover](OPERATIONS.md#failover).
- **A pod that is loading its snapshot** has its port open but refuses every call before it starts it. It says so
  with the metadata key `rations-not-started` on its `UNAVAILABLE`. Both clients then try another pod for every kind
  of call, also one that would count twice, with the same number of tries and within the same deadline. Do the same
  in a client of your own.
- **Many hashes at once.** The gRPC service has `HashSetMany`, which writes hashes of any partitions in
  one call of at most 4 MiB. When a partition cannot be reached the call fails with `UNAVAILABLE`, and
  the entries that were already written stay. It is safe to send the call again. The Rust client's
  `hash_set_many` and the Go client's `HashSetMany` cut a bigger input into calls of about 3 MiB, one
  after another. The default timeout is for each of these calls.
- **Analyzers, languages, typed filters and text.** The gRPC service has them: an analyzer and
  languages for a text field, `field_filters`, `text` and `should` in a search, and the call `Analyze`, which
  shows the terms that an analyzer makes of a text. `Analyze` is a read, so it is safe to send again.
  The Rust client has them under the names of the library (`IndexField::analyzer`,
  `SearchOptions::filters`, `SearchOptions::should`, `Client::analyze`, …), and so has the Go client (`IndexField.Analyzer`,
  `TextQuery`, `Client.Analyze`), where the typed filters are `SearchOptions.FieldFilters`. An analyzer is
  a name, so every language of the [guide](GUIDE.md#analyzers) works from every client. An index has a `language`
  too (`IndexDefinition.language` in Rust and `Language` in Go): the analyzer of its text fields that name none. `japanese` and `korean`
  need their [dictionaries](OPERATIONS.md#dictionaries-for-japanese-and-korean) on the server. The time a
  `regex_split` or `regex_capture` tokenizer takes has no limit: at worst it is quadratic in the length
  of the text, so keep patterns simple where values are long. The custom filters are `Lowercase`,
  `EnglishStopwords`, `EnglishStem` and `FoldAccents` in the Rust and Go clients.
- **Synonym groups.** `set_synonym_group`, `delete_synonym_group` and `synonym_groups`
  (`SetSynonymGroup`, `DeleteSynonymGroup` and `SynonymGroups` in Go) set, delete and list the
  [groups of an index](GUIDE.md#synonyms).
- **Search by key prefix.** `search_prefix`, `aggregate_prefix` and `aggregate_prefix_cursor`
  (`SearchPrefix`, `AggregatePrefix` and `AggregatePrefixCursor` in Go; `key_prefix` in the gRPC request)
  take a key prefix in place of an index. A prefix that is not the one prefix of any index is `NOT_FOUND`, and
  fields that no single index has together are `INVALID_ARGUMENT`. While an index is being created, altered or
  dropped, it is passed over and another index that can answer does. If there is none, the call fails: with
  `UNAVAILABLE` if the partitions hold different definitions of the index, else with `NOT_FOUND`. A page token
  never moves to another index. Use these calls, and set the `priority` of an index, only once every pod runs a
  version that knows them (`OPERATIONS.md`, "Upgrade and uninstall").
- **Errors.** A failed call is a gRPC status with Rations's text: `NOT_FOUND` (no such index, field
  or cursor), `ALREADY_EXISTS`, `INVALID_ARGUMENT` (a syntax error, a bad option),
  `RESOURCE_EXHAUSTED` (a limit was reached, see below), `UNAVAILABLE` (no pod
  could answer, the connection between two pods broke, or the index definition is changing during a search with page tokens or a call by key prefix),
  `DEADLINE_EXCEEDED` (out of time). The codes are listed at the top of the proto file. A very long text has
  ` [... cut ...] ` in place of its middle (`SPEC.md` §8.2). Rations is a
  cache (`SPEC.md` §8.1): after `UNAVAILABLE` check what you need and reload it from your own source of
  truth.
- **`RESOURCE_EXHAUSTED` has several causes**, and the start of the message tells them apart. Neither client tries such a
  call again: more calls would only add to the load.

  | Message | Meaning | What to do |
  |---|---|---|
  | `too many calls at once on this pod` | The pod you asked runs as many calls as it may. Nothing was done, so every call can be sent again. | Wait, with growing pauses, and make fewer calls at once. |
  | `too many open cursors on this pod` | The rows that open cursors keep on that pod take as much memory as they may. The aggregation is not kept; open cursors go on. | Read cursors to their end or delete them, then open it again. |
  | `too many open cursors on one index` | The index has 128 cursors open on that pod. | The same. |
  | `partition ... is nearly full` | See the next point. | Free or add memory. |
  | `the reply is larger than N bytes` | A search or a key listing is above the size limit of the server. Nothing is cut short, and sending it again fails again. | Read a search in pages with a page token, or return fewer fields. Give `ListKeys` a narrower pattern. |
- **A full partition.** A call that adds data to a partition that is nearly full fails with
  `RESOURCE_EXHAUSTED` and changes nothing (`SPEC.md` §8.1). Only `HashSetMany` and a batch may have
  written a part: what was written before the refusal stays, on the partition that is now full as well as
  on the others. The message names the partition, its memory in use and the threshold. Neither client
  tries the call again, because no other pod can take it. Reads and deletes still work, and the partition
  takes data again once enough is gone, or once a new partition has taken half of its keys.
- **When partitions are added**, by hand or by the cluster itself (`OPERATIONS.md`, "Scaling"), an app changes nothing and needs no
  restart. Any pod still answers any key, and the client finds the new pods when it resolves the names
  again. Reads go on. A write to a key that moves, or a change of an index, may wait for up to 2 seconds
  (`--handover-pause-max-ms`), so give calls a timeout well above that, as the default is. If the
  store of the slot table (the Kubernetes API) does not answer during the switch, such a call can fail with
  `UNAVAILABLE` until it does, and so can a read of a moving key or a search (`SPEC.md` §8.2).

## Rust

```rust
use std::time::Duration;
use rations_client::{Client, ClientConfig, IndexDefinition, IndexField, Order, SearchOptions};

# use rations::db::{Config, Database};
# use rations_server::{serve, Node};
# #[tokio::main]
# async fn main() -> rations_client::Result<()> {
# let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
# let local = listener.local_addr().unwrap().to_string();
# let node = std::sync::Arc::new(Node::new(Database::new(Config::default()), "pod-0".to_owned()));
# tokio::spawn(serve(node, listener, std::future::pending()));
// The headless client Service of the chart: its name resolves to every ready pod.
let endpoints = ["rations-headless.rations.svc:50051"];
# let endpoints = [local.as_str()];
let client = Client::connect(ClientConfig::new(endpoints).timeout(Duration::from_secs(2))).await?;

let shop = IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::text("title"))
    .field(IndexField::numeric("price").sortable());
if let Err(error) = client.create_index(&shop).await {
    if error.code() != tonic::Code::AlreadyExists {
        return Err(error);
    }
}
client.hash_set("item:1", &[("title", &b"red shoes"[..]), ("price", b"30")]).await?;

let options = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 10);
let found = client.search("shop", "red", &options).await?;
assert_eq!(found.total, 1);
assert_eq!(found.documents[0].key, "item:1");

// An error says what to do: no such index, or no pod answered.
match client.index_info("missing").await {
    Err(error) if error.is_not_found() => {}
    Err(error) if error.is_unavailable() => { /* reload what you need from your source of truth */ }
    other => panic!("unexpected: {other:?}"),
}
# Ok(())
# }
```

To load many hashes, give them to `hash_set_many`, which saves a round trip for each hash. An entry
that `hash_set` would refuse is left out and reported, and the others are written:

```rust
use rations_client::{Client, ClientConfig};

# use rations::db::{Config, Database};
# use rations_server::{serve, Node};
# #[tokio::main]
# async fn main() -> rations_client::Result<()> {
# let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
# let local = listener.local_addr().unwrap().to_string();
# let node = std::sync::Arc::new(Node::new(Database::new(Config::default()), "pod-0".to_owned()));
# tokio::spawn(serve(node, listener, std::future::pending()));
# let client = Client::connect(ClientConfig::new([local])).await?;
let items = [("item:1", "red shoes", "30"), ("item:2", "blue shoes", "20")];
let fields: Vec<[(&str, &[u8]); 2]> = items
    .iter()
    .map(|(_, title, price)| [("title", title.as_bytes()), ("price", price.as_bytes())])
    .collect();
let entries: Vec<(&str, &[(&str, &[u8])])> = items
    .iter()
    .zip(&fields)
    .map(|((key, _, _), fields)| (*key, fields.as_slice()))
    .collect();
let report = client.hash_set_many(&entries).await?;
assert_eq!(report.written, 2);
for (key, reason) in &report.rejected {
    eprintln!("{key} was not saved: {reason}");
}
# Ok(())
# }
```

Filters and a text take values as they are, so what a user typed needs no escape. A custom analyzer
of the index finds a title by the start of a word:

```rust
use rations_client::analyzer::{AnalyzerDef, AnalyzerRef, Filter, Tokenizer};
use rations_client::{
    Client, ClientConfig, FieldFilter, IndexDefinition, IndexField, SearchOptions, TextQuery,
};

# use rations::db::{Config, Database};
# use rations_server::{serve, Node};
# #[tokio::main]
# async fn main() -> rations_client::Result<()> {
# let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
# let local = listener.local_addr().unwrap().to_string();
# let node = std::sync::Arc::new(Node::new(Database::new(Config::default()), "pod-0".to_owned()));
# tokio::spawn(serve(node, listener, std::future::pending()));
# let client = Client::connect(ClientConfig::new([local.as_str()])).await?;
let prefixes = AnalyzerDef {
    tokenizer: Tokenizer::EdgeNgram { min: 2, max: 6 },
    filters: vec![Filter::Lowercase],
};
let shop = IndexDefinition::new("shop")
    .analyzer("prefixes", prefixes)
    .field(IndexField::tag("brand"))
    .field(IndexField::text("title").analyzer("prefixes"))
    .field(IndexField::text("description").languages(&[("en", "english"), ("es", "spanish")]));
client.create_index(&shop).await?;
client
    .hash_set("1", &[("brand", &b"a|b"[..]), ("title", b"Search"), ("description.en", b"red shoes")])
    .await?;

let brand = FieldFilter::Tag { field: "brand".to_owned(), values: vec!["a|b".to_owned()] };
let title = TextQuery { words: "sea".to_owned(), fields: vec!["title".to_owned()], ..TextQuery::default() };
let options = SearchOptions::new().filters(vec![brand]).text(title);
assert_eq!(client.search("shop", "", &options).await?.total, 1);

let english = TextQuery {
    words: "shoe".to_owned(),
    fields: vec!["description".to_owned()],
    language: Some("en".to_owned()),
    ..TextQuery::default()
};
assert_eq!(client.search("shop", "", &SearchOptions::new().text(english)).await?.total, 1);

// Should words never change what is found: they move the documents that have them up.
client.hash_set("2", &[("description.en", &b"blue shoes"[..])]).await?;
let words = |words: &str| TextQuery {
    words: words.to_owned(),
    fields: vec!["description".to_owned()],
    ..TextQuery::default()
};
let options = SearchOptions::new().text(words("shoes")).should(words("blue"));
let found = client.search("shop", "", &options).await?;
assert_eq!((found.total, found.documents[0].key.as_str()), (2, "2"));

// The terms an analyzer makes of a text.
let of_shop = AnalyzerRef::Index { index: "shop".to_owned(), name: "prefixes".to_owned() };
assert_eq!(client.analyze(of_shop, b"Sea").await?.len(), 2);
# Ok(())
# }
```

A call can name a key prefix in place of an index. Rations picks the index, and the result names it. The
index with the highest `priority` that has all the fields answers (`GUIDE.md`, "Search by key prefix", has
the rules):

```rust
use rations_client::{AggregateOptions, Client, ClientConfig, IndexDefinition, IndexField, Reduce, SearchOptions};

# use rations::db::{Config, Database};
# use rations_server::{serve, Node};
# #[tokio::main]
# async fn main() -> rations_client::Result<()> {
# let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
# let local = listener.local_addr().unwrap().to_string();
# let node = std::sync::Arc::new(Node::new(Database::new(Config::default()), "pod-0".to_owned()));
# tokio::spawn(serve(node, listener, std::future::pending()));
# let client = Client::connect(ClientConfig::new([local.as_str()])).await?;
let shop = IndexDefinition::new("shop")
    .prefix("item:")
    .field(IndexField::text("title"))
    .field(IndexField::tag("cat"));
client.create_index(&shop).await?;
let cats = IndexDefinition::new("cats").prefix("item:").priority(1).field(IndexField::tag("cat"));
client.create_index(&cats).await?;
client.hash_set("item:1", &[("title", &b"red hat"[..]), ("cat", b"hats")]).await?;

let options = SearchOptions::new();
let found = client.search_prefix("item:", "@cat:{hats}", &options).await?;
assert_eq!((found.index.as_str(), found.total), ("cats", 1)); // both have `cat`: the priority decides
let found = client.search_prefix("item:", "@title:red", &options).await?;
assert_eq!((found.index.as_str(), found.total), ("shop", 1)); // only `shop` has `title`

let by_cat = AggregateOptions::new().group_by(&["cat"], &[Reduce::count().alias("n")]);
assert_eq!(client.aggregate_prefix("item:", "*", &by_cat).await?.index, "cats");
let mut cursor = client.aggregate_prefix_cursor("item:", "*", &by_cat, None, None).await?;
while let Some(batch) = cursor.next().await? {
    assert_eq!(batch.index, "cats");
}

// No index has `color`, and no index is over `shoe:`.
let error = client.search_prefix("item:", "@color:{red}", &options).await.unwrap_err();
assert!(error.is_invalid_argument());
let error = client.search_prefix("shoe:", "*", &options).await.unwrap_err();
assert!(error.is_not_found());
# Ok(())
# }
```

To read many results, ask for a page token and continue after it. It stays fast at any depth, any
pod can answer the next page, and writes between pages do not shift the rows (`GUIDE.md`, "Reading
page after page", says when to use `limit` instead):

```rust
use rations_client::{Client, ClientConfig, IndexDefinition, IndexField, Order, SearchOptions};

# use rations::db::{Config, Database};
# use rations_server::{serve, Node};
# #[tokio::main]
# async fn main() -> rations_client::Result<()> {
# let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
# let local = listener.local_addr().unwrap().to_string();
# let node = std::sync::Arc::new(Node::new(Database::new(Config::default()), "pod-0".to_owned()));
# tokio::spawn(serve(node, listener, std::future::pending()));
# let client = Client::connect(ClientConfig::new([local.as_str()])).await?;
# client.create_index(&IndexDefinition::new("shop").prefix("item:").field(IndexField::numeric("price").sortable())).await?;
# for i in 0..5 {
#     client.hash_set(&format!("item:{i}"), &[("price", format!("{i}").as_bytes())]).await?;
# }
let options = SearchOptions::new().sort_by("price", Order::Asc).limit(0, 2);
let mut page = client.search("shop", "*", &options.clone().with_page_token()).await?;
let mut rows = page.documents.len();
while let Some(token) = &page.page_token {
    page = client.search("shop", "*", &options.clone().after(token)).await?;
    rows += page.documents.len();
}
assert_eq!(rows, 5);
# Ok(())
# }
```

A big aggregation is read in batches through a cursor; the server frees a cursor that sits idle for
five minutes:

```rust
use rations_client::{AggregateOptions, Client, ClientConfig, IndexDefinition, IndexField};

# use rations::db::{Config, Database};
# use rations_server::{serve, Node};
# #[tokio::main]
# async fn main() -> rations_client::Result<()> {
# let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
# let local = listener.local_addr().unwrap().to_string();
# let node = std::sync::Arc::new(Node::new(Database::new(Config::default()), "pod-0".to_owned()));
# tokio::spawn(serve(node, listener, std::future::pending()));
# let client = Client::connect(ClientConfig::new([local.as_str()])).await?;
# client.create_index(&IndexDefinition::new("shop").prefix("item:").field(IndexField::numeric("price"))).await?;
# for i in 0..5 {
#     client.hash_set(&format!("item:{i}"), &[("price", format!("{i}").as_bytes())]).await?;
# }
let options = AggregateOptions::new().load(&["price"]).sort_by(&[("price", rations_client::Order::Asc)], Some(100));
let mut cursor = client.aggregate_cursor("shop", "*", &options, Some(2), None).await?;
let mut rows = 0;
while let Some(batch) = cursor.next().await? {
    rows += batch.rows.len();
}
assert_eq!(rows, 5);
# Ok(())
# }
```

An `apply` or `filter` step that reads a field a document lacks ends the rows at that document. The call
succeeds, and `warnings` of the `AggregateResult`, or of the cursor's last batch, names the field (`SPEC.md`
section 4).

## Go

`go/client` is its own module, `github.com/zinde-ai/rations/go/client`, without cgo. Its calls take a
`context.Context`, and its options are structs (`SearchOptions`, `AggregateOptions`).

```go
// guide: connect and search
// target is "dns:///rations-headless.rations.svc:50051"
c, err := client.New(ctx, target, client.WithTimeout(2*time.Second))
if err != nil {
	return err
}
defer c.Close()

err = c.CreateIndex(ctx, client.IndexDefinition{
	Name:     "shop",
	Prefixes: []string{"item:"},
	Fields: []client.IndexField{
		{Name: "title", Type: client.TextField},
		{Name: "price", Type: client.NumericField, Sortable: true},
	},
})
if err != nil && !client.IsAlreadyExists(err) {
	return err
}
_, err = c.HashSet(ctx, "item:1",
	client.Field{Name: "title", Value: []byte("red shoes")},
	client.Field{Name: "price", Value: []byte("30")})
if err != nil {
	return err
}
found, err := c.Search(ctx, "shop", "red", &client.SearchOptions{SortBy: &client.SortKey{Field: "price"}})
if err != nil {
	return err
}
fmt.Println(found.Total, found.Documents[0].Key) // 1 item:1
```

To load many hashes, give them to `HashSetMany`, which saves a round trip for each hash. An entry that
`HashSet` would refuse is left out and reported, and the others are written:

```go
// guide: save many hashes
report, err := c.HashSetMany(ctx, []client.HashEntry{
	{Key: "item:1", Fields: []client.Field{{Name: "price", Value: []byte("30")}}},
	{Key: "item:2", Fields: []client.Field{{Name: "price", Value: []byte("20")}}},
})
if err != nil {
	return err
}
for _, r := range report.Rejected {
	fmt.Println(r.Key, "was not saved:", r.Reason)
}
fmt.Println(report.Written) // 2
```

An error says what to do:

```go
// guide: handle errors
_, err := c.IndexInfo(ctx, "missing")
switch {
case client.IsNotFound(err):
	// No such index: create it, or fix its name.
case client.IsUnavailable(err):
	// No pod answered, after the retries: reload what you need from your source of truth.
case err != nil:
	return err
}
```

Filters and a text take values as they are, so what a user typed needs no escape. A custom analyzer of
the index finds a title by the start of a word:

```go
// guide: filter and search a text
err := c.CreateIndex(ctx, client.IndexDefinition{
	Name: "goods",
	Fields: []client.IndexField{
		{Name: "brand", Type: client.TagField},
		{Name: "title", Type: client.TextField, Analyzer: "prefixes"},
		{Name: "description", Type: client.TextField, Languages: []client.FieldLanguage{
			{Code: "en", Analyzer: "english"}, {Code: "es", Analyzer: "spanish"},
		}},
	},
	Analyzers: []client.NamedAnalyzer{{Name: "prefixes", Definition: client.AnalyzerDef{
		Tokenizer: client.Tokenizer{Kind: client.EdgeNgramTokenizer, Min: 2, Max: 6},
		Filters:   []client.AnalyzerFilter{client.Lowercase},
	}}},
})
if err != nil {
	return err
}
_, err = c.HashSet(ctx, "goods:1",
	client.Field{Name: "brand", Value: []byte("a|b")},
	client.Field{Name: "title", Value: []byte("Search")},
	client.Field{Name: "description.en", Value: []byte("red shoes")})
if err != nil {
	return err
}
byTitle, err := c.Search(ctx, "goods", "", &client.SearchOptions{
	FieldFilters: []client.FieldFilter{client.TagFilter("brand", "a|b")},
	Text:         &client.TextQuery{Words: "sea", Fields: []string{"title"}},
})
if err != nil {
	return err
}
inEnglish, err := c.Search(ctx, "goods", "", &client.SearchOptions{
	Text: &client.TextQuery{Words: "shoe", Fields: []string{"description"}, Language: "en"},
})
if err != nil {
	return err
}
fmt.Println(byTitle.Total, inEnglish.Total) // 1 1

// Should words never change what is found: they move the documents that have them up.
_, err = c.HashSet(ctx, "goods:2", client.Field{Name: "description.en", Value: []byte("blue shoes")})
if err != nil {
	return err
}
blueFirst, err := c.Search(ctx, "goods", "", &client.SearchOptions{
	Text:   &client.TextQuery{Words: "shoes", Fields: []string{"description"}},
	Should: &client.TextQuery{Words: "blue", Fields: []string{"description"}},
})
if err != nil {
	return err
}
fmt.Println(blueFirst.Total, blueFirst.Documents[0].Key) // 2 goods:2

// The terms an analyzer makes of a text.
terms, err := c.Analyze(ctx, client.IndexAnalyzer("goods", "prefixes"), []byte("Sea"))
if err != nil {
	return err
}
for _, term := range terms {
	fmt.Println(string(term.Text)) // se, then sea
}
```

A page token reads a big search result page after page:

```go
// guide: read page after page
options := client.SearchOptions{
	SortBy:        &client.SortKey{Field: "price"},
	Limit:         &client.Limit{Count: 100},
	WithPageToken: true,
}
for {
	page, err := c.Search(ctx, "shop", "*", &options)
	if err != nil {
		return err
	}
	for _, document := range page.Documents {
		fmt.Println(document.Key)
	}
	if len(page.PageToken) == 0 {
		break
	}
	options.After = page.PageToken
}
```

To name a key prefix in place of an index, call `c.SearchPrefix(ctx, "item:", query, opts)` or
`c.AggregatePrefix`. `Index` of the result names the index that answered, and `IndexDefinition.Priority`
guides the pick. `AggregatePrefixCursor` gives the first batch; read the rest with `CursorRead` and the
index in `batch.Result.Index`.

A cursor reads a big aggregation in batches:

```go
// guide: read a cursor
cur, err := c.OpenCursor(ctx, "shop", "*", 500, &client.AggregateOptions{
	Steps: []client.Step{client.Load("price"), client.SortBy(100000, client.Asc("@price"))},
})
if err != nil {
	return err
}
defer cur.Close(ctx)
for {
	rows, err := cur.Next(ctx)
	if err == io.EOF {
		break
	}
	if err != nil {
		return err
	}
	for _, row := range rows {
		fmt.Println(row.Get("price").String())
	}
}
```

When a missing field ended the rows of an aggregation, `Warnings` of the `AggregateResult` says so; after
a cursor's last batch, `batch.Result.Warnings` or `cur.Warnings()` does.

Options of the Go client: `WithTimeout`, `WithMaxAttempts` (1 to 100), `WithBackoff`,
`WithResolveInterval`, `WithConnectTimeout`, `WithMaxMessageBytes`, `WithWaitForConnection`
and `WithDialOptions` (TLS credentials, interceptors). The Rust `ClientConfig` has the same
settings.
