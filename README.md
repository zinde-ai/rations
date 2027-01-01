# rations

> **Beta: not ready for production yet.** Rations is under active development. APIs, the gRPC contract,
> the snapshot format and behaviour can change without notice, and it has not had production use.
> Try it, and tell us what you find, but do not rely on it for data you cannot lose.

An in-memory search and aggregation engine for structured records. It is a **Rust library**, a **Go
library**, and a **gRPC server** you run on Kubernetes with Rust and Go clients.

You write hashes, define indexes over them, and search or aggregate with query strings such as
`@title:shoes @price:[10 40]` plus typed options. Full-text words and stems, tags, numbers, BM25
scores, highlighting, `group_by` pipelines with reducers, cursors, suggestions and per-key expiry
are supported (see [`docs/FEATURES.md`](docs/FEATURES.md)). Every write keeps the index exact: there
is no garbage collector and no stale entry. The query syntax comes from RediSearch. Rations is not
Redis and does not speak its protocol.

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
# Ok::<(), rations::Error>(())
```

The same in Go, and everything else (hashes, queries, options, aggregation): [`docs/GUIDE.md`](docs/GUIDE.md).

## Where to read

| You want to | Read |
|---|---|
| Use the embedded library (Rust, Go) | [`docs/GUIDE.md`](docs/GUIDE.md), [`go/README.md`](go/README.md) |
| Call a cluster from an app | [`docs/CLIENTS.md`](docs/CLIENTS.md) |
| Know what is supported, and its limits | [`docs/FEATURES.md`](docs/FEATURES.md) |
| Know what the product guarantees | [`docs/SPEC.md`](docs/SPEC.md) |
| Run it on Kubernetes | [`docs/OPERATIONS.md`](docs/OPERATIONS.md) |
| Scale a cluster: size it, add partitions by hand or let it grow by itself | [`docs/OPERATIONS.md`, "Scaling"](docs/OPERATIONS.md#scaling) |
| Try it in a browser, on one server or a cluster | [`docs/PLAYGROUND.md`](docs/PLAYGROUND.md) |
| Measure it | [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) |
| Know why a choice was made | [`docs/DECISIONS.md`](docs/DECISIONS.md) |
| Watch how it works: hashes, indexes, queries, ranking, aggregation, expiry, snapshots, the cluster and its limits | [`docs/knowhow/`](docs/knowhow/README.md): animations |
| See how it works, interactively | [`docs/knowhow/index.html`](docs/knowhow/index.html): open it in a browser |
| Change it (people and agents) | [`CLAUDE.md`](CLAUDE.md) |

Crate docs: `cargo doc --open -p rations`.

## Commands

`make help` lists all of them. The common ones:

```sh
make lint                # formatting, clippy, API docs
make test                # all tests; every change must pass both
make test-changed        # only the tests that your change can break
make playground-local    # web UI at http://127.0.0.1:8787 to try your own data on one real server (no Kubernetes)
make playground          # a cluster of real pods on minikube, to try failover; prints its URL
make bench               # library benchmarks (criterion)
make go-test             # Go library tests (needs Go and a C compiler)
make go-client-test      # Go client tests against real server processes
```

## How it is built

[agentx](https://github.com/zinde-ai/agentx) builds one task per run: `agentx "What should change"`.
Its setup is `agentx.config.json` and `.agentx/agents/`.

## License

Rations is licensed under the [MIT license](LICENSE-MIT) or the
[Apache-2.0 license](LICENSE-APACHE), at your choice.
See [third-party notices](THIRD-PARTY-NOTICES.txt) for software from other authors.
