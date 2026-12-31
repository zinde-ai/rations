# Rations for Go

The Rations search engine as a Go library. The Rust engine runs inside your process (cgo): no
server, no network. Method and type names are those of the Go client (`go/client`), without the
`context.Context`, so code moves between the embedded engine and the client.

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
e.HashSet("item:1", rations.Field{Name: "title", Value: []byte("red shoes")},
    rations.Field{Name: "cat", Value: []byte("shoes")}, rations.Field{Name: "price", Value: []byte("30")})

sortBy := rations.Asc("price")
found, _ := e.Search("shop", "@cat:{shoes}", &rations.SearchOptions{
    SortBy: &sortBy,
    Limit:  &rations.Limit{Offset: 0, Count: 10},
})
rows, _ := e.Aggregate("shop", "*", &rations.AggregateOptions{Steps: []rations.Step{
    rations.GroupBy([]string{"@cat"}, rations.Reduce("SUM", "total", "@price")),
}})
```

`SearchOptions` and `AggregateOptions` have the fields and the step builders of the client (`Load`,
`GroupBy`, `Reduce`, `Count`, `Apply`, `Filter`, `SortBy`, `LimitRows`, `Asc`, `Desc`). A search
returns either a list of fields (`ReturnField{Name: "price"}`) or one field under another name
(`ReturnField{Name: "price", Alias: "cost"}`), not a mix. `AggregateCursor`, `CursorRead`,
`CursorDelete` and `CursorSweep` read a large aggregation batch by batch. `WithPageToken` and `After`
read a large search result page after page (`docs/GUIDE.md`, "Reading page after page").

`FieldFilters` (`TagFilter`, `RangeFilter`) and `Text` search without a query string, so a value needs
no escape; `Should` is a text whose words only raise the score. A text field may name an analyzer (`IndexField.Analyzer`), a built-in one or a custom one of
`IndexDefinition.Analyzers`, and may hold several `Languages`. `Analyze` returns the terms an analyzer
makes of a text. The time a regex tokenizer takes has no limit: at worst it is quadratic in the length
of the text.

Hashes (`HashSet`, `HashSetMany` for a bulk load, `HashGet`, ...), keys (`Delete`, `Exists`,
`ListKeys`, `Expire`, `ExpireAt`, `TTL`, `Persist`), indexes (`CreateIndex`, `AlterIndex`,
`DropIndex`, `ListIndexes`, `IndexInfo`), aliases, tag values, suggestions (`SuggestAdd`,
`SuggestGet`, ...), search, aggregation and cursors are all typed.

## Build

You need Go 1.22+, Rust (see `rust-version` in the workspace `Cargo.toml`) and a C compiler.

```sh
make go-build   # cargo build --release -p rations-ffi  ->  target/release/librations_ffi.a
make go-test    # go vet and go test in this directory
```

The module links `target/release/librations_ffi.a` (Linux and macOS). To link another build of
the library, set `CGO_LDFLAGS`. Close every `Engine`; `rations.LiveObjects()` reports what the
native library still holds (0 when everything was freed).

The analyzer `chinese` is not in that build, and its name is refused. To have it, build the library with
its Cargo feature: `cargo build --release -p rations-ffi --features chinese`. It adds a dictionary of
about 3 MB.

The analyzers `japanese` and `korean` are left out in the same way: add their Cargo features (`--features
chinese,japanese,korean`). They need a dictionary each, which is a folder of files (`lindera-ipadic` and
`lindera-ko-dic`; the guide says where they come from). Name the directory that holds them:

```go
e, err := rations.NewWithOptions(rations.Options{DictionaryDir: "/usr/share/dictionaries"})
```

The C API lives in `crates/rations-ffi` (header in `include/rations.h`), the only crate that uses
`unsafe`.

## License notices

A program built with this library contains the Rust engine, the Rust crates the engine uses and the Rust standard
library, and the licenses of most of them ask that their notices go with the program. `THIRD-PARTY-NOTICES.txt` at
the root of the repository has all of them, also those of the stopword lists and of the dictionary of `chinese`:
ship it with your program. It covers every Cargo feature on Linux and macOS, and also lists the crates that only
the server uses.
