# Go client for a Rations cluster

`github.com/zinde-ai/rations/go/client` (Go 1.24 or later) calls the typed gRPC API of `rations-server` pods. It is
pure Go (no cgo) and is its own module, so a program that only talks to a cluster does not need
the Rust library. To embed the engine in the process instead, use the sibling module
`github.com/zinde-ai/rations/go` (see `../README.md`).

```go
c, err := client.New(ctx, "dns:///rations-headless.default.svc:50051")
if err != nil { /* ... */ }
defer c.Close()

_, err = c.HashSet(ctx, "item:1", client.Field{Name: "title", Value: []byte("red hat")})
```

- **Calls.** Indexes, aliases and tag values (`CreateIndex`, `IndexInfo`, `TagValues`, ...), hashes
  and keys (`HashSet`, `HashSetMany` for a bulk load, `HashGet`, `Delete`, `Expire`, ...), `Search`
  and `Aggregate` with option structs, cursors (`OpenCursor` returns a `Cursor` with `Next`, `Warnings`
  and `Close`) and suggestions (`SuggestAdd`, `SuggestGet`, ...). Names follow the embedded library in
  `../rations.go`; every call takes a `context.Context`.
- **Balancing.** The client keeps a connection to every pod the name resolves to and spreads calls
  over them (gRPC `round_robin`). Any pod answers any call. The name is resolved again every
  30 seconds (`WithResolveInterval`), so pods that came and went are found.
- **Retries.** A call that failed with `UNAVAILABLE` is tried again (at most `WithMaxAttempts` tries, 20 by
  default) when that is safe: reads and writes that give the same result when repeated. The tries go on for at least
  4 seconds, so during a failover these calls only take longer. A write
  that would count twice (`HashIncrement`, `HashSetIfAbsent`, `CreateIndex`, ...) is not repeated once it may have
  reached a pod, so it can fail then. See the package documentation.
- **Timeouts.** Every call gets `WithTimeout` (10 seconds) unless its context has a deadline. If the cluster stays
  down, the error comes after up to that time. For a quick error set fewer tries, such as `WithMaxAttempts(4)`.

## Development

```sh
make go-client-proto        # regenerate pb/ from crates/rations-proto/proto (pinned plugins)
make go-client-proto-check  # fail if pb/ is not what the proto file generates
make go-client-test         # builds rations-server, then runs the tests against real pods
```
