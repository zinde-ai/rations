# Decisions

Choices the owner made or accepted, and choices Claude picked, that the code alone does not explain. Each says
what holds today and why. The rule itself lives in `docs/SPEC.md`; the old per-task history of
this file is in git (`git log -p -- docs/DECISIONS.md`).

**To add one:** follow `CLAUDE.md`, "Open questions", then record it here as `**Decided (owner, YYYY-MM-DD):**`
or, with the reason, `**Decided (picked by Claude, YYYY-MM-DD):**` under the right heading, and put the rule
in `docs/SPEC.md`. The owner may change any pick.
A decision that stops holding is deleted or rewritten, not kept beside its replacement.

## Direction

- **Decided (owner, 2026-12-25):** Claude answers open questions itself with the solution it recommends, builds it
  and lists its picks; the owner no longer answers each one before the build.
- **Decided (owner, 2026-12-21):** Rations is a standalone search engine, not a Redis replacement.
  It ships as a Rust library and a Go library, and keeps most search, aggregation and hash
  features with the usage of Redis Search. It has no Redis protocol, no Redis client compatibility,
  and no Redis comparison in tests or benchmarks. gRPC is the only network protocol. The server,
  cluster, Helm chart and playground stay. The library takes Redis-style query strings plus typed
  options. The crate and module names stay `rations`.
- **Decided (owner, 2026-12-21):** the Go library embeds the Rust engine through cgo. The one FFI
  crate, `crates/rations-ffi`, may use `unsafe` (every block has a `// SAFETY:` comment); every
  other crate forbids it.
- **Decided (owner, 2026-12-21):** the rename sweep covers names, config, docs and messages, not
  every comment. A short comment crediting Redis Search as the origin of a behaviour may stay.
  Reserved collections are `__rations_*`; data under the old `__redis_*` names is not migrated
  (pre-release).
- **Decided (owner, 2026-12-22):** apps in Kubernetes reach the server through the Rust and Go
  client libraries. The embedded libraries stay, for tests and as an in-process cache.
- **Decided (owner, 2026-12-23):** Rations is a search layer beside the application's own store (a
  database, files, an event log), not the store itself. An acknowledged write may be lost after a
  failure (`docs/SPEC.md` §8.1) and the app reloads from its source of truth. A durable mode is not
  planned.
- **Decided (owner, 2026-12-23):** a hash stays flat: field names map to byte values, and a `tag`
  field holds several values. There is no nested document or array type. An app flattens a nested
  document before it writes it (`docs/GUIDE.md`, "Hashes").
- **Decided (owner, 2026-12-23):** no client beyond Rust and Go for now. Another language may come
  later, once the API has settled.
- **Decided (owner, 2026-12-30):** the copyright holder of Rations is Ahmet Aşık, spelled like this.
- **Decided (picked by Claude, 2026-12-30):** how the licenses "MIT OR Apache-2.0" are shipped. `LICENSE-MIT`
  and `LICENSE-APACHE` are at the top of the repository, and every image holds both in `/usr/share/doc/rations/`,
  because the third-party notices are there. The copyright year is 2026 only, because the first commit is from
  November 2026. The Apache text stays word for word, with the placeholder in its appendix, because that is the
  standard form that tools recognise; only `LICENSE-MIT` names the copyright holder.
- **Decided (picked by Claude, 2026-12-30):** the notices of the Rust standard library, which is compiled into every
  binary, are one entry of `THIRD-PARTY-NOTICES.txt`, after the crates, with plain texts from the `rust-docs`
  component of the toolchain.
  - The file is made from the stable toolchain that runs `make notices`, and the entry names its version, because
    `rust-toolchain.toml` and the images both follow stable: no fixed version would stay right, and pinning one is
    the owner's choice. `make notices` is run again after a new Rust release.
  - `make test` does not compare that version with the installed one, because every Rust release would otherwise
    break the tests without a change here.
  - Only the crates in the library are listed: those that the toolchain has a `lib*.rlib` of, without Rust's own,
    with `_` and `-` taken as equal. `COPYRIGHT-library.html` also lists crates that only Rust's tools use, some
    under the LGPL, so taking all of them would say something untrue. `libm` is added by name, because its source
    is part of `compiler_builtins`. A crate that no page has stops the script.
  - A crate that `COPYRIGHT-library.html` lacks (`addr2line`) is taken from `COPYRIGHT.html` beside it.
  - Crates are named without versions, and have the texts of every version on the page, because the rlib files do
    not say the version.
  - `rust-src` has exact versions but is not used, because `rust-toolchain.toml` does not ask for it.
  - The part of `COPYRIGHT-library.html` about the in-tree files is one notice, and each license that it names adds
    its text from `licenses/`.

## API names

- **Decided (owner, 2026-12-22):** no public API takes or shows Redis command words: not the Rust
  and Go libraries, the C API, the gRPC service, the clients, the docs or the playground. The query
  string syntax (`@cat:{shoes} @price:[10 20]`) and the aggregate expression language stay.
- **Decided (owner, 2026-12-22):** names. Hashes: `hash_set`, `hash_get`, `hash_get_many`,
  `hash_get_all`, `hash_remove`, `hash_set_if_absent`, `hash_has`, `hash_len`, `hash_field_names`,
  `hash_field_values`, `hash_field_len`, `hash_increment`, `hash_increment_float`,
  `hash_random_fields`, `hash_fields_matching` (Go and gRPC: `HashSet`, `HashGet`, ...). Keys:
  `delete`, `delete_many`, `list_keys`; `exists`, `expire`, `expire_at`, `ttl`, `persist` stay.
  Indexes: `create_index` (takes an `IndexDefinition`), `alter_index`, `drop_index`, `list_indexes`,
  `index_info`, `add_alias`, `update_alias`, `delete_alias`, `tag_values`. Suggestions:
  `suggest_add`, `suggest_get`, `suggest_delete`, `suggest_len`. Cursors: `cursor_read`,
  `cursor_delete`, `cursor_sweep`. Typed option names (`no_content`, `with_scores`, `in_keys`,
  reducer names) stay.
- State of `delete_many`: only the Rust client has it. The Rust library and the C API have `delete`
  for one key, and `Delete` in Go takes several keys.
- **Decided (owner, 2026-12-22):** the Go library mirrors `go/client` (same names and types, no
  `ctx`, its own copies of the types, no grpc). `Expire` takes a `time.Duration`.
- **Decided (owner, 2026-12-22):** pods keep a private, hidden word wire between each other
  (`Internal.Forward`, library module `rations::wire`, `#[doc(hidden)]`). It is not part of any
  public API. Retyping it is separate work if wanted.
- **Decided (owner, 2026-12-22):** the C API has one typed `rations_call` with a compact binary
  request per operation, documented in `rations.h`.
- **Decided (owner, 2026-12-22):** tests that only prove word syntax (arity, an unknown option word,
  a repeated clause) may be deleted. Each deletion is listed in its PR with the typed test that
  covers the behaviour, and the FEATURES row changes in the same PR.
- **Decided (owner, 2026-12-22):** error texts a typed call can produce name no command or option
  word; texts only the private word wire can produce may keep them. Docs name features by typed
  operation and option, with one sentence crediting RediSearch for the query syntax. Options that
  change nothing (`NoFields`, `NoFreqs`, `MaxTextFields`) stay under typed names, and
  so does `NoHl`, with which `highlight` marks no word. Removing them is a separate decision.
- **Decided (owner, 2026-12-23):** three things only command words could do are dropped: hash field
  names that are not UTF-8, the index option that asked to leave out the hashes that already exist,
  and a scorer name on an aggregation. The last two changed nothing.

## Network API and clients

- **Decided (picked by Claude, 2026-12-30):** the code of a failed call is decided where the error is made, with the
  words for a kind of error that pods put first already, and no new one; where that is not possible, only the
  fixed part of a message is matched. Reason: a text that repeats names of the request can never be searched safely.
- **Decided (picked by Claude, 2026-12-30):** replies of an older pod without such a word are still read as well as
  before, and a pod's reply stays readable for an older pod. Reason: during an upgrade both versions run side by side.
- **Decided (picked by Claude, 2026-12-30):** a broken connection is told apart from a pod's own `INTERNAL` by what
  tonic attaches to the status (an error source, or its known transport texts), not by the code alone. Reason: tonic
  uses `UNKNOWN`, `CANCELLED` and `INTERNAL` for a broken connection, and a pod uses `INTERNAL` for its own faults.
- **Decided (picked by Claude, 2026-12-30):** a `CANCELLED` status with the text `Timeout expired` is
  `DEADLINE_EXCEEDED`, not `UNAVAILABLE`. Reason: tonic reports its own deadline this way, and the clients must not try
  such a call again.
- **Decided (picked by Claude, 2026-12-30):** a write whose connection between pods broke is `UNAVAILABLE` although it
  may have been applied. Reason: `SPEC.md` §8.3 promises this for writes in flight, and the clients send only
  repeatable writes again.
- **Decided (owner, 2026-12-22):** the API is typed: one gRPC call per search, aggregation, hash,
  index and suggestion operation on the `Rations` service. There is no generic call that takes a
  command as words (see "API names"). Choices made by the plan and open to
  change: queries stay Redis-style strings with typed options; values are bytes (numbers as decimal
  text); typed responses carry no partition generations (the `Data` service does); the typed calls
  run through the private word encoding that pods also forward to each other.
- **Decided (owner, 2026-12-22):** clients connect to the **headless** client Service, which lists
  ready pods only, and balance calls themselves (the ClusterIP Service balances connections, not
  calls). The clients are not topology-aware (they do not send a key to its owning partition);
  build that only if a benchmark shows the extra hop matters.
- **Decided (owner, 2026-12-23):** one retry rule for both clients. One deadline covers the whole
  call: when it passes the caller gets `DEADLINE_EXCEEDED` and nothing is tried again. Before it,
  reads and repeatable writes are tried again on `UNAVAILABLE`; `suggest_add` without `incr` is
  repeatable (it gives the same score twice). Counting writes (`hash_increment`,
  `hash_set_if_absent`, index creation, cursor create and read, `suggest_add` with `incr`) are never
  retried once the request may have left.
- **Decided (owner, 2026-12-23):** while a master leads, reads, searches and aggregations go to it unless the
  caller allows a replica (`REPLICA_OK`). Adding replicas spreads search load only for callers that
  allow it; `docs/OPERATIONS.md` says so.
- **Decided (owner, 2027-01-01):** while the master of a partition is away, a replica may answer all its reads,
  with no change in the apps. Such an answer may miss the last writes. Reads go to the new master as soon as it
  leads.
- **Decided (picked by Claude, 2027-01-01):** a pod looks for the master first and asks a replica only when it
  found none, and the replica must itself have lost its master. Asking the nearest pod would be faster for some
  reads, but then an app could miss its own write while all is well.
- **Decided (picked by Claude, 2027-01-01):** before a replica is asked, every pod that gave no answer to the
  read gets a health check, and 0.5 s to answer it. A master that was out of reach for a moment and is now busy
  with the read would otherwise be passed over, and its replica may not have the newest confirmed write. The read
  itself cannot show this, because it may take long for good reasons. Any answer counts as a sign of life: a pod that
  does not lead refuses the read by itself.
- **Decided (picked by Claude, 2027-01-01):** only the newest health check of a pod counts while a pod looks for
  the master. The result of an older one, good or bad, is ignored, because it says nothing about the connection that
  came after it. Otherwise a master whose connection broke for a moment could be passed over.
- **Decided (picked by Claude, 2027-01-01):** a health check whose connection breaks is sent again, every 10 ms and
  within the same 0.5 s. A check can go out on a connection that is just ending, and its failure then says nothing
  about the pod. A refused connection is not tried again, so a pod that is gone holds up no read. The cost: a pod
  that takes connections and closes them at once holds up a read for 0.5 s, as a silent one does.
- **Decided (picked by Claude, 2027-01-01):** a health check that was sent runs to its end, at most 0.5 s, also when the
  read has its answer before that. A pod closes a connection on which many calls are cancelled, and with many
  reads at once the cancelled checks would cut off a master that is just back.
- **Decided (picked by Claude, 2027-01-01):** the pod that asks says in its request that it found no master, and
  only then a replica answers a `MASTER` read. A replica alone cannot know whether another pod still reaches the
  master. A pod of an older version ignores the remark and refuses, so an upgrade needs no order.
- **Decided (picked by Claude, 2027-01-01):** that a replica lost its master is a state of its own, next to in
  sync. Were it to count as in sync, it would change write acks and who may take over, and an acknowledged write
  could be lost.
- **Decided (picked by Claude, 2027-01-01):** a replica that lost its master stays ready. The client Service
  lists only ready pods, so with all replicas of a partition unready a client could find no pod of it, in a
  cluster of one partition none at all.
- **Decided (picked by Claude, 2027-01-01):** a replica that is cut off from a master that lives stops to answer
  after one lease duration, which it knows from the renewals it still sees. Otherwise its answers would grow
  older without an end. Earlier it cannot tell this from a dead master, and a new term gives it that time again
  to find the new master.
- **Decided (picked by Claude, 2027-01-01):** a replica that a master feeds is not cut off, however long it takes to
  catch up. It counts as fed from the first message of the master until that stream ends. A stream that goes silent
  is closed after about 5 s, so a dead connection does not keep the replica ready for good.
- **Decided (picked by Claude, 2027-01-01):** if the master that fed a replica is lost before the replica caught up,
  the lease duration counts anew from that loss, because the replica did hear from the master until then. The cost: a
  replica whose stream breaks again and again, but each time brings a message, stays ready.
- **Decided (picked by Claude, 2027-01-01):** if no replica may take over, the replicas go on answering reads
  until a pod leads or they must replace their data. Old answers are of more use than none, and nobody can write
  meanwhile.
- **Decided (picked by Claude, 2027-01-01):** pods ping the connections to each other after 2 s of quiet and
  wait 3 s for the answer. Without it a read waited for a pod whose node is gone until the client's deadline.
  Shorter times would cut off a pod that is only busy. A pod lost that way holds up later reads for at most
  0.5 s. A write to it fails and is not sent again, because it may have been applied.
- **Decided (picked by Claude, 2027-01-02):** both clients make up to 20 tries by default, with a first wait of
  50 ms that doubles up to 500 ms. The waits add up to between about 4.1 s and 8.25 s, because each is shortened by up
  to half at random. That outlasts a failover of under 3 s and normally still ends before the limit of 10 s. The cost:
  if the cluster stays down, an app gets the error after up to 10 s.
- **Decided (picked by Claude, 2027-01-02):** the number of tries stays the setting, and there is no option for a
  retry time. Both clients have this setting, and the time limit of the call bounds the total.
- **Decided (picked by Claude, 2027-01-02):** when the deadline passes during the tries, the text of
  `DEADLINE_EXCEEDED` also says why the last failed try failed. With slow tries a long outage ends in this code and not in
  `UNAVAILABLE`, and the app can still see the cause.
- **Decided (picked by Claude, 2027-01-02):** the Go client makes every try itself and gives gRPC no retry policy.
  gRPC for Go makes at most 5 tries, does not try a call again once its answer has begun, and does not say why the last
  try failed when the time is over. `WithMaxAttempts` takes up to 100, which only guards against a typing mistake.
- **Decided (picked by Claude, 2027-01-02):** an interceptor that an app gives the Go client runs once for each call, not
  for each try. With up to 20 tries it would otherwise count one call many times.
- **Decided (picked by Claude, 2027-01-02):** the failover test of the Go client brings a master back on the same address
  instead of electing one. The server elects only through Kubernetes, and the Go tests run plain processes. The
  client sees the same: `UNAVAILABLE` for about 3 s, then a master.
- **Decided (picked by Claude, 2027-01-01):** a replica that answers for the master checks the slots like every
  pod, and a read whose slots are in doubt fails with `UNAVAILABLE`. A missing answer can be tried again; a
  search that finds a record twice or not at all looks right and is wrong.
- **Decided (picked by Claude, 2027-01-01):** the test that kills a master under constant reads also measures
  how long no master led. Without that it would pass if the failover were so quick that no read came in between.
- **Decided (picked by Claude, 2026-12-25):** an error text is sent in at most 4,096 bytes, counted
  percent-encoded. It travels in a header, and a client refuses a reply whose headers are over its limit
  (16 KiB in the Rust client, 8 KiB by default in gRPC for Java), so a request with a very long name got
  neither the code nor the text. 4,096 leaves room for the other headers. The middle is cut, not the end,
  because what is wrong stands before the name in some texts and after it in others, and a client may read
  the word a text starts with. Every pod cuts the finished reply, so all calls have it, and the code is
  chosen before.
- A pod accepts replies of up to 1 GiB from another pod (a partition's share of a query travels in
  one message). Clients' own messages keep tonic's 4 MiB limit.

## Search

- **Decided (picked by Claude, 2026-12-31):** use `unicode-normalization` as a direct engine dependency
  for canonical decomposition. It was already in the lockfile.
- **Decided (picked by Claude, 2026-12-31):** English runs lowercase, English stopwords, accent folding,
  and English stemming in that order. `standard` and `no_stem` omit stemming. Custom filters run in
  the order listed so `thé` can survive the English stopword check.
- **Decided (picked by Claude, 2026-12-31):** folding alone preserves case, including uppercase
  expansions, and preserves unrelated scripts and invalid input.
- **Decided (picked by Claude, 2026-12-31):** apply pattern checks per field and count the folded
  characters. Keep `matched_terms()` tag-only to preserve its contract.
- **Decided (picked by Claude, 2026-12-31):** append gRPC filter value 4 and embedded Go/C value 3
  to preserve existing numbers. Snapshot and log definitions use the name so earlier readers
  reject a filter they cannot run.
- **Decided (picked by Claude, 2026-12-31):** expose the filter through the engines, clients, gRPC and
  playground in one change. Describe mixed-version results and wait for every pod to support
  custom folding before using it.
- **Decided (picked by Claude, 2026-12-31):** compare the benchmarks of indexing a hash and of searching
  a word before and after on the same machine and workload, so the 3% limit can be checked.
- **Decided (picked by Claude, 2026-12-31):** a score counts `café` and `cafe` once over a field that folds
  accents and one that keeps them, as it does for two spellings in different case. Without it the folding
  field would raise the score of records that have the word in both.
- **Decided (picked by Claude, 2026-12-31):** a gram tokenizer folds accents before it cuts a word. Cutting
  first never makes the pieces of `strasse` from `straße`, as `ß` is one character until it is folded.
- **Decided (picked by Claude, 2026-12-31):** a stopword filter listed before `fold_accents` reads a gram as
  the text has it, so `thé` stays findable in a gram field. The query for a longer word leaves such a gram
  out when it has others: `theatre` has no `the`, and `théatre` has to find it.
- **Decided (picked by Claude, 2026-12-31):** fold the values and patterns of the Rust library's
  collection filters too. Without it `Filter::eq` with `café` would not find a stored `café` in a
  word field that folds accents.

- **Decided (owner, 2026-12-15):** full-text search was built in phases, words first. A new `text`
  field is matched by its **words**, in any case, replacing whole-value matching (keeping both cost
  about 40% more memory per record). An index created before that keeps whole-value matching until
  it is created again. `tag` fields match whole tokens (case-insensitive unless `case_sensitive`).
- **Decided (owner, 2026-12-22):** the `regex` crate is a dependency of the engine, used by the
  `regex_split` and `regex_capture` tokenizers. Patterns use its syntax (no look-around, no
  back-references). One match takes time linear in the text; all the matches of a text can take
  longer (next entry). `regex-syntax` (the parser of the same project) is a dependency too, to refuse
  a pattern that can match the empty string.
- **Decided (owner, 2026-12-23):** the time a regex analyzer takes on one text has no limit; the docs
  say what it can cost. One match takes time linear in the text, but the tokenizers walk over all the
  matches of a text, which takes at worst quadratic time (`a[^b]*b|a` on a long run of `a`). Only who
  defines an index or calls `analyze` writes patterns.
- **Decided (owner, 2026-12-15):** stemming is English unless an index or a field names another language
  (`rust-stemmers`, Snowball). Another `language` of a search, and a hash field that names the language of its
  document, are refused until the owner asks for them. The owner has asked for the `language` of an index.
- **Decided (picked by Claude, 2027-01-02):** the language of an index means the built-in analyzer of that name, for each
  indexed `text` field without `analyzer`, `no_stem` or `languages`. Stems, stopwords, highlights and scores then work
  as for a field that names the analyzer, with no second set of rules.
- **Decided (picked by Claude, 2027-01-02):** `chinese`, `japanese` and `korean` are languages of an index too, although they
  have no stems: a user expects every language that an analyzer has. If the build or the dictionary lacks one,
  creating the index fails at once, also without a `text` field, and not at a later alter.
- **Decided (picked by Claude, 2027-01-02):** the definition keeps the language, in lower case, so that fields added later
  follow it. It is written only when it is not English, so every other definition keeps its bytes.
- **Decided (picked by Claude, 2027-01-02):** a field gets the analyzer of the language when it is created or added. On the
  server the added fields get it from the stored definition before they are compared with those of a partition;
  otherwise an alter that is sent again would not see that a partition is done.
- **Decided (picked by Claude, 2027-01-02):** a pod of an earlier version refuses a definition with another language, as it does
  for a new filter, and does not read it wrongly as English.
- **Decided (picked by Claude, 2027-01-02):** `no_stem` stays `standard`, with English stopwords, in an index with another
  language. It is defined so, and another meaning would need one more analyzer for each language.
- **Decided (picked by Claude, 2027-01-02):** an unknown language of an index keeps the error
  `the language klingon is not supported by Rations`, which callers may know.
- **Decided (picked by Claude, 2027-01-02):** `GetIndex` shows `spanish` for a field that got it from the index, and still no
  analyzer for a field of an English index that names none. Replies about existing indexes stay as they were.
- **Decided (owner, 2026-12-22):** more languages come after English works end to end, with ready-made
  libraries: first Spanish, German, French, Italian, Portuguese, Russian and Turkish, then Chinese,
  Japanese, Korean and, if a good library exists, Hindi. A specific new library was to
  be put to the owner by name first. That is an open question like the others since the owner's decision of
  2026-12-25 (see "Direction"): Claude picks it and names it, with its license and size, in the report.
- **Decided (picked by Claude, 2026-12-25):** stemming stays on `rust-stemmers` 1.2.0 for every language it
  has, Turkish included. It is generated code with no `unsafe`, and no other library is clearly better in
  both upkeep and correctness.
  - Its releases 1.3.0 and 2.0.0 came out on 2026-12-25, hours before this comparison, after seven years
    without one. A release that new is not taken. `Cargo.lock` holds 1.2.0, and the test
    `schema.rs::english_stems_are_unchanged` guards the English stems.
  - 2.0 follows newer Snowball rules, as `snowball_stemmers_rs` and `waken_snowball` do. They give common
    English words another stem (`university`, `organization`, `added`), so English searches would match
    differently. Those two are young and have one owner each.
  - The price: some German forms (`-et`, `-eln`, `-erin`) and Swedish ones (`-et`) are not cut, which newer
    Snowball does. The library knows the Romanian `ş` and `ţ` only, so the correct letters `ș` and `ț` are
    written that way before the stopword lookup and stemming.
  - Greek is not built in: the Greek stemmer of 1.2.0 panics on some words (`ισαισα`, `θβαρετε`), a wrong
    slice that 1.3.0 guards. Claude chose on 2026-12-25 to leave it out, so that the other 15 languages do not
    wait for it. It can come with 2.0, once that is a dependency for Hindi, with its
    checks unchanged.
  - If a language needs the newer rules, it takes `rust-stemmers` 2.0 beside 1.2, as Hindi does below;
    `snowball_stemmers_rs` is the way out if 2.0 proves bad.
- **Decided (picked by Claude, 2026-12-25):** the stopwords of a new language are a list copied into the
  engine, with its source and license notice beside it; no crate is added. English keeps its 33 words.
  - The source is `github.com/snowballstem/snowball-stopwords` (BSD-3-Clause) at commit `784a0c1`:
    Spanish, German, French, Italian, Portuguese, Russian, Danish, Dutch, Finnish, Hungarian, Norwegian
    and Swedish. The lists are short, hold grammar words only and come from the project of the stemmers.
  - Snowball has no list for Turkish, Arabic, Greek, Romanian and Tamil. These come from Apache Lucene
    (Turkish, Greek and Tamil Apache-2.0; Arabic and Romanian BSD, by Jacques Savoy):
    `lucene/analysis/common/src/resources/org/apache/lucene/analysis/<language code>/stopwords.txt`. The
    release tag stands beside each copied list. The Greek list has no accents and writes `σ` for a final `ς`, so a
    Greek word is looked up in that form.
  - The `stop-words` crate (MIT or Apache-2.0) is not used. Its default lists (Stopwords ISO) are two to
    five times as long for the first languages, drop words people search for (German `uhr`, Spanish
    `mayor`), and have broken letters in Turkish. Its NLTK lists are nearly the
    Snowball ones, state no license of their own, and lack `bir` in Turkish.
- **Decided (picked by Claude, 2026-12-25):** the Asian languages use two segmentation libraries and one
  stemmer. Code and dictionaries were compared on license, upkeep, size, memory, speed and a fixed set of
  searches.
  - **Chinese:** `jieba-rs` 0.12 with its built-in dictionary, in its search mode, which also gives the short
    words inside a long one. Code and dictionary are MIT, and it needs no file. The dictionary is packed with
    zstd (BSD-3-Clause, a part BSD-2-Clause) by `include-flate` (Apache-2.0); both are compiled in too. The dictionary knows
    traditional characters less well than simplified ones; jieba's larger one does better but takes 82 MiB
    of memory in place of 16. `lindera` was the best on traditional text, but both its Chinese dictionaries
    hold data under a Creative Commons share-alike license, which is not wanted in an MIT or Apache product.
  - **Japanese and Korean:** `lindera` 7, segmenter only (`default-features = false`, with `mmap`), with
    IPADIC (its own permissive license, notice required) and with ko-dic (Apache-2.0) in `normal` mode, and
    each Japanese noun again by itself in `decompose` mode. Both give the part of speech, which drops the
    particles; IPADIC gives the base form of a verb, and ko-dic cuts off its endings. `vibrato` finds the
    same words but holds the whole dictionary on the heap (57 and 106 MiB) and publishes less often.
    `lindera` has one main author; both libraries read the MeCab format, so `vibrato` is the way out.
  - **Hindi:** the Hindi stemmer of `rust-stemmers` 2.0, with the stopword list of Apache Lucene (BSD, by
    Jacques Savoy). Hindi has spaces, so no segmenter is needed. 1.2 has no Hindi, so 2.0 is a second,
    renamed dependency; every other language stays on 1.2. It is taken once the release is at least 14 days
    old, and after the published crate was compared with the project's repository at that tag.
  - Not used: `icu_segmenter` gives no base forms and leaves Korean particles on the word. `charabia` hides
    the part of speech and the base form, and is tied to older versions of `lindera` and `jieba-rs`.
- **Decided (picked by Claude, 2026-12-25):** how the Asian languages are shipped:
  - Cargo features `chinese`, `japanese` and `korean` of `rations`, off by default and passed on by
    `rations-ffi` and `rations-server`. Without them neither code nor dictionary is in the build. Hindi is
    always there: its stemmer adds under 0.1 MB to a program and has no dictionary.
  - The Chinese dictionary is in the build (3 MB in the server). The Japanese and Korean ones (48 and 86 MB)
    are files: the folders `lindera-ipadic` and `lindera-ko-dic` as the zip files of the `lindera` release
    unpack, in one directory the app names. They are mapped, so memory holds the pages in use and the system
    can take these back. Built in, they would be in every test binary, and the build would download them
    itself and compile a TLS library for that.
  - The server image has the code of all three languages (3.5 MB) and no dictionary file; who wants
    Japanese or Korean mounts the directory or adds it in an image of their own. The Go library has what
    `librations_ffi.a` was built with: the features are given to that `cargo build`, and the app names the
    directory.
  - The notices of the jieba dictionary, `jieba-rs`, zstd and `include-flate` are in `THIRD-PARTY-NOTICES.txt`, in
    the repository and in every image. An app built with `chinese` must carry it too.
- **Decided (picked by Claude, 2026-12-25):** a stored index whose analyzer this build lacks, or whose
  dictionary is missing: the database refuses to open, and a replica does not take the copy. The error names
  the index, the analyzer and what is missing. It is not `CorruptSnapshot`, and an older snapshot is never
  loaded in its place, because the file is good and an older one loses writes. `standard` is not used
  instead, because searches would then miss documents without a word about it. A master that restores from S3 keeps to
  this too: it stays `restoring`, says why in `restoreNote`, tries again and leaves the store as it is.
- **Decided (picked by Claude, 2026-12-25):** a dictionary of another version is accepted when a database
  opens. Indexes are not stored; they are rebuilt from the records on load, so all their words come from the
  dictionary that is there.
- **Decided (picked by Claude, 2026-12-25):** a master and a replica with different dictionaries are accepted,
  because refusing would stop every rolling update. Until the update is done, the pods may cut a text
  differently and so find different documents. Each pod logs its dictionaries and their versions when it
  starts; the pods do not compare them, which would need a new field between them for a rare case.
- **Decided (picked by Claude, 2026-12-25):** a replica that gets a new index over the log whose analyzer or
  dictionary it lacks stops applying the log and is not ready, with the same error as on open. Going on
  without the index would let it become a master that has lost it.
- **Decided (picked by Claude, 2026-12-25):** the short words inside a long Chinese word take the position of
  the long word, as a stem takes that of its word. So a phrase, `slop` and `in_order` count the long word once.
  A query looks for the long words only: a document with one has the short ones inside too.
- **Decided (picked by Claude, 2026-12-25):** `chinese` leaves out a word with the tag of a particle (`y`, and all
  that start with `u`) only if it is one character. The dictionary gives these tags to some longer words that
  say something too (`丟了`, lost; `笼罩着`, covering), and a search for those would find nothing.
- **Decided (picked by Claude, 2026-12-25):** in `chinese` a letter that is neither Chinese nor ASCII (`é`, `ж`,
  `カ`) stays a word of its own, as `jieba-rs` cuts it. Joining them would be a second tokenizer beside the
  library, for texts that another analyzer fits better.
- **Decided (picked by Claude, 2026-12-25):** a pattern on a `chinese` field drops a `?` at its ends, as on the
  fields of the other languages, because no term of the field can hold one.
- **Decided (picked by Claude, 2026-12-25):** a replica that stops at a new index whose analyzer it lacks keeps the
  data from before it and asks for the log from there again, without a full sync: what it has is right, and
  a copy would be refused too.
  - `alter_index` drops the collection and makes it anew, so the log would take the records away before it names
    the analyzer. An alter therefore first writes the record of the
    old definition again with the new one beside it. A pod without the dictionary stops there, with all it had.
    Every other pod goes on: a version that does not know the second entry ignores it.
  - Writing the new definition itself first was the other way. A master that dies right after it would then
    leave an index whose definition names a field that its collection lacks.
  - A snapshot with such an announcement is refused like one with the index, because the drop may be the next
    entry of the log. If the master died there, the next alter or drop of the index removes it.
- **Decided (picked by Claude, 2026-12-25):** `chinese` finds words with Latin letters in either case (`T恤`,
  `t恤`). The text is cut in lower case, and the 61 words that the dictionary has with capitals only are
  written its way first. Giving the dictionary these words in lower case was the other way: it cuts
  `android版` into `androi` and `d版`, as it does with capitals (`HD版`), and a search for `android` finds
  nothing. So they count only where the Latin letters stand alone.
- **Decided (picked by Claude, 2026-12-25):** `lindera` is taken at 7.4.2, the newest release that was 14 days
  old, without its default features. The dictionaries of the tests are those of the version in
  `Cargo.lock`, downloaded by `scripts/dictionary.sh`, which knows their SHA-256.
- **Decided (picked by Claude, 2026-12-25):** all files of a dictionary are checked when it is opened: that every
  number in one leads to a place in another, and that each word is there once. `lindera` checks little: a
  file cut short gives no words, or a panic in the middle of a search. A list of checksums would see
  more, but refuse every dictionary of another version.
- **Decided (picked by Claude, 2026-12-25):** the databases of one process share a dictionary in one folder,
  whatever path leads there, for as long as one of them is open. Databases may have different
  directories: an index keeps the dictionary of its own database.
- **Decided (picked by Claude, 2026-12-25):** `korean` leaves out the copula (`이다`, tag `VCP`) with the particles
  and endings: it is written on the noun and says nothing by itself, as `です`, which `japanese` leaves out.
  Else `책입니다` (it is a book) would find only texts with a copula in them.
- **Decided (picked by Claude, 2026-12-25):** `japanese` leaves out by the part of speech alone, so the verbs that
  help another one (`いる` in `住んでいる`) and nouns that say little (`こと`) are indexed. Particles,
  auxiliary verbs, conjunctions, fillers and symbols are the list; a single letter, which IPADIC has as
  a symbol, is a word.
- **Decided (picked by Claude, 2026-12-26):** a Japanese text is cut in `normal` mode, and then each noun by
  itself in `decompose` mode. In `decompose` mode alone, the words beside a name decide whether it is cut:
  `秋葉原` was `秋葉` and `原` by itself, but one word in a sentence. Of the 22,037 place names of three
  characters in IPADIC, 15% were not found in `昨日は…で会いました` with it, 5% with `normal` alone, and 0.1% with
  both. It costs a quarter of the speed (4.9 MB/s in place of 6.4), and a few long compounds are cut
  elsewhere: `京都大学図書館` is `京都大`, `学` and `図書館`.
- **Decided (picked by Claude, 2026-12-26):** `korean` takes the stem of a verb as it is written before `다`
  and the other endings that change no stem, and a noun that is `stem + 다` and stands alone both
  as that verb and as the noun, at one position (`기시다` is also a name).
  ko-dic calls the `가` of `가다` a form of `갈다`, and `오다` a noun, so these found no other form of the verb. No
  list of words is needed.
- **Decided (picked by Claude, 2026-12-25):** the case of Latin letters makes no difference to the cut of a Japanese
  text either. Most words of IPADIC with letters have capitals (`Ｔシャツ`), so the text is cut in capitals;
  the 140 words with small ones are cut as unknown words, in a text and in a query alike.
- **Decided (picked by Claude, 2026-12-25):** the chart takes any volume source for the dictionaries and downloads
  nothing: a download at the start of a pod would make each start depend on another server.
- **Decided (owner, 2026-12-23):** a contradictory analyzer definition is an error: `no_stem` together
  with a named analyzer on one field, or two analyzers on one field.
- **Decided (picked by Claude, 2026-12-25):** custom analyzers outside the Rust library (gRPC, both clients,
  Go) get no filters for languages other than English for now. The built-in names cover those languages, and
  each language would add two values in every layer.
- **Decided (picked by Claude, 2026-12-26):** `english` and `standard` cut words at the same marks as every other
  language (`?`, quotation marks, dashes, no-break spaces; the table is in `docs/SPEC.md` §3), so that `shoes`
  finds `shoes?` and `“shoes”`. Indexes are rebuilt from the records on load, so none keeps the old words. The
  price is that pods of two versions answer differently during one rolling update. Custom analyzers whose
  tokenizer works on words cut there too, as the built-in ones are made of the same tokenizer.
- **Decided (picked by Claude, 2026-12-25):** the shortest Spanish word that gets a stem has 3 characters, so that
  `mes` finds `meses`. It is counted in characters, because an accented letter has 2 bytes. English keeps its
  4 bytes, as existing indexes were made with.
- **Decided (owner, 2026-12-23):** how a query meets the analyzers of its fields:
  - A phrase, `slop` or `in_order` over several fields of which one is `keyword` or gram is an error.
    That field is not skipped silently.
  - A word that one of the searched fields drops as a stopword is left out of the whole query, also
    for the fields that keep it.
  - The length of a gram field in scores is its number of words. Its number of grams would rank long
    words lower.
  - A regex pattern runs on the query word alone: `(\w+)\.rs` stores `main` for `main.rs`, and the
    query `main` finds nothing.
- **Decided (owner, 2026-12-23):** `filters` and `text` of a search:
  - White space separates the words of a text, and each field reads a word with its own analyzer.
  - A text with no word left (stopwords or punctuation only) adds no condition, and finds nothing if
    it is all that was given. An empty query string counts as not given.
  - A text that names no fields looks in every `text` field.
  - An analyzer named by the text that does not fit a field is no error; it may only find nothing.
  - Values are data and need no escape. Spaces around a tag value are ignored.
  - Range bounds are strings (`"10"`, `"(5"`, `"+inf"`), as `filter` takes them.
  - A tag filter also works on a `text` field, for one word. A field of another type and an empty
    list of values are errors.
  - `slop` and `in_order` are an error next to them when the search has two terms or more.
- **Decided (owner, 2026-12-23):** a search that names a language finds only the text in that
  language. A record that has no text in it is left out; there is no fallback to another language.
- **Decided (owner, 2026-12-23):** the languages of a field (`docs/SPEC.md` section 3):
  - With a `language`, every field the text names must have it; else it is an error. With no field
    named, only the fields that have it are searched.
  - A text of stopwords only still leaves out the records without a version in that language.
  - The name of the field stands for all its versions. Sorting and grouping need one version by name;
    the bare name is an error there.
  - A code looks like `en`, `es` or `pt-br`, and a field has at most 64 languages.
  - `alter_index` adds a language to a field that has languages, not to one without any. The field is
    given with only the new codes, and any other option that differs is an error that names it.
    An option that is left out counts as its default, so it is an error only if the field has another
    value (picked by Claude, not by the owner; easy to change).
  - An index filter and an aggregation expression name a version as the query string does
    (`@description.en`).
  - The score of a search with a `language` looks only at the text in that language: the
    length, the average length, the number of records and the number with a word are those over the
    fields the search looks in, never a version in another language.
- **Decided (owner, 2026-12-24):** a search is scored by one language only when one language is clear:
  its text has a `language`, or the words it looks for in versions by their full names
  (`@description.en:(shoes)`) are all in one language. Any other search counts all the versions.
- **Decided (owner, 2026-12-24):** in a search scored by one language, a field that is used only to
  exclude records (`-@title:coat`) does not affect the score.
- **Decided (owner, 2026-12-23):** limits, so that a small request cannot keep a pod busy for minutes:
  the words of a text have at most 4 KiB (in the library too), an analyzer in a request at most 16
  filters, an index in a request at most 64 custom analyzers, and an answer of `Analyze` at most 4 MiB.
- **Decided (owner, 2026-12-15):** phrases, `slop` and `in_order` work on every `text` field of a
  new index; the storage option `NoOffsets` opts out. Positions are read from the stored value, not
  kept in the index.
- **Decided (owner, 2026-12-15):** a stopword inside a field's scope is no node (like a bare
  stopword); a prefix of one character (`h*`) is refused (at least 2); a word on an index with no
  `text` field is refused. A fuzzy term (`%word%`, 1 to 3 edits) is Levenshtein distance over
  characters.
- **Decided (owner, 2026-12-16):** the scorer is `BM25STD` with `weight`, `explain_score` and score
  order; another `scorer` name is refused by name. The owner allowed reading RediSearch's public
  source for the formulas, the algorithm of `summarize`, `highlight` and `in_fields` and suggestion
  ranking (no code copied). That permission covers those three things only; ask again for anything
  else. Details taken from the source, not from a running Redis: ties by key, tag and numeric terms
  score 0, `*` scores by document length, stems add a fifth of the weight.
- **Decided (owner, 2026-12-23):** a word found in a field that stems and in one that does not counts
  once in the score, like the field that stems alone. The same rule covers a word or pattern over a
  field that keeps case and one that folds it: it counts like the field that folds alone. When the
  field that keeps case is also the only one that stems, a word counts like that field.
- **Decided (owner, 2026-12-16):** suggestions (`suggest_add`, `suggest_get`, `suggest_delete`,
  `suggest_len`) came first among the helper features. A suggestion dictionary is its own
  namespace, one record per string, matched folded to lower case; scores are 32-bit floats.
- **Decided (owner, 2026-12-23):** synonyms are wanted; dictionaries, spell check and query explain are
  not built. The rules:
  - An index has named groups of words. One call sets a whole group, one deletes it, one lists all.
  - Groups are applied when searching and are not stored with the documents. They are saved with the
    index, in snapshots and on replicas.
  - A member is a single word for now.
  - Only plain words of a query use them. Exact phrases, patterns, tags and `verbatim` searches match
    only what was typed.
  - A query word meets a member in any case, and by its stem where the field uses stemming. A word in
    two groups gets the words of both.
  - A match is ranked and highlighted as if `(car|auto)` had been typed.
  - At most 1,000 groups per index and 100 words per group; over it the call fails with a clear error.
    The numbers are a guess and were not measured.
- **Decided (picked by Claude, 2026-12-31):** the synonym write performance check times one
  complete gRPC call on three local partitions, excluding setup and verification, because the target
  covers the server operation that the client waits for.
- **Decided (picked by Claude, 2026-12-31):** the performance check uses distinct words across
  all groups so it exercises nearly 100,000 stored words without repeated input.
- **Decided (picked by Claude, 2026-12-31):** the performance check enforces the 40 ms limit only
  in release builds because the target is for optimized code.
- **Decided (picked by Claude, 2026-12-31):** a focused test counts synonym member analysis around
  a group change and its first search to verify reuse. There is no separate first-search time limit.
- **Decided (picked by Claude, 2026-12-31):** keep the stored definition and its existing write log
  format, which replicas and snapshots already read. Measure the cost of writing the complete
  encoded definition before considering wider storage changes.
- **Decided (picked by Claude, 2026-12-27):** the calls are `set_synonym_group`, `delete_synonym_group`
  and `synonym_groups`: each says what it does to what. The two that change take the name of an index
  and no alias, as `alter_index` does; listing takes an alias, as `tag_values` does.
- **Decided (picked by Claude, 2026-12-27):** setting a group to no words is refused, and so is deleting a
  group that is not there. An empty list is more likely a mistake than a wish to delete, for which
  there is a call.
- **Decided (picked by Claude, 2026-12-27):** with `slop` or `in_order`, a query of several words one of
  which has a synonym is refused by name, as the typed `(car|auto)` is. Looking for the typed word only
  would answer less without saying so, and a phrase has one word per place, which a member that is cut
  into several words does not fit. One word alone is read as usual.
- **Decided (picked by Claude, 2026-12-27):** the words a group adds are not looked up in other groups.
  That is what `(car|auto)` of the typed word's groups does, and chains would join unrelated words.
- **Decided (picked by Claude, 2026-12-27):** a member is read as a query word is. One that a field cuts
  into several words (`wi-fi`) needs all of them there, and is met as one word. One that a field drops
  as a stopword is left out, as in `(car|the)`, and a typed stopword stays dropped. On a gram field a
  query word meets only the same word, as many words are read as the same grams. The query word is what
  white space and the operators part, also in a language without spaces.
- **Decided (picked by Claude, 2026-12-28):** over gRPC the calls are `SetSynonymGroup`,
  `DeleteSynonymGroup` and `SynonymGroups`. The clients try `SetSynonymGroup` again after `UNAVAILABLE`,
  as it gives the same result twice, and `DeleteSynonymGroup` not once it may have started, as a second
  delete is refused, like `DeleteAlias`.
- **Decided (picked by Claude, 2026-12-28):** the playground's form takes the words of a group one per
  line. Splitting at spaces or commas would guess what a member is; leading and trailing space of a
  line is trimmed, a line with white space inside a word gets the server's refusal, and a group made elsewhere keeps its words when saved again.
- **Decided (picked by Claude, 2026-12-28):** a delete over gRPC is done if some partition has the group,
  and the others have nothing to do. Refusing where one lacks it would leave no way to finish a delete
  that failed half way.
- **Decided (picked by Claude, 2026-12-28):** a search does not fail while the groups differ between
  partitions; only one with page tokens does, as for any change of a definition. A change of groups
  moves no record, and refusing every search for it would fail far more calls than the mix costs.
- **Decided (owner, 2026-12-23):** `summarize` and `highlight` are search options only; an
  aggregation refuses them with a clear error that points to `search`. `in_fields` works in an
  aggregation as in a search.
- **Decided (owner, 2026-12-23):** a highlight or summary marks in a field only the words a search of
  that field finds, so an `english` field and a `standard` field next to it do not share their
  marks.
- **Decided (owner, 2026-12-23):** on a gram field only the first characters of a word are cut into
  grams, in a stored value and in a query word; the rest of the word is not found and the write
  succeeds. The limit, 256 characters, was picked by Claude and is easy to change.
- **Decided (picked by Claude, 2026-12-30):** the limit is the public constant `MAX_GRAM_WORD_LEN`, next to
  `MAX_GRAM_SIZE`. The other limits there are public, and the docs of the gram tokenizers can link to it.
- **Decided (picked by Claude, 2026-12-30):** for the limit a word is each piece that the gram tokenizer gets after the
  text is cut at spaces and marks and escapes are undone, and its characters are counted before the filters. The
  grams are cut there, so values and queries follow one rule, also where lower case makes two letters of one.
- **Decided (picked by Claude, 2026-12-30):** a cut word keeps the byte range and position of the whole word: a highlight
  marks all of it and scores count one word. That is how grams work already.
- **Decided (picked by Claude, 2026-12-30):** a word that is not valid UTF-8 gives no grams, also when the bad byte comes
  after character 256, which keeps the rule for such words.
- **Decided (picked by Claude, 2026-12-30):** `analyze` shows the limited terms too, as it must show what is stored.
- **Decided (picked by Claude, 2026-12-30):** synonym groups still compare whole words on a gram field: they compare the
  words themselves and not the grams.
- **Decided (picked by Claude, 2026-12-30):** a word in many synonym groups is made fast where the score joins the
  parts of an OR: it finds the parts a word may be the same as by a lookup, and the rule that joins them stays as it
  is. Comparing every part with all others took most of the time. Patterns and stems alone may still be compared one by
  one, as they have no safe key.
- **Decided (picked by Claude, 2026-12-30):** the tests of such a search allow it 10 seconds, far more than it takes
  and less than comparing all parts takes. A test build on a busy machine cannot hold a tight limit. No time is
  promised in `docs/SPEC.md`, as it depends on the machine.

- **Decided (owner, 2026-12-23):** a search can hand back a page token and continue after it, next to
  `offset` and `limit`. The token comes only when asked for, is valid only for the same search
  (the page size and returned fields may change), and is refused together with an offset. A search
  with no sort on an index without a text field pages in key order. A frozen view of the results
  (point in time) is left out.
- **Decided (owner, 2026-12-23):** a page token ends with the definition of its index: after
  `alter_index` it is refused, because new fields can change every score and an old token could skip
  records without a word.
- **Decided (owner, 2026-12-23):** a pattern that matches more than about 170,000 words gives a token
  too large to send back over gRPC. Its first page still works and the next one fails; it is
  documented and not refused on the first page.
- **Decided (owner, 2026-12-23):** a search with page tokens fails with `UNAVAILABLE` while the
  partitions hold different definitions of the index, so that the clients retry it.
- **Decided (default picked by Claude, 2026-12-23, easy to change):** a page continued by score is
  scored with the word statistics of the first page, so a write between pages does not move an
  unchanged row. When every text of an index is empty, a document scores as one of average length
  (it was not a number before).
- **Decided (picked by Claude, 2026-12-25):** what the languages after Spanish do where nothing said it:
  - A stem with nothing left (Turkish `leri` is only endings) is not indexed: all such words would
    find each other.
  - The ending after an apostrophe in a word of a search's `text` (`Ankara'nın`) is left out for every
    searched field if one of them is Turkish, as a stopword of one field is. Else the text as it is written
    would not find itself. `chinese`, `keyword` and regex fields read the word as it is written, because they
    do not cut words at an apostrophe by a language's rule.
  - A query word that English and Turkish write differently in lower case (`isparta`, `ısparta`) is still
    one word in a score, so a record with both versions does not count it twice.
- **Decided (picked by Claude, 2026-12-25):** every language also cuts words at
  `„ “ ” ‘ ‚ ’ …`, the dashes `–` and `—`, the no-break spaces U+00A0 and U+202F, and the Arabic `، ؛ ؟`. Texts in
  these languages are full of them, and `„Haus“` would not be found by `haus`. Spanish does so too: it was never
  released, and its indexes are rebuilt on load. The apostrophe `’` keeps the rules of French, Italian and
  Turkish. All languages share one table of marks.
- **Decided (picked by Claude, 2026-12-25):** the shortest word that gets a stem has 2 characters in the languages
  after Spanish, so that Turkish `ev` finds `evler` and Hungarian `nő` finds `nők`. Spanish stays at 3 and English
  at 4 bytes. The price is some wrong matches of short words, most in Turkish: `an` (moment) finds `ana` (main),
  and `iz` (trace) finds `izin` (permission). The stemmer leaves the forms of some short nouns apart all the same:
  Danish `by` does not find `byer`, and Hungarian `fa` does not find `fák`.
- **Decided (picked by Claude, 2026-12-25):** the German stopwords have `dass` beside `daß`. The Snowball list has
  only the spelling from before 1996, and today's texts have the other.
- **Decided (picked by Claude, 2026-12-28), should words:** `~red` in a query string and the search option `should`
  mark words that only raise a score:
  - A should word adds its BM25 score to the record's. It raises every record that holds it, but a short
    record without it can still stand above a long one with it. Reason: the order stays "best score first",
    so page tokens, the merge of partitions and `with_scores` stay as they are, and one common word does not
    outweigh all the others. Ranking first by the number of should words would do that.
  - A should part stands for every record wherever it is: `~red` alone finds all, `shoes|~red` too, and `-~red`
    none. One rule needs no exceptions. For "any of these words" there is `red|shoes`.
  - `the ~red`, and a `text` of stopwords with a `should`, find nothing, as without the should part; `~the`
    alone finds every record. So adding a should part never changes `total`.
  - `~` covers one term, field or group in every dialect, also in dialect 1, where `-` reaches further: else
    `~red shoes` would make `shoes` optional.
  - `~` before a part that has no word to score (a tag, a range, a negation) is an error that says so, because
    it would do nothing. A group with a word is allowed: `~(red @brand:{acme})` raises what matches all of it.
  - A `text` and a `should` in the same language, or with only one that names a language, score that language;
    two different ones score every field. If one names a language and the other looks in fields outside it,
    those count too, so no should word is ignored in silence.
  - `Filter::Optional` is a public variant that matches every record. Filters sent over gRPC do not have it.
  - The playground's Search page has a `should` input beside the words, as for every option of a search.
- **Decided (owner, 2026-12-28):** two gaps are closed for the MVP, after must and should words: `cafe` finds `café`
  in English fields, and the time limit of a query is enforced. JSON documents are not part of the MVP.
- **Decided (picked by Claude, 2026-12-28), words without accents:**
  - `english` and `standard` always do it, without an option, and both ways. Reason: an English text has accents only in
    borrowed words and names, and people type them either way. A search cannot tell `resume` from `résumé` any more, and the exact
    spelling does not rank higher: a second term for each such word would cost memory and count words twice.
  - Accents are taken off after the stopwords and before the stem. Else `thé` would be dropped as `the`, and `résumés` would
    get another stem than `resumes`.
  - Only Latin letters. A mark in another script is often part of the letter (`й`, `が`).
  - The other languages keep their accents, because they tell words apart there (`año`, `ano`), and the Turkish
    letters are not folded. Who wants it gives a custom analyzer the filter `fold_accents`.
  - `unicode-normalization` splits a letter from its marks. It is widely used and maintained (unicode-rs), and already in
    the build through the Japanese and Korean analyzers. A table of our own would miss letters.
- **Decided (picked by Claude, 2026-12-28), the time limit of a query:**
  - A query that passes its limit fails; it never gives the part it has. Reason: Rations gives no answer that is
    silently different, and a partial total or group looks like a whole one.
  - `timeout_ms` of 0, or none, is no limit in the libraries. On the server the deadline of the client's call is a limit too,
    because nobody reads the answer after it. Both clients always send one, so there is no setting for the whole server.
  - The limit counts from the start of the call, with the time spent waiting. A pod passes on the time that is left, because clocks
    of pods differ.
  - Over gRPC the code is `DEADLINE_EXCEEDED`, which clients do not try again: a second try would be as slow.
  - Reading on from an open cursor has no limit: the rows are there already.

- **Decided (picked by Claude, 2026-12-31):** Rust returns `Error::QueryTimeout(u64)` and
  embedded Go exposes `ErrQueryTimeout` so callers can identify expiry and see the requested
  milliseconds. C call status 2 carries the distinction while preserving reply layouts.
- **Decided (picked by Claude, 2026-12-31):** Both Go aggregation options expose `Timeout`
  through the existing request fields. A positive duration below one millisecond is sent as
  one millisecond so a small budget still applies. Longer durations keep whole-millisecond
  truncation, and nonpositive durations are omitted for compatibility.
- **Decided (picked by Claude, 2026-12-31):** Index and prefix calls, including cursor opening,
  use the same deadline starting before preparation and lock acquisition because they share
  query options. Long loops check a monotonic clock about every 4,096 iterations and at phase
  boundaries to balance cancellation latency with query throughput. The validation range stays
  the same.
- **Decided (picked by Claude, 2027-01-01):** the server keeps the time limit of a query on every partition.
  - The limit is fixed once, when the pod gets the call, before it reads the query or waits. A second try with a newer slot
    table and a new pick of the index for a key prefix use the same one. With a clock for each step the times would add up.
  - The client's deadline is read with the margin that writes have: a tenth of the time, at most 20 ms. Else the connection
    ends the call before the error arrives. `timeout_ms` has no margin, because nothing cuts the call off then.
  - The time left travels as gRPC metadata, worked out just before each send. The clocks of pods differ, so a point in time
    would not do. Earlier versions ignore unknown metadata, and the words and the format of replies stay as they are.
  - A partition takes its limit only from that metadata, never from the words of the query. An earlier pod sends the
    limit in them too, and does not expect this error.
  - The asked pod also stops waiting by itself, because a partition may run an earlier version or not answer. It does not
    count that pod as broken: a slow query says nothing about the pod.
  - The error has a metadata key beside its text, as `rations-not-started` does. `is_query_timeout()` in Rust and
    `IsQueryTimeout(err)` in Go read it. They are true only for `timeout_ms`, because an app treats its own limit for a query
    differently from a call that ran out of time.
  - When both limits pass at the same moment the error names `timeout_ms`, because the caller chose it for this query. The
    moments are compared with the margin of the client's deadline taken off.
  - Each try after an `UNAVAILABLE` has the full `timeout_ms` again. The server cannot know of earlier tries, and the
    client's deadline covers them all.
  - The server uses the deadline checks of the engine through the hidden `rations::wire`, also for score statistics, merging
    and the steps after it. The library needs no new public API for that.
  - The pod that was asked merges the parts in a task of its own, apart from the one that watches the limit. Merging large
    parts takes more than 100 ms without a pause, and the error would else miss the client's deadline. A cursor is
    opened in the watching task, so none is left open behind an error.
  - Only these queries stop waiting for a thread or an index change at their limit. Writes keep their rules, whole or not
    at all.
  - A limit above one year counts as one year, because the clock cannot hold every value that is allowed.
- **Decided (owner, 2027-01-01):** the cost of the time limit to queries is accepted, also with the higher cost that the
  real Go client showed (below the first table).
  - **Queries without any limit** stay within the 3% target: no `timeout_ms` and no deadline of the call.
  - **Queries with the 10 s deadline that both clients send by default**, and no `timeout_ms`, are the normal case. They have a
    limit, so they take the task of their own described above, and the calling thread reads the shards, helped by free
    threads of the pool. With 8 clients at once the server answers 6% to 35% more of them. Some cost more than 3% all
    the same: on one partition the sorted range search and the aggregations take 4% to 5% longer for a single client
    (12 to 16 µs). The aggregations use 3% to 7% more processor time, and so does the sorted range
    search on three partitions, with 3%.
  - Measured with the queries of `make bench-grpc` in a release build, on a quiet machine with 16 CPUs: 10,000 hashes, all
    pods in one process, and nothing that reaches its limit. "Before" is commit `1af11aa`, which only validates
    `timeout_ms`. "After" is the server with the limit on every partition, the merging in a task of its own, and the state of a
    call in one box. Without that box the state was copied several times, which cost time also without a limit.
  - The time of a call is the median for one client. Calls per second and processor time per call are with 8 clients.
    Each value is the median of 8 rounds that alternate before and after, and each change the median of the changes
    within a round.

  | Query with a 10 s deadline | Partitions | Time of a call | | Calls per second | | Processor time | |
  |---|---|---|---|---|---|---|---|
  | Search by tag | 1 | 333 → 331 µs | −1.4% | 7096 → 7993 | +12.7% | 1664 → 1635 µs | −1.8% |
  | Search by word | 1 | 369 → 376 µs | +1.4% | 6628 → 7511 | +13.2% | 1755 → 1743 µs | −0.8% |
  | Search by range, sorted | 1 | 215 → 227 µs | +5.4% | 11547 → 12817 | +11.1% | 923 → 944 µs | +2.6% |
  | Aggregation with count and sum | 1 | 235 → 248 µs | +5.3% | 10022 → 11079 | +10.6% | 1104 → 1155 µs | +4.5% |
  | Aggregation with average and filter | 1 | 239 → 253 µs | +5.3% | 9920 → 10926 | +10.1% | 1110 → 1162 µs | +4.6% |
  | The same with count and sum, by cursor | 1 | 311 → 327 µs | +4.1% | 8043 → 8542 | +6.1% | 1282 → 1367 µs | +6.6% |
  | Search by tag | 3 | 774 → 739 µs | −4.1% | 2821 → 3797 | +34.9% | 4454 → 3694 µs | −17.6% |
  | Search by word | 3 | 837 → 818 µs | −2.4% | 2624 → 3460 | +31.0% | 4778 → 4070 µs | −14.6% |
  | Search by range, sorted | 3 | 429 → 436 µs | +1.6% | 6840 → 7475 | +9.2% | 1749 → 1810 µs | +3.4% |
  | Aggregation with count and sum | 3 | 446 → 449 µs | +0.4% | 5930 → 6586 | +11.1% | 2025 → 2095 µs | +3.4% |
  | Aggregation with average and filter | 3 | 459 → 459 µs | +0.9% | 5877 → 6546 | +11.0% | 2037 → 2106 µs | +3.3% |
  | The same with count and sum, by cursor | 3 | 565 → 574 µs | +1.3% | 5131 → 5477 | +6.7% | 2281 → 2400 µs | +5.4% |

  With the real Go client, its default 10 s deadline and the servers in processes of their own, a search by word on one
  partition used 6.6% more processor time per query, where the benchmark in one process shows −0.8%. The difference held when
  it was measured again with fresh processes, and the old version against itself showed about 0%. Its cause is not known.

  | Query without any limit | Partitions | Time of a call | Calls per second | Processor time |
  |---|---|---|---|---|
  | Search by tag | 1 | +0.0% | −0.1% | −0.1% |
  | Search by word | 1 | +0.9% | −0.1% | −0.5% |
  | Search by range, sorted | 1 | +1.6% | +0.2% | −0.2% |
  | Aggregation with count and sum | 1 | −0.6% | +0.5% | −0.4% |
  | Aggregation with average and filter | 1 | +0.3% | +0.1% | −0.4% |
  | The same with count and sum, by cursor | 1 | −0.8% | +0.3% | −0.4% |
  | Search by tag | 3 | +0.6% | −0.1% | +0.9% |
  | Search by word | 3 | −0.3% | −1.5% | +1.4% |
  | Search by range, sorted | 3 | +0.4% | −0.4% | +1.3% |
  | Aggregation with count and sum | 3 | −1.8% | −0.9% | +0.9% |
  | Aggregation with average and filter | 3 | −1.5% | −0.2% | +0.9% |
  | The same with count and sum, by cursor | 3 | −0.1% | −0.5% | +1.0% |
- **Decided (picked by Claude, 2026-12-31):** Option-acceptance tests use generous limits and
  retain exact result checks. Expired deadlines prove loop checks deterministically. A release
  query measures the cancellation latency on a million records.
- **Decided (picked by Claude, 2026-12-31):** A query with a time limit reads its shards on the
  calling thread, and free worker threads help. Handing all shards to the worker pool would make
  the caller wait past its limit while other queries keep the pool busy.
- **Decided (picked by Claude, 2026-12-31):** The cost of the deadline checks to unlimited queries
  is accepted as within the 3% target on this measurement of `cargo bench --bench engine`
  (queries only; fastest of 8 alternating runs without and with the checks, in microseconds,
  on a shared 16-CPU machine):

  | Query | 10,000 records | 100,000 records |
  |---|---|---|
  | `search_tag` | 200.9 → 203.3 | 233.2 → 228.0 |
  | `search_word` | 218.2 → 219.1 | 385.1 → 394.2 |
  | `search_range_sorted` | 95.1 → 96.4 | 1509.0 → 1511.8 |
  | `aggregate_group_count_sum` | 124.9 → 126.2 | 848.6 → 803.1 |
  | `aggregate_apply_filter` | 127.5 → 128.2 | 840.4 → 800.9 |

## Indexes and hashes

- **Decided (owner, 2026-12-15):** several indexes may cover the same hash; each holds its own copy,
  so memory grows with the number of indexes. One shared copy would be a large engine change.
- **Decided (owner, 2026-12-23):** a call may name a key prefix instead of an index, and Rations picks
  the index: only one whose single prefix is that prefix, that has no `filter`, and that has every
  field the call names; among those the highest priority, then the fewest indexed fields, then the
  name. A word without a field (`red`) looks in every text field, so it needs an index with all the
  text fields of the candidates. With no such index, the call fails. The result names the index.
- **Decided (owner, 2026-12-25):** `highlight` and `summarize` never restrict the choice, not even with an
  alias or a field with languages, so a field the picked index does not have may come back unmarked; and each language of a field counts as one field.
- **Decided (picked by Claude, 2026-12-25):** where the rule above leaves
  the choice of the index open, the reading that never leaves documents out: a name stands for all the hash
  fields that the possible indexes read by it (all the languages of a field), and the call fails if no index
  has them all; a field that no index can search the way the call does is an error, also in dialect 1; a step
  that reads a loaded number needs an index that knows it is a number; a page token stays with its index. The
  rules are in `SPEC.md` section 3.
- **Decided (picked by Claude, 2026-12-25):** an index without a priority (0) is stored and sent between pods
  in the form from before there were priorities, so a pod of the previous version reads it during a rolling
  upgrade. It cannot read a definition with a priority, so priorities are set only once every pod runs the new
  version (`OPERATIONS.md`, "Upgrade and uninstall").
- **Decided (picked by Claude, 2026-12-25):** a call by key prefix whose index a partition lacks, because the
  index is being created or dropped, is answered by the next index that can. Every index that can be picked
  holds all the hashes, so creating a better index does not break the calls that worked before. The rules
  are applied anew to the indexes left, so a word without a field, an alias or a field with languages may then
  stand for fewer hash fields; the `index` in the result tells. The other choice, to fail such calls, would
  break them each time an index is created or dropped.
- **Decided (picked by Claude, 2026-12-25):** a call by key prefix sends the fingerprint of the definition to
  every partition, as a search with a page token does. An index that some partition holds with another
  definition, synonym groups aside (`alter_index` is under way, or failed on one) is passed over like one a partition lacks, because
  its answer could miss rows; with no other index the call fails with `UNAVAILABLE`. A page token stays with
  its index. Calls by index name are as before. A partition of an earlier version that does not know the
  fingerprint refuses the call, and the client gets `UNAVAILABLE`, never an answer that was not checked.
- **Decided (owner, 2026-12-23):** an index is not partitioned by the value of a field. Every field
  value already has its own bitmap, so a filter on a tenant is cheap. Measured with one index per
  tenant in place of partitions (64 equal tenants, 200,000 and 1,000,000 records, 4 cores): a query for
  one tenant was between 1.8 times faster and 2 times slower, for about 3 times the memory, and a query
  over all tenants was slower. Open it again only if a measured workload needs it.
- **Decided (owner, 2026-12-15):** the `filter` of an index definition indexes only hashes for which
  the expression is true; a failing hash stays plain and joins when it starts to pass. A missing
  field or a failing evaluation leaves the hash out; `@__key` is the key.
- **Decided (owner, 2026-12-15):** the storage options `NoOffsets`, `NoHl`, `NoFields`, `NoFreqs`
  and `MaxTextFields` are accepted, kept and shown by `index_info`. The last three change nothing.
  An index with `NoOffsets` refuses phrases, `slop` and `in_order`, and with `NoOffsets` or `NoHl`
  `highlight` marks no word. `default_score` (0 to 1) is kept and multiplies scores. Existing hashes
  are always indexed under a new field.
- **Decided (owner):** an index is a collection named like it, created in every partition together
  with its definition in the reserved collection `__rations_indexes`. Creation checks every
  partition before it applies anywhere. A `numeric` field refuses a non-number, and the `hash_set`
  that carries it fails.
- **Decided (owner):** keys and field names must be valid UTF-8; values may be any bytes. A hash in
  no index is stored as one record holding all its fields, so plain hashes never use the field-name
  table; the cost is that each write rewrites the hash.
- **Decided (owner, 2026-12-10):** `hash_increment_float` computes in 64-bit floats and returns the
  shortest decimal text, without an exponent, that reads back as the result. `hash_fields_matching`
  returns the whole matching set in one call. `hash_random_fields` refuses a count below -1,000,000.
- **Decided (owner, 2026-12-14):** absolute expiry times are stored as given, capped at the end of
  year 9999.
- **Working default (picked by Claude, 2026-12-22; the owner was told and may change it):**
  `hash_set_many` skips an entry that `hash_set` would refuse, lists it in `rejected` and writes the
  others, instead of all or nothing. A key repeated in one call is applied in order, so the last value
  wins. The library sets no size limit on a call.
- A `sortable` `text` field without `unf` of a new index is a whole-value tag that sorts and groups
  on its lower-cased value, so grouping by it runs on the partitions.

- **Decided (picked by Claude, 2026-12-26):** an unfinished `alter_index` is undone by whoever takes over. The log
  still tells an alter as a drop, a creation, the records and the definition, with the announcement of the new
  definition before them. Who applies it keeps the old collection aside from the drop until the definition
  comes. If the log ends before that, a promoted replica or a restore puts the old one back.
  - Filling a collection under a reserved name that takes the index's name at the end was the other way. It needs
    a new log operation for the last step, and a pod of the version before stops at an operation it does not
    know. It also takes the same memory, and leaves a hidden collection to be cleaned up.
  - Undone, not finished: the call was never confirmed, and an index as it was can take the same call again.
  - A pod that undid an alter starts a new history, so its replicas do a full sync. Writing all records to the
    log again would keep the history, but would hold up the promotion for as long as the alter took.
  - A snapshot begun during an alter holds the old index and counts from before the drop. The alternative, to let
    snapshots wait, would leave a pod that stops during an alter without its final one.
  - It takes memory for two copies of the index on every pod while the alter runs, on a replica one more than before.
    The default memory guard leaves room for that.
  - A replica that follows a master of the version before forgets the old copy once it has caught up: that master
    goes on with the part that it has, and putting the index back later would lose the writes since.
  - A pod of the version before still loses records if it leads after an unfinished alter, or if it was the master
    that died: it neither keeps the old copy nor announces every alter. To take each drop of an index's collection
    for the start of an alter would help in the second case only, and would bring back what was dropped on purpose.
  - The master of a slot copy keeps no old collection from the load, also not while it loads: a copy that breaks off
    starts from nothing, and its own log tells the load in another order, so a snapshot with that collection would
    not fit it.
  - `Admin.DropCollection` of an index's collection writes the index's definition again after the drop. A restore
    whose snapshot has the definitions from after the drop would otherwise take it for an alter and undo it. Keeping
    nothing on that path was the other way, and would lose records when the log of a restore ends in an alter.
  - A full sync keeps a collection that is dropped before it arrives only if it can be that of an index. One whose
    name sorts before `__rations_indexes` arrives ahead of the definitions, so it is kept until they are there.
  - A write that had to wait asks again whether its pod may write: the alter may outlast the lease. It waits on the
    async side, so that waiting writes leave the blocking threads to replication.
  - Writes of the `Data` service wait for an alter, as the hash calls did already. Before, one that
    came meanwhile was refused as `NOT_FOUND`, and one that had the old collection in hand went to that and was lost.
- **Decided (picked by Claude, 2026-12-30):** reads that wait for an index change wait on the async side, as writes of
  the `Data` service do.
  - The wait is where the internal index and hash reads start, not inside each search, which runs on a blocking
    thread already.
  - A read runs under the lock that its blocking task got by trying, and takes it again only as a recursive reader:
    a second plain read can deadlock with an index change that queues up in between.
  - Only reads that take the index lock wait. The others answered during an alter before, and still do.
  - A read that had to wait asks again whether its pod may serve it: the alter may outlast the master role, and only
    a master may read the kept index definitions.
  - A waiting read keeps its place under the limit of calls, and ends when its caller gives up: no work runs yet that
    would have to finish.
- **Decided (picked by Claude, 2026-12-27):** an index whose collection lacks fields of its definition is rebuilt
  right after the load: by `Database::open`, `Database::restore` and `undo_unfinished_alters`.
  - Also at `open` with the log on, when a log may follow: a fixed master and a library get none. A log that
    follows still begins before the alter and replaces the rebuilt collection. The rebuild logs nothing.
  - Not by the loads that a log always follows (`restore_by_shard`, `restore_with_entries`): their caller ends
    them with `undo_unfinished_alters`.
  - The rebuild takes every stored record, also a due one that is kept.
- **Decided (picked by Claude, 2026-12-27):** if a record does not fit the new fields (its value was changed to
  allow the alter after the snapshot had read it), no record is dropped. Where no log follows (`restore`, `open`
  with the log off, `undo_unfinished_alters`, the start of a fixed master), the definition goes back to the fields
  that the collection has, so the alter is not done and can be repeated, and a line on stderr says why. While a log
  may follow, both stay: the log repairs them.
- **Decided (picked by Claude, 2026-12-27):** a pod that leads before it has applied every entry that its snapshot
  reflects starts a new history, so its replicas make a full sync.
  - A clean shutdown stops the writes before the last snapshot, and a restarted replica applies those entries
    before it is in sync, so restarts and rolling updates resume as before. This hits a pod that leads straight
    from a snapshot written under writes: after all pods of a partition died without a clean stop.
- **Decided (picked by Claude, 2026-12-30):** the check and the rebuilding of an alter list the keys with
  `Collection::matching_keys`, one shard after the other. It gives each key once, also when unused memory is freed
  meanwhile, takes the shard's read lock for a page of records at a time, and holds none when it returns. With
  `scan_keys` the alter would need its own restart, which could visit records twice.
- **Decided (picked by Claude, 2026-12-30):** an alter may hold the keys of one whole shard at once, not only a
  page of them: what is needed is a list per shard, and a shard is a small part of the partition with the default
  number of shards.
- **Decided (picked by Claude, 2026-12-30):** if several records do not fit an added field, which of them the error
  names is not promised. Records are visited shard by shard, and nothing documents an order.

## Aggregation and cursors

- **Decided (owner, 2026-12-10):** a cursor lives on the pod that opened it; its id names the
  partition (13 bits), the pod's position in the partition (8 bits) and 32 random bits, below 2^53
  so JavaScript reads it exactly. Any pod forwards a read to the owner. A cursor whose pod restarted
  is gone. The limit of 128 open cursors per index counts one pod's cursors.
- **Decided (default picked by Claude, 2026-12-22, easy to change):** a cursor is read and deleted
  only through the index that opened it, or an alias of that index. A read or a delete through any
  other existing index is refused with a not-found error whose text names the cursor's own index,
  and the cursor is left as it was: no rows used up, not freed. An alias is resolved to its index
  first, as in the other index calls.
- **Decided (default picked by Claude, 2026-12-22, easy to change):** an expression (an index
  filter, an apply expression, an aggregate filter expression) may nest 128 levels deep and have
  1000 terms (values, properties and function calls). An expression over either bound is refused
  with an invalid-argument error that names the bound, instead of overflowing the stack. 1000
  terms allow 500 comparisons joined by `&&`.
- **Decided (owner, 2026-12-23):** when a document lacks a field that a step of an aggregation reads,
  the call succeeds and a list of warnings comes next to the rows, in gRPC, both clients, the Rust
  library and the Go library.
- **Decided (owner, 2026-12-28):** an exception to that: a sort or group step after an `apply` or `filter` that
  ended the rows early at a missing field stays refused, with an error that names the field. A sum over part of
  the documents looks right but is wrong, and a warning is easy to miss.
- **Decided (picked by Claude, 2026-12-31):** the warning keeps the engine's text (`Could not find the value for a
  parameter name, consider using exists() if applicable for <field>`). It names the field and the way out,
  and the refusal at a sort or group step uses the same text.
- **Decided (picked by Claude, 2026-12-31):** `warnings` is a list, but holds at most one text today: the owner asked for a
  list, and the rows end at the first such document.
- **Decided (picked by Claude, 2026-12-31):** a call without a warning gives an empty list, never an error or a missing
  field (in Go it may be a nil slice), so a caller only has to check the length.
- **Decided (picked by Claude, 2026-12-31):** the new gRPC fields take the next free numbers (4 in `AggregateResponse`,
  5 in `CursorBatchResponse`) and nothing is renumbered, so older clients keep working.
- **Decided (picked by Claude, 2026-12-31):** in the C API the warnings come after the index name, as a `u32` count and
  then each text as bytes, in the aggregate result and the cursor batch. The reply ended there, and the Go
  library is built together with the C library, so both change at once.
- **Decided (picked by Claude, 2026-12-31):** a cursor whose first batch is also its last carries the warning with id 0:
  the last batch is the one that explains why the rows ended.
- **Decided (picked by Claude, 2026-12-31):** a batch that is exactly full is not the last one, so the warning comes with
  the next batch, which may be empty. This keeps the rule for when a cursor ends.
- **Decided (picked by Claude, 2026-12-31):** a `limit` of count 0 does not count as a full page, so its answer can have a
  warning. The engine already treats it so, and the total it gives was cut short too.
- **Decided (picked by Claude, 2026-12-31):** during a rolling update a pod of the old version may still refuse an empty
  last batch. It lasts only until the update is done, and the error names the field.
- **Decided (picked by Claude, 2026-12-31):** the playground passes on the warnings of the whole pipeline, not those of the
  shorter runs it makes to show each step: a shorter run can meet a document that a full page hides in the
  whole one.
- **Decided (picked by Claude, 2026-12-31):** tests that expected the refusal of an answer without rows expect the warning
  instead, and those with a sort or group step still expect the error. The owner decided the new behaviour, so
  no check is weaker.
- **Decided (picked by Claude, 2026-12-31):** the playground page shows the warning with a line that names the guard,
  `exists(@<field>)`, for the step that reads the field. The server's text alone does not show how to write it.
- **Decided (picked by Claude, 2026-12-31):** the Go cursor reader (`OpenCursor`) has `Warnings()`: its `Next`
  gives only rows, so without it a caller of that reader would not learn why they ended.

## Engine

- **Decided (owner, 2026-12-07 to 12-10):** reads and writes share a shard lock fairly, with two
  rules: waiting writes go first (a read that arrives while writes wait for the shard waits for
  them), and while a snapshot holds a shard's read lock, reads join it instead of queueing behind
  a write, so a snapshot never stalls searches. Writes that queue up for a shard go
  through together.
- **Decided (owner):** the number of distinct field names per database is capped
  (`Config::max_field_names`, default 65 536); a write that would add a name past it fails with
  `TooManyFields` and changes nothing. Names are never reclaimed.
- **Decided (owner):** a snapshot is a hand-written little-endian format with a version, a checksum
  per shard and an optional history tag; older versions still load. `Database::open` loads the newest
  valid file; a failed final snapshot on `close()` is silent, so call `snapshot()` first if you must
  know.
- **Decided (owner):** the order of fields inside a returned record is unspecified and may differ
  between replicas; an explicit field list returns that order. Sort ties are always broken by key,
  ascending, in byte order. A query has no default limit in the engine API.

- **Decided (picked by Claude, 2026-12-25):** the engine searches by the index definitions it holds in memory. An
  index changed past it, through `Rations::db`, is not seen; the rustdoc of `Rations::db` says so. Reason: hash
  writes already miss such a change, and reading every definition for each search is pure cost.
- **Decided (picked by Claude, 2026-12-28):** a page of `Collection::scan_keys` continues from an
  opaque position that also holds the shard's numbering. After the shard's memory was freed between two pages an old
  position is refused, and the caller begins that shard again. So no key is missed without notice, and it costs nothing
  between listings. A map from old ids to new ones would go on in place, but costs memory for listings that may never
  come back; an order by key would have to be kept up by every write.
- **Decided (picked by Claude, 2026-12-30):** the position is the public type `rations::collection::KeyPosition`,
  with private fields; its default is the start of any shard and is never refused. `scan_keys` returns a `Result`.
  Reason: a loop over pages keeps its form, and a caller cannot make or change a position that the engine must trust.
- **Decided (picked by Claude, 2026-12-30):** a refused position is `Error::OutdatedPosition`, whose message says to
  begin the shard again. Reason: the caller must tell this case from any other to begin again.
- **Decided (picked by Claude, 2026-12-30):** `scan_keys` changed in place, with no second function beside it. Reason:
  the old form, which could miss keys without notice, was the bug.
- **Decided (picked by Claude, 2026-12-30):** the server's two listings begin a shard again by themselves. The slot
  weights of a shard are added to the total only when the shard is done, so that nothing counts twice; the check for
  keys of another partition may check a key twice, which does no harm.
- **Decided (picked by Claude, 2026-12-30):** the numbering is compared under the read lock that reads the page.
  Reason: otherwise a copy could come in between.
- **Decided (picked by Claude, 2026-12-30):** a hidden `KeyPosition::at_record` makes a position from a record id, for
  tests only. Reason: a server test measures the highest record id to see that memory was freed.
- **Decided (picked by Claude, 2026-12-25):** `Database::restore_bytes(&self, snapshot: &[u8], entries: &[LogEntry])`
  restores from bytes the caller holds, and `restore` (a reader) calls it. Reason: a reader cannot lend its bytes,
  and changing `restore` would break callers.
- **Decided (picked by Claude, 2026-12-25):** a failed periodic snapshot reaches the application through an optional
  callback in `Config`; the server prints it to stderr. Reason: a library does not write to its host's stderr,
  and this needs no logging dependency.

- **Decided (picked by Claude, 2026-12-25):** an indexed dictionary entry holds no count of its records. The same memory
  then holds more records, so the test that deletes records until a full partition opens again deletes 40% instead
  of 33%, and the estimate after many rewrites is tested at the size section 6 promises it for (100,000 records).
  That test has a limit of 168 MiB and always writes 35,000 records, because what deleted records leave behind
  depends on how full the tables are; its replica holds a snapshot open until all deletes are done, because no memory
  is freed during a snapshot and a shard freed halfway may keep unused places.

## Cluster and operations

- **Decided (owner):** the server is a cache, not a database (`docs/SPEC.md` §8.1). Per
  partition a **generation** number rises on every failover and restore so clients know recent
  writes may be missing.
- **Decided (owner):** write acks are per request, like Kafka: `NONE`, `LEADER` (default), `ALL`.
  `ALL` waits for its own log entry on every in-sync replica. A replica reports how far it applied
  at least every 100 ms.
- **Decided (owner):** a replica resumes (instead of full-syncing) only against the same master
  history. The history id is random per started history, not the election term; a replica keeps the
  master's id when promoted, so its siblings can still resume.
- **Decided (owner):** only a pod that was in sync at its last contact may become master, so a
  failover loses no `ALL`-acknowledged write. One exception: when the lease stays expired for
  `--orphan-restore-ms` (default 60000, never below the lease duration) because no pod is in sync,
  a pod that holds data may take it (restoring from S3 when configured, else from its local
  snapshot) and the generation rises with reason `restore`.
- **Decided (picked by Claude, 2026-12-27):** only a verdict that names the last renewal of the lease lets a replica
  take over, and a replica reports right after it sees a new renewal. Reason: an older verdict can be from before the
  master stopped waiting for the replica, so an acknowledged `ALL` write could be lost. The cost is no automatic
  failover when the master dies between a renewal and that report. A lag limit below the lease duration counts as the
  lease duration, so an `ALL` write may wait that long for a silent replica.
- **Decided (picked by Claude, 2026-12-30):** a master tells its replicas of each lease renewal in
  `ReplicationMessage.lease_renewal`, the same opaque name as `AppliedAck.lease_renewal`, only in a message without
  content. Reason: an older replica ignores the field and an older master leaves it empty. With a name, a replica
  sees whether it has that verdict already, which a yes/no flag cannot tell.
  - The name only makes the replica report at once, unless its last verdict names it already; it is stored neither
    as a verdict nor as a renewal seen in the lease. Reason: only the answer to a report promises that the master
    waits for the replica.
  - A stream also names the current renewal when it begins, but not before a full sync that is still to be sent, and
    never to a copy of slots. Reason: it costs one small message and needs no special case; a pod without its data
    gets no verdict, and a copy sends no reports.
- **Decided (picked by Claude, 2026-12-28):** `drop_index` asks every partition first. If one is out
  of reach it drops nothing and is `UNAVAILABLE`, as creating and altering an index do. Dropping where it can, as before,
  leaves an index on some partitions that searches then refuse. A partition can still fail after the check; the same call
  sent again finishes the drop.
- **Decided (picked by Claude, 2026-12-30):** how a half-done drop or alter of an index is finished by sending it
  again (`docs/SPEC.md` §8.2). To find what each partition has, a pod asks only what pods of the previous version
  answer too: the names of the indexes and their definitions. So it also works during a rolling update.
  - After the check, a partition that turns out not to have the index has nothing to drop and counts as done.
  - A drop by an alias is refused only when no partition has an index of that name. Reason: an index that is left
    over must always be droppable.
  - A partition counts as altered only if it has every added field with the same options, and its other language
    versions of these fields are those of the partitions that lack the change. So adding a language to a field can
    be finished. Some of the fields, or other options, are refused. Reason: else the partitions could end with
    different definitions.
  - A partition that has the fields is neither checked for room nor rebuilt. Reason: it has nothing to do, and a
    rebuild costs memory and time.
  - An alter of an index that some partition does not have is `NOT_FOUND`. The way out is to drop it and create it
    again.
- **Decided (picked by Claude, 2026-12-26):** a replica in sync keeps its right to take over while it waits out a dead
  master's lease. The master names its last renewal in its answer to a report, if the replica cannot drop out before the
  write window of that renewal ends; a verdict that names the last renewal of the lease counts however old it is. After
  its window a master acknowledges no `ALL` write by dropping a silent replica. Reason: a pod counts the lease from when
  it first saw the renewal, so by the end of it the last verdict of a dead master can be older than `replica_lag_max`
  (only if the lease lasts longer than that, which the 2 s default does not), and the partition would get no automatic failover. Keeping every verdict without the master's
  promise could lose an `ALL`-acknowledged write.
- **Decided (picked by Claude, 2026-12-30):** the strict rule is for taking the lease over only. While the lease is
  live, readiness and the displayed state also accept a verdict younger than `replica_lag_max`. Reason: a verdict is
  missing for a moment after each renewal, and pods would otherwise flip between ready and not ready.
- **Decided (picked by Claude, 2026-12-30):** the check of the verdict and the taking of the lease are one step, on the
  same read of the lease. Reason: the master can renew or release between two looks.
- **Decided (picked by Claude, 2026-12-30):** a release keeps the name of the last renewal in the lease. If an older
  version released it, a replica compares with the last renewal that it saw itself in that term. Reason: the release
  overwrites `renewTime`; refusing would leave the partition without a master in a normal rolling upgrade.
- **Decided (picked by Claude, 2026-12-30):** on a clean shutdown the master waits, within its drain time, until every
  replica in sync has a verdict that names its last renewal. Reason: a shutdown right after a renewal would otherwise
  leave the partition without a master.
- **Decided (picked by Claude, 2026-12-30):** a replica that is refused the lease for its verdict loses its eligibility
  once the lease has run out or was released. Reason: the restore paths start only for a pod that is not eligible.
- **Decided (picked by Claude, 2026-12-30):** a replica numbers its reports, across reconnects (0: an older version),
  and the answer to a late one names no renewal. Reason: numbers are simpler than a promise kept per replica, and old
  and new pods stay compatible.
- **Decided (picked by Claude, 2026-12-30):** a new master counts everything it holds as acknowledged. Reason: it does
  not know which entries of the term before were, and would call a replica that lacks some of them in sync. `ALL` writes
  may answer `NOT_ENOUGH_REPLICAS` for a short while after a failover.
- **Decided (picked by Claude, 2026-12-30):** the lag limit raised to the lease duration is the one value the master
  judges its replicas by, also for `ClusterStatus` and `min_insync_replicas`; a node without a lease keeps the setting.
  Reason: two answers to "is it in sync" would confuse operators.
- **Decided (picked by Claude, 2026-12-30):** `ALL` writes wait for a replica that keeps up but still lacks
  acknowledged entries, although it is not counted as in sync. Reason: under a stream of writes it would otherwise
  never catch up.
- **Decided (owner):** a pod that restarts with a local snapshot resumes as a replica from the LSN
  the snapshot carries (`persistence.enabled`, `--snapshot-dir`). If every pod is lost, the first pod
  to restart from a snapshot leads with its data; the others follow it. Which pod wins is not
  chosen by snapshot age, so pods ahead of it resync and lose what it lacks.
- **Decided (owner):** the lease is released on a clean shutdown. Readiness is `SERVING` only when
  the node is the master (after restoring) or a replica in sync, so an empty replica is out of the
  client Service until it has caught up.
- **Decided (owner):** `lastUploadedLsn` means "everything up to here is in the store and
  restorable"; segments uploaded while a covering snapshot is still uploading are not counted.
- **Decided (owner):** the S3 sink is **deprecated** and will be removed once local snapshots on
  persistent volumes replace it as the recovery path. Until then it works unchanged and a node
  started with `--s3-bucket` logs a warning. Each new master term writes a baseline snapshot under
  a fresh epoch (one more than the highest stored) so a failed first upload leaves the previous epoch
  restorable.
- **Decided (picked by Claude, 2026-12-30):** the S3 sink deletes old snapshots and segments only once
  the uploaded segments have reached the newest snapshot, also when one snapshot is kept; until then the
  clean-up stays due without listing the store. Reason: a snapshot can arrive before the segment with its
  last entries, and an idle partition would otherwise keep a snapshot or a segment too many. Waiting costs
  no store request.
- **Decided (owner):** snapshot recovery keeps per-record logging (a restore, a full sync and
  incremental writes behave the same); loading shards in parallel changed only speed.
- **Decided (owner, 2026-12-22):** the Helm chart adds a headless client Service over ready pods
  next to the ClusterIP Service, and a Helm test (`make helm-test`).
- **Decided (owner, 2026-12-23):** a nearly full partition refuses calls that add data (an overwrite
  too) and always takes reads, deletes and expiry. The default threshold is the highest one that
  still leaves a pod room to restart and load its data again (25% by measurement today), not a round
  85%. The server binary uses the jemalloc allocator, because only the live bytes show how much
  memory deletes gave back.
- **Decided (owner, 2026-12-23):** the write log does not count towards that threshold: its room is set
  aside first, so a full log never closes a partition and deleting records always opens it again. The
  log buffer is at most a quarter of the memory limit unless its size is set (256 MiB from 1 GiB on).
- **Decided (owner, 2026-12-23):** a partition is added by raising `partitions` in Helm. The fullest
  partition is split in two while the cluster serves: reads never stop, writes to the moving keys pause
  for at most 2 seconds, and pods of other partitions are not restarted. The cluster adding a
  partition by itself uses the same split.
- **Decided (owner, 2026-12-23):** the cluster grows by itself through a separate controller pod in
  the Helm chart: it watches `ClusterStatus` and creates the StatefulSet and Services of a new
  partition, which starts the split above. Data pods get no right to create workloads. Kubernetes'
  HorizontalPodAutoscaler is not used for this: it scales the pods of one workload, not the number of
  partitions.
- **Decided (owner, 2026-12-25):** growing is manual unless the user turns on the controller, which is off by default. Every
  pod gives OpenTelemetry metrics, the user is warned before a partition is full, and a nearly full one refuses
  writes; the user then raises `partitions`.
- **Decided (owner, 2026-12-25):** the controller keeps the partitions it adds up to date. The live number of
  partitions is in Kubernetes config that the controller updates.
- **Decided (owner, 2026-12-25):** OpenTelemetry metrics leave a pod by push (OTLP), to one address set in Helm: a
  collector, or straight a Prometheus that accepts OTLP.
- **Decided (owner, 2026-12-25):** the user is warned before a partition is full by a metric, an alert rule and a log
  line; not by a Kubernetes event or a field in the replies to writes. The warning starts at 70% (100% is where
  writes are refused), and the level can be changed in Helm.
- **Decided (owner, 2026-12-25):** `crates/rations-server` may depend directly on the small `http-body` library, to
  measure calls: the status of a call is in the trailers of the reply. It was in `Cargo.lock` already.
- **Decided (picked by Claude, 2026-12-25):** the warning starts after 10 looks in a row above its level, one
  a second, and ends 5 points below it. The alert waits 1 more minute; the one for missing metrics looks back 1 day.
  Reason: a full sync takes up to 25% more memory for a short time, which must not look like a partition that fills.
- **Decided (picked by Claude, 2026-12-25):** the warning does not end while new data is refused, also when its
  level is set so high (with the default guard, above 85%; lower with a low guard percent) that its end lies above the point where writes are taken again. Reason: a partition
  that refuses writes must not count as one with room, nor end and begin its warning at every look.
- **Decided (picked by Claude, 2026-12-25):** the defaults of automatic growth: a partition counts as nearly
  full above 70% of the guard's threshold for 60 s, and partitions are added one at a time, up to a maximum that the
  user must name. Turning it off leaves the added partitions running. Reason: a short peak adds nothing, a split has
  room to finish, and no key is lost by a changed setting. When no look could tell for more than half of the 60 s how
  full a partition is, they start again, because it may have been below meanwhile. A split is judged only if the
  controller watched it to its end, because a wrong verdict could stop growth. A partition with one slot is never a
  reason to grow, because it cannot be split.
- **Decided (picked by Claude, 2026-12-26):** these defaults stay after a measurement on a real cluster (the numbers are
  in `docs/OPERATIONS.md`, "How long growing takes"). With limits of 256 MiB, 512 MiB and 1 GiB two partitions that filled
  together had their memory back at most 71, 75 and 78 s after the first passed 70%, so the room up to 100% is enough for
  about 0.2, 0.4 and 0.75 MiB of new data a second in each. Reason: 60 s of that
  are the wait itself. A shorter one allows a higher rate, but takes a peak for growth, and a partition cannot be
  removed. Whoever writes faster can change both values.
- **Decided (picked by Claude, 2026-12-26):** while a new partition waits for its slots the controller asks for the status
  four times a second, not every 5 s, and logs what that partition holds. Reason: on a real cluster the split began less
  than a second after the new pods answered, so the controller never saw what a pod needs without any records (about
  4 MiB, 8% to 9% of the guard's threshold with a limit of 256 MiB) and could not take it away, as the next decision asks.
  It can still miss it, and then takes nothing away: with a very small limit a heavy slot may then cost one partition
  more. It goes on asking while the pods of a new partition stay `Pending`, for about 5 millicores more, because it
  would miss the size if it stopped and a node came later.
- **Decided (picked by Claude, 2026-12-25):** automatic growth takes a split for one that did not help when
  the old partition was above the threshold at every look since its slots moved, and the new one holds less than half as
  much data once the cleanup is over. Reason: one heavy slot leaves the new partition nearly empty, and more splits
  do not help. When writes fill both again during the cleanup the old one is above all the time too, but both are about
  as full: stopping there would stop growth for good. What a pod needs without any records is taken away from both
  first (what the new one had before it got slots): with a small memory limit that alone makes a new partition look
  half full, and a heavy slot would drive growth to the maximum.
- **Decided (picked by Claude, 2026-12-25):** a split that did not help stops growth for that partition only until it
  was below the threshold once, or has held more than a tenth of the guard's threshold above what it held at that
  verdict for the whole 60 s. Reason: ordinary records can fill it further beside its heavy slot, and it would refuse
  writes without being split. A heavy slot that stays as it is adds nothing. Known limits: one that swings around 70%
  adds a partition per swing, and a verdict at 90% or more is not lifted by growth, because the guard refuses first.
- **Decided (picked by Claude, 2026-12-25):** another full partition counts beside one that its last split did not help,
  though the next split may take that one again, if it is at most a tenth of the guard's threshold less full than
  the fullest one. Reason:
  waiting would stop growth for the whole cluster because of one heavy slot. The cost is bounded: the slots of the heavy
  one halve with each split, and with fewer slots than the other it is not taken. If the other one is less full
  than that, growth waits, or the heavy one would be split again and again.
- **Decided (picked by Claude, 2026-12-25):** for automatic growth a master that restores counts as unknown, not
  as below the threshold, and a status in which slots have gone back is not used, because a pod with an older slot
  table gave it. Reason: slots only ever leave a partition once it has some, so their number shows this without a
  version in the API. A partition seen below the threshold cancels a remembered "did not help" for the same number
  of slots, also when the store could not be read or written at that moment.
- **Decided (picked by Claude, 2026-12-27):** freed memory that the threads of a master keep for their next allocations
  (the thread caches of jemalloc) goes on counting for the guard, the warning, `memoryUsedBytes` and the 70% at which the
  cluster grows. `ClusterStatus` names it (`memoryCachedBytes`), and only after a split it is taken off: the partition
  that was split counts its 60 s anew if it is below 70% without it, and which partition is the fullest is decided
  without it. Reason: after a split it was up to 18 MiB of the 48 MiB that a pod of 256 MiB may hold, and fell only slowly,
  so a partition with room got one more partition. Retention varies with workload and thread count. Growth must begin
  by the number that the guard refuses by: with 18 MiB kept, a partition would be refused at 30 MiB of records, 62%,
  and never reach 70%. So a partition that what its threads keep holds above 70% for the whole 60 s gets the next one,
  also after a split.
- **Decided (picked by Claude, 2026-12-31):** by default the Unix server binary's jemalloc thread caches take
  allocations of up to 4 KiB, at most 16 of each size (`tcache_max:4096,tcache_ncached_max:8-4096:16`), and
  Tokio's blocking pool keeps its default size. The regression bound is **2 MiB** of sampled thread cache
  memory. The direct build dependency on `cc` compiles the small C configuration that overrides jemalloc's
  weak default only in the server executable; this applies the setting to the process being measured without
  changing the allocator defaults of other binaries. Reason: the chosen setting stayed below the bound in
  every run and its `make bench-grpc` write and search rates remained near the defaults. The 8-slot setting
  retained less memory but had lower write rates in the concurrent workload; the 20-slot setting also met
  the bound and had overlapping concurrent-write rates, but its benchmark search rates were not measured.
  The measurements do not establish that 16 slots is fastest among the settings under the bound. The chosen
  setting costs about 5% in some `make bench-grpc` rates and keeps more of the 48 MiB guard threshold of a
  256 MiB server for records. A cap of 16 blocking threads is not used: each full sync holds a blocking
  thread while its reader is slow, so replicas that stop reading would stop the server from answering calls.
  - All runs were on Linux x86-64 on an Intel Core i5-14400F that was also doing other work. The write
    workload is `what_threads_keep_is_bounded` in `crates/rations-server/tests/memory_guard.rs`: the real
    server with a 256 MiB memory limit, the default guard, eight shards and four Tokio workers. On one
    loopback connection, 128 clients repeatedly write batches of the same 256 records, with four indexed
    fields and leader acknowledgements. The recorded peaks come from 30 status samples at least 100 ms apart.
    The regression test requires 30 readings with a changed allocator total and more acknowledged writes
    since the preceding accepted reading. It includes every status response in the peak. The server ran on
    all cores, or pinned to two efficiency cores, where it retains the most. Each range is from three runs.
    Cache settings were set through `_RJEM_MALLOC_CONF`.

    | Setting | Peak MiB, all cores | Peak MiB, two cores | Records/s, all cores | Records/s, two cores |
    | --- | ---: | ---: | ---: | ---: |
    | jemalloc defaults (up to 32 KiB) | 2.45–2.64 | 12.31–13.72 | 241,999–246,038 | 92,526–97,416 |
    | 4 KiB | 0.96–1.02 | 5.43–6.15 | 243,807–246,405 | 96,874–100,078 |
    | 1 KiB | 0.60–0.63 | 5.84–6.55 | 244,193–247,130 | 95,766–98,890 |
    | 4 KiB, 16 of each size over 512 bytes | 0.81–0.85 | 5.97–6.51 | 243,768–246,621 | 98,737–99,617 |
    | 4 KiB, 20 of each size | 0.54–0.59 | 1.54–1.66 | 240,307–243,003 | 90,915–94,612 |
    | **4 KiB, 16 of each size** | **0.47–0.53** | **1.38–1.46** | **239,961–240,716** | **91,910–92,770** |
    | 4 KiB, 8 of each size | 0.35–0.36 | 1.00–1.08 | 233,856–240,258 | 88,850–90,126 |

  - With 16 of each size the peak also stayed at or below 0.72 MiB on six performance cores, on four
    efficiency cores and on one efficiency core. In two runs each, a cap of 32 retained 2.35–2.42 MiB on two
    cores, a cap of 64 retained 4.79–4.82 MiB, and 16 of each size over 128 bytes retained 2.39–2.61 MiB.
  - `make bench-grpc` used 10,000 indexed hashes on one partition, with 64 clients sharing one loopback
    connection, four Tokio workers, metrics off and one second per measure. The benchmark runs its own
    allocator, so each setting was applied to its process. Rates are calls per second, from three runs in
    alternating order, pinned to six performance cores and to four efficiency cores. A batch call writes
    1,000 hashes.

    | Cores, setting | Single write | Batch write | Tag search | Word search | Sorted range search |
    | --- | ---: | ---: | ---: | ---: | ---: |
    | Six, defaults | 90,565–94,174 | 579–580 | 11,058–11,232 | 10,085–10,333 | 13,351–13,513 |
    | Six, 4 KiB | 88,160–88,578 | 578–585 | 11,015–11,130 | 10,189–10,362 | 13,178–13,270 |
    | Six, chosen | 84,617–88,440 | 550–552 | 10,659–10,755 | 9,754–9,907 | 12,578–12,812 |
    | Four, defaults | 45,369–45,793 | 371–376 | 12,288–12,630 | 6,727–7,028 | 3,701–3,753 |
    | Four, 4 KiB | 44,391–45,027 | 375–378 | 11,714–12,083 | 6,767–6,890 | 3,602–3,720 |
    | Four, chosen | 42,973–43,900 | 352–356 | 11,056–11,628 | 6,554–6,810 | 3,595–3,652 |

  - To measure the effect of limiting blocking threads, we repeated both workloads above twice per
    setting on all cores without CPU pinning, with jemalloc defaults. We set the pool size separately
    in the real server and in the benchmark's own runtime. The server rates include completion of
    in-flight batches. The last three columns are `make bench-grpc` calls per second.

    | Blocking threads | Server peak MiB | Server records/s | Single write | Batch write | Word search |
    | --- | ---: | ---: | ---: | ---: | ---: |
    | Default pool | 2.56–4.48 | 174,985–236,849 | 88,819–93,698 | 566–577 | 7,872–8,093 |
    | 16 | 2.64–3.19 | 198,783–236,166 | 90,855–91,238 | 578–579 | 8,260–8,291 |

    The peak ranges overlapped, so these runs showed no clear reduction in retained memory.
  - Turning the caches off leaves no cache statistics, which the test refuses, so it was not measured.
    Flushing an idle thread's cache takes an `unsafe` call on that thread, and Tokio's park callback does
    not run on the blocking pool, so idle flushing was not tried.
- **Decided (picked by Claude, 2026-12-25):** `helm uninstall` deletes the partitions that the controller
  added, like those of the chart; their volumes stay, as those of the chart do. A Job that Helm runs after the
  uninstall (a `post-delete` hook) does it. Reason: an uninstall should leave no pods behind. An owner reference to an
  object of the chart needs no Job, but Kubernetes would then delete the partitions with their keys whenever that
  object is deleted, recreated or restored from a backup. When the Job fails, partitions run on and no key is lost.
- **Decided (picked by Claude, 2026-12-25):** `autoGrow.serviceAccountName` names the controller's account, as
  `serviceAccount.name` does for the pods. The chart makes that account, or with `serviceAccount.create: false` takes
  it as given. With that, `autoGrow` off, added partitions still there and no name, an upgrade is refused. Reason:
  without an account the uninstall could not remove those partitions, and nobody would notice until then.
- **Decided (picked by Claude, 2026-12-25):** when the template changes, the controller overwrites what somebody changed
  by hand on an added partition, but never on top of a newer version of the object than it saw. Reason: otherwise one
  manual change blocks every later upgrade of that partition, and only a log line says so.
- **Decided (picked by Claude, 2026-12-25):** a change that Kubernetes refuses is logged once and tried again, and does
  not stop automatic growth. Reason: the partition is whole, and a full cluster would refuse writes meanwhile.
- **Decided (picked by Claude, 2026-12-25):** the controller holds a change of a StatefulSet with two or more replicas back
  while no other pod than the first one that Kubernetes stops is sure to have the keys and to stay. Reason:
  Kubernetes stops the highest pod at once, also when the lower ones still restart for the change before and have
  copied nothing. When no pod is ready the change waits for 60 s and not for good: a pod that has the keys may just
  not be ready, such as a master that could not renew its lease for a moment, but pods that never start must be
  correctable.
- **Decided (picked by Claude, 2026-12-25):** the pods of an added partition take the addresses of the chart's partitions
  from the chart's layout, not from the controller's. Reason: with `autoGrow` off nobody updates the latter, and a
  restarted pod would take new replicas of the chart out of the slot table. Writing only the addresses of its
  own partition would leave pods in the table that are gone after `replicas` was lowered, and no split would begin.
- **Decided (picked by Claude, 2026-12-25):** a setting that is removed in the same upgrade that hands a partition to Helm
  stays in that partition; the guide and the notes say to remove it before. Reason: Helm takes the object over
  without an older manifest, so it cannot know what is gone, and the chart cannot delete fields.
- **Decided (owner, 2026-12-24):** a pod gets the partition count and the pod addresses for the first
  slot table from a small ConfigMap of the chart (`<release>-layout`), which the pod template refers to
  by name, so the template never changes with `partitions` and nothing restarts.
- **Decided (owner, 2026-12-24):** when `replicas` changes, a starting pod writes the new addresses into
  the slot table and leaves the slots as they are. Nothing else watches the list: after scaling down the
  removed pods stay listed, and are tried and skipped, until some pod restarts.
- **Decided (owner, 2026-12-24):** the first pod of a new partition adds it to the slot table with no
  slots. Until a split gives it some, its pods are ready but get no keys and no queries.
- **Decided (owner, 2026-12-24):** when the cluster picks the partition to split, small differences in size
  count as equal: up to a tenth of the threshold of the memory guard. Of partitions that count as equal, the
  one with the most slots is split. Always splitting the biggest was refused: with little data a new
  partition was split again.
- **Decided (owner, 2026-12-24):** the slot table is saved in S3 beside the snapshots, so that a store
  written after a split can be loaded into a new cluster. A split waits until the new partition's data is in
  S3 before the slots change their owner.
- **Decided (owner, 2026-12-24):** each saved slot table is a new numbered object in S3, and none is ever
  deleted. After a split `lastUploadedLsn` of the new partition stands still until its table is saved. To
  start cold, or with another number of `partitions`, under the same release name, the cluster needs another
  `s3.prefix` or `s3.clusterName`.
- **Decided (owner, 2026-12-24):** after a split the server frees the memory of the records that moved by
  itself, without a restart. It does the same
  after many deletes and expiries. Writes to the part being rebuilt may wait for up to 2 s; reads go on.
- **Decided (owner, 2026-12-25):** the Rust and Go libraries do not free unused memory by themselves; they
  offer a call for it, because the program knows best when its writes may wait.
- **Decided (owner, 2026-12-24):** a replica deletes expired records only when the clock of its master, sent
  along with the stream, says that they are due. Until then they stay in memory, hidden from reads. By its
  own clock a replica that is behind, or whose clock is ahead, deletes a record whose expiry the master has
  extended, and lacks it for good once it is promoted.
- **Decided (owner, 2026-12-23):** partitions are never removed. The cluster only grows, so memory
  and cost only rise; shrinking is not planned.

- **Decided (picked by Claude, 2026-12-25):** a replica's wait between tries starts over after a finished full sync,
  after applied entries, and when the master says it is caught up; each wait is random between half and the whole
  of the backoff. Reason: a replica on an idle cluster would otherwise keep a long wait from an old outage.
- **Decided (picked by Claude, 2026-12-25):** a server that lost a background task stops as on SIGTERM (lease handed
  over, final snapshot) and exits with code 1. Reason: failover is faster and less data is lost than with an exit
  at once.
- **Decided (picked by Claude, 2026-12-25):** marking a recovery from local data ends at the latest half of (lease
  duration - renew interval) after the lease was asked for (4 s for 10 s and 2 s), all attempts together; at the
  limit the node logs it and stays master. Reason: the lease counts from that moment and is not renewed meanwhile, so
  with a slow API a longer wait could lose it. The other half is for the next renewal, which starts a renew interval
  later, and the mark has some time with every renew interval that is allowed.
- **Decided (picked by Claude, 2026-12-25):** a server that lost a background task waits at most 5 s for open connections
  before its final snapshot and exit. Reason: a silent connection would otherwise keep the broken pod alive.

- **Decided (picked by Claude, 2026-12-25):** a full sync sends the log entries that came meanwhile between the shards of the
  snapshot, so the log only has to cover the time of one shard; it is not pinned for the whole sync, and replicas
  do not share a snapshot. Reason: a pinned log grows with the write rate times the length of the sync, past its limit
  and into the memory guard; sharing then saves only CPU, and makes the slowest replica set the pace.
- **Decided (picked by Claude, 2026-12-25):** a stop that was asked for waits at most 5 s for open connections after the
  hand-over, as a stop for a lost task does. Reason: every wait before the final snapshot then takes at most 15 s of the
  30 s of grace; calls that run longer are cut off.
- **Decided (picked by Claude, 2026-12-25):** every stop ends the writes before the final snapshot, with and without
  elections, and from the moment the snapshot begins no call succeeds any more: a new write is refused, and a call that
  still runs gets no answer. Reason: connections that were cut off live until the process ends, so a write could be
  acknowledged and yet be missing in the snapshot. No answer, and not `UNAVAILABLE`, because such a write may have
  been applied, and a pod that passed it on would send it a second time.
- **Decided (picked by Claude, 2026-12-25):** a pod that is loading its snapshot adds the metadata key
  `rations-not-started` to its `UNAVAILABLE`, and both clients then try another pod for every kind of call, as after a
  connection that could not be opened. Only the loading pod sends the key. Reason: its open port would otherwise fail
  calls that must not run twice, which a closed port did not; other `UNAVAILABLE` answers do not say for certain
  that nothing was done.
- **Decided (picked by Claude, 2026-12-25):** a copy of slots sends log entries between the shards as a full sync does,
  through a new method `Database::snapshot_where_between_shards`. Reason: a filter added to
  `snapshot_between_shards` would break its signature.
- **Decided (owner, 2026-12-25), limits and safety:**
  - Above a limit of calls at once, a pod refuses the extra ones with `RESOURCE_EXHAUSTED`; the limit is set in
    Helm, and keep-alive closes dead connections.
  - A reply to a search or a key listing above a size limit (default 64 MiB in total, can be set) fails with
    `RESOURCE_EXHAUSTED` and a hint to use pages; it is never cut short.
  - Open aggregation cursors hold at most a set number of bytes per pod (default 256 MiB); above it a new cursor
    is refused with `RESOURCE_EXHAUSTED`, and open ones go on.
  - A pod judges a lost master by its own monotonic clock, from the moment it saw the last renewal, and does not compare
    clocks of nodes. Failover may take one renew interval longer. The
    first look at a lease counts as a renewal, so after all pods of a partition are lost, recovery may take one lease
    duration (10 s) longer; the owner accepted that.
  - `hashbrown` may become a direct dependency of `rations`, if the saving per record is measured.
  - The time and the error of the last snapshot are in the status call and in the metrics.
  - Key patterns are matched without recursion; no limit on `*`.
- **Decided (picked by Claude, 2026-12-25), how these limits work:**
  - **Reply size:** each partition's part and the merged reply are each held against the limit; counted while rows are
    copied, not afterwards. An aggregation without a cursor has no such limit. The error of a key listing advises a narrower
    pattern, because `ListKeys` has no pages. Reason: checking only the finished reply does not protect the memory, and
    adding all parts up would refuse small replies on many partitions.
  - **Calls at once:** calls of `Data` and `Rations` from clients count, until the reply's body has ended. Calls passed on by a
    pod, replication, health and `Admin` are never refused, or a call already let in could fail half way. The default is
    measured: the smallest power of two from 1,024 up within 5% of the best calls per second. Clients do not retry
    a refused call. Keep-alive pings after 30 s and closes after 20 s without an answer; no setting.
  - **Cursor memory:** 256 MiB, but at most a quarter of the pod's memory limit. The embedded libraries have no such limit.
  - **Names:** `--max-calls`, `--max-cursor-bytes`, `--max-reply-bytes`; in Helm `server.maxCalls`, `server.maxCursorBytes`,
    `server.maxReplyBytes`. Empty is the server's default, 0 turns the limit off, as for the memory guard.
  - **Last snapshot:** `Database::last_snapshot()` gives time and error. The status has `last_snapshot_unix_ms` and
    `last_snapshot_error` for the master and every replica; metrics `rations.snapshot.last.timestamp` and
    `rations.snapshot.failures`, and one alert rule. Local snapshots only.
  - **`hashbrown`** stays if it saves at least 20 bytes per record and look-ups and inserts get at most 5% slower.
- **Decided (picked by Claude, 2026-12-28), work whose client gave up:**
  - A call keeps its place under the limit of calls until the blocking work that it began has ended. A write of several
    steps (rounds, partitions) is run to its end, and keeps the place until then. Reason: the work and its memory go
    on whether or not somebody waits, and a write must not stop half way.
  - A `NONE` write holds no place once it is queued. Reason: the queue is bounded.
  - Work passed to another pod is not counted there. Reason: a call that was let in must not fail half way.
- **Decided (picked by Claude, 2026-12-27), the reply limit:**
  - A search asks a partition for a part within the limit by sending the internal command's name in another case: the
    name is matched without its case, so an earlier version reads it, and no word is added that it would refuse. The
    plain name has no limit: it fetches the documents of an aggregation, also from an earlier version. During a rolling
    upgrade, a `Search` that an old pod answers is therefore not checked. Reason: aggregations have no limit, and a
    rolling upgrade must not fail them.
  - A page of more than 1,024 rows is first sized without copying anything, and unsorted rows are then copied shard
    after shard. Reason: a row in memory takes several times its bytes in the reply, so counting only while copying
    does not keep a refused query below twice the limit when records are small. A sorted or scored page that holds
    only some matches is bounded by the smallest rows, because which rows it holds is only known once they are
    picked. Pages of up to 1,024 rows are not slowed.
  - A part whose shard was written to while its page was picked is made again one shard after the other, holding the
    page so far and one shard's rows. Reason: memory stays near the limit without blocking writes.
- **Decided (picked by Claude, 2026-12-26), calls at once and cursor memory in detail:**
  - The recommended names, defaults and texts are taken as they are: they fit the flags that exist.
  - A `Node` made in code has neither limit; only the server's binary sets the defaults. Reason: a test or a benchmark should
    not meet a limit that it did not ask for.
  - What a cursor keeps is counted by the memory its lists and texts have taken, not by the length of the texts, and a cursor gives
    back the room of its list of rows as it is read. Reason: the limit is there to protect the memory.
  - A call counts as passed on by a pod if it has the header that pods set. A client could set it too; it is trusted, as every
    internal call is, because there is no authentication.
  - The chart refuses a limit that is not a whole number, such as `256Mi`. Reason: a unit would silently become 0, which is off.
- **Decided (picked by Claude, 2026-12-27):** `--max-calls` is 2,048 by default. It is the smallest tested power of two
  from 1,024 up at which every search and write shape is within 5% of its best calls per second; at 1,024 the bulk writes
  of 1,000 hashes reached 94%. The measurement is in `BENCHMARKS.md`, "Calls at once".
- **Decided (picked by Claude, 2026-12-25):** the server searches by the index definitions it holds in memory. A
  registry changed past the server's commands is not seen; tests make a half-done index change by sending the command
  to one pod. Reason: every change on a server comes through a command, a restore, a copy of slots or a promotion,
  which renew what is held, and reading the registry for every search costs time for a case that no server path makes.
- **Decided (picked by Claude, 2026-12-27):** both memory savings are kept: expiry times in a list by record id, and
  lists of records and distinct values that grow by a quarter. Reason: the growth by a quarter costs 6 to 8 bytes a
  record at exactly 1 M records, where doubling happens to fit, but saves 4 to 14% at 700,000 and 1.5 M.
- **Decided (picked by Claude, 2026-12-28):** when an entry fails in the middle of a run that is replayed side by side,
  other shards may already hold later changes while `applied_lsn` and the log stop before it, and a `REPLICA_OK` read
  may see them until a full sync puts it right. The replica asks for that sync until one begins, and may not lead
  meanwhile: its own replicas would resume after its log and never get those changes. No undo state is kept for a run. Reason: it would cost
  memory and speed on every run, for a case that means damage or a bug.
- **Decided (picked by Claude, 2027-01-02):** a replica that has not applied every entry its snapshot reflects resumes
  from a master of another term only if that master took over all of those entries. Else it makes a full sync. Reason:
  the master may have other entries at those LSNs, which would be skipped as reflected, and only the master can tell.
  - The replica asks for a full sync and names the newest LSN that its snapshot reflects beside it
    (`snapshot_reflects_lsn`). Reason: a master of an older version ignores that field and sends the full sync, so pods
    can be upgraded in any order.
  - The master resumes in spite of `full_sync` only if the history is the same, the data is of the term it took over
    from, and both the last applied and the newest reflected LSN are at most the LSN it took over at. Reason: an
    unneeded full sync only costs time, while a wrong resume leaves wrong data.
  - The field is 0 if the replica needs a full sync for another reason too, such as an entry that failed or data ahead
    of its log. Reason: those cases must never resume.
  - It holds until the last of those entries is applied, also after the replica resumed under the old master and
    applied a part of them. Reason: the danger is the same until then.
- **Decided (picked by Claude, 2026-12-30):** a snapshot written while a replica is resuming keeps what the loaded
  snapshot reflects, instead of writing no snapshot until then. Reason: with no snapshot, a clean stop in that time
  would lose entries that the replica has applied, and a clean stop loses no acknowledged write.
  - Each shard records the higher of the LSN its log ends at and the LSN that the loaded snapshot recorded for it.
    Reason: it holds the changes up to both, and the file format has one LSN per shard, so older versions read it.
- **Decided (picked by Claude, 2026-12-31):** a snapshot written while a replica is resuming also keeps the key of each
  record that had expired when the loaded snapshot was opened, so that a change to it after another restart still
  leaves no part of it. This matters while due records are not kept (`Database::keep_due` off).
  - Each key is a record without fields whose expiry is 0 (the Unix epoch), in the shard the key belongs to. Reason:
    the file format stays at version 3, and an older version reads a record that expired long ago and drops it.
    Loading takes exactly this form as the key only and never stores it, also with `keep_due` on. Any other due
    record without fields is a real one.
  - A key is written only if the snapshot holds no record with that key, seen under the same read lock: its shard has
    none, or one that is due and left out, as just after `keep_due` was turned off. Reason: a record that was written
    anew would else count as expired after the next restart, and lose its later changes.
  - The keys are held with each loaded collection, also one that reflects nothing past the LSN of the snapshot.
    Reason: the interval thread writes from the collections alone, a dropped collection takes its keys along, and a
    change within the resume can be to any collection.
  - They are taken away when the resume ends. Reason: nothing uses them after that, and snapshots do not grow for good.
- **Decided (picked by Claude, 2026-12-30):** a collection that reflects entries past the LSN of the loaded snapshot
  keeps that snapshot's hash seed and number of shards, whatever `--shards` says. Reason: one LSN per shard is only
  right for the new snapshot if its shards hold the same keys.
  - Any other collection gets the configured number of shards. It keeps the seed too if that is the stored number.
    Reason: each shard is then filled from one of the file, by one thread, and no thread waits for another.
- **Decided (picked by Claude, 2027-01-02):** opening a snapshot loads its shards side by side on all CPUs, and the
  database answers nothing until all is loaded. Reason: a part of the data would give incomplete search results
  without saying so, and the other pods of the partition answer meanwhile.
  - Each thread reads and indexes one shard of the file after the other, and there are up to as many as the thread pool has.
    There is no setting for it. What arrives as a stream (a full sync, a copy of slots, a restore from S3) is still
    read by one thread.
  - If the configured number of shards is another one than in the file, records are spread over the shards by a thread
    pool that exists only for this load. Reason: a program may open databases from the threads of the global pool of
    `rayon`. If those all wait for a load, a load that needed them would never end.
  - The file format stays at version 3. Opening first walks the whole file, which finds damage and notes where each
    shard begins. Reason: older pods must be able to read the file after a rollback, and that walk is small beside
    indexing. With it, nothing of a damaged file is ever loaded.
  - The records that are read but not indexed yet have one limit of about 32 MiB for the whole load, not one for each
    thread. A record larger than that is held by one thread at a time, beside it. Reason: a pod with many CPUs must
    not need more memory to start than its limit allows.
  - If a thread fails, the load waits until all have ended, and returns an error, also for a panic. Reason: no thread
    may still write when the next older snapshot is tried.
- **Decided (picked by Claude, 2027-01-02):** the speed of opening a snapshot is compared on 4 CPUs of one machine, with
  the code before and after. Reason: the speeds in the docs are from a cloud VM with 4 CPUs, so a number from another
  machine alone would prove little. The run with 10,000,000 records is made by hand and is no part of `make test`.
- **Decided (picked by Claude, 2026-12-30):** a fixed master ends the resume when it starts. The library does not end
  it by itself at a write: a database that writes itself or feeds another one calls `stop_resuming` after `open`.
  Reason: it cannot tell a write of its own from one that belongs to the log it resumes, such as a removal at expiry.
- **Decided (owner, 2027-01-01):** writes are back in under 3 s after a crash, a frozen pod or a dead node. The lock
  lasts 2 s. The price: writes pause when the Kubernetes API is away for more than about 1.5 s.
- **Decided (picked by Claude, 2027-01-01):** the lock is renewed every 0.5 s. Reason: 2 s for the lock plus at most 0.5 s until
  a replica has seen the last renewal leaves about 0.5 s for the takeover. A shorter interval would load the Kubernetes
  API more for little gain.
- **Decided (picked by Claude, 2027-01-01):** a replica plans its next look for the moment the lease runs out for it, if that is
  before its next regular look. The elector tells how much time is left, by the pod's own clock. Reason: two full
  intervals on top of 2 s would use up the whole 3 s.
- **Decided (picked by Claude, 2027-01-01):** one attempt to renew ends early enough that another one fits before the write
  window closes, and the next one then begins at once. Reason: if one attempt may take a whole lease, one hanging call
  stops the writes. An attempt that was given up never extends the write window, even if it is stored later. With a renew
  interval above half of the lease two do not fit, and an attempt gets a quarter of the lease, so that a healthy API
  still has time to answer.
- **Decided (picked by Claude, 2027-01-01):** if a write has no answer after 0.5 s, the pod that passed it on sends a health
  check to the target. Without a sign of life the target counts as silent: the write on its way is left alone, and later
  writes ask the other pods of the partition first. Only the newest check of a pod counts, as for reads. Reason: pods that
  are not the master refuse writes, so asking them is safe, and healthy writes cost nothing extra.
- **Decided (picked by Claude, 2027-01-01):** this holds for every call that only the master takes, and the check is also sent when
  the caller gives up before the 0.5 s. Reason: a client with a short deadline would otherwise go on sending its writes
  to the silent pod for good.
- **Decided (picked by Claude, 2027-01-01):** a silent pod gets a write again only after a sign of life, such as a health check or
  any answer of its own. If another pod takes the write, that one is asked first from then on. If no pod takes it, the
  answer is `UNAVAILABLE`, which clients may retry. Reason: otherwise each write would hang for seconds on the dead pod.
- **Decided (picked by Claude, 2027-01-01):** clusters that set both `leaseDurationMs` and `leaseRenewMs`, or upgrade with
  `helm --reuse-values`, keep their times. Reason: the chart must not override a user's value.
- **Decided (picked by Claude, 2027-01-01):** other waits that are derived from the lease shrink with it: a replica cut off from a
  living master stops answering reads after about 2 s, and an empty pod with the deprecated S3 sink may restore about 4 s
  after the last renewal. Reason: these rules are written in lease durations. S3 users whose Kubernetes API is often slow
  should keep a longer lease.
- **Decided (picked by Claude, 2027-01-01):** a clean shutdown keeps its waits. If they outlast the 2 s lock, the lock runs out and a
  replica takes over by the usual rule. Reason: this is safe, and the waits normally take milliseconds.
- **Decided (picked by Claude, 2027-01-01):** `make failover-test` has a case `freeze`, which pauses the node of the master with
  `docker pause`, resumes it once another pod has led for some seconds, and checks that the old master comes back as a
  replica. Reason: the other cases cover no pod that goes silent.

## Playground and benchmarks

- **Decided (owner, 2026-12-22):** the playground gets a Search lab page for indexes, full-text
  search, aggregation and cursors, with sample hashes loaded by one button. The entry of 2026-12-23
  below adds the forms it left out.
- **Decided (owner, 2026-12-23):** the playground works with any dataset, not only `products`. One
  dataset picker serves all pages, Search and Search lab become one page, and every client call is
  reachable, single hash, expiry and suggestion calls included. A dataset is the hashes under a set
  of key prefixes plus the indexes over exactly that set; the playground derives it, nothing is stored.
- **Decided (owner, 2026-12-23):** the sample rows the playground writes for a user's own fields follow
  the name and the type of each field: `city` gets city names, `price` realistic prices. A name it
  does not know falls back to the type. The rows hold only the fields of the chosen index, and they
  replace the fixed sample set for an index that exists.
- **Decided (owner, 2026-12-23):** the playground's `products` load is removed once generated rows
  work, because schema and seed are then dynamic. The write load of the cluster page writes generated
  rows for a dataset the user chooses. Only the failure tests may keep a load of their own, because
  hash calls have no `acks`.
- **Decided (owner, 2026-12-23):** the ready-made example "Products of a shop" is removed too. The other
  examples (articles, logs, people) give only a ready schema, which the user can edit before the index is
  made; the generated rows fill it, the same way as for a schema of the user's own.
- **Decided (owner, 2026-12-24):** describing an index estimates its memory in two numbers, in both libraries,
  over gRPC, in both clients and in the playground. Data size is the keys, the values (each stored once) and
  what finds a record or a value. Index size is what only searches use: record sets, words, tags and number
  ranges. A dataset with several indexes counts every copy of its records, because each index keeps its own.
- **Decided (picked by Claude, 2026-12-25):** on the playground's Search and Aggregate pages a dataset with one
  prefix, and "all keys" with the empty prefix, can leave the index to Rations: the engine supports the empty
  prefix, and the page could not reach it. A named index stays the default, so nothing changes for who does not
  ask. The choice is remembered, over other datasets and a reload, until an index is chosen. "Answered by" shows
  only with the automatic choice, because a named index is known already. A traced aggregation picks the index
  for the whole pipeline, because alone the first steps could be answered by another index, with other rows.
- The playground is a developer aid with no authentication. Its API refuses cross-site writes
  (`POST`, `PUT`, `PATCH`, `DELETE` need a matching origin). "Crash (grace 0)" is documented as a fast
  kill, not a lease expiry. Its isolated-master action applies to one election term and expires.
- **Decided (owner, 2026-12-15):** benchmarks run Rations alone; there is no Redis comparison.
  Report numbers with the machine and the command that produced them (`docs/BENCHMARKS.md`).
- **Decided (owner, 2026-12-30):** test builds optimise the engine and the libraries lightly, `make test` runs tests
  in parallel with cargo-nextest, and the playground's integration tests are one program.
- **Decided (owner, 2026-12-30):** `make test` runs the tests of `rations-server` with cargo-nextest too, but apart from
  those of the other crates: they have short time limits, and fewer tests then compete for the CPUs. Four tests run at
  once, for machines with 8 GB of memory; `NEXTEST_TEST_THREADS=8 make test` is faster on a larger one.
  Without cargo-nextest, `make test` still runs every test, only slower, so nobody has to install it.
- **Decided (picked by Claude, 2026-12-30):** `make test-changed` leaves out the tests of `rations-server` when only
  crates changed that it does not use, and every test when nothing changed. After any change it runs all the other
  tests: they take about two minutes, and some of them read files all over the repository. `make test` stays the check
  before a merge.
- **Decided (picked by Claude, 2026-12-30):** the split test that holds the copy back from the store asks for no
  number of writes per second, which a busy machine does not keep. It looks at the held-up hand-over for 5 seconds,
  then waits up to 30 seconds, as long as its other waits, for more than 50 further writes, so writes that stopped
  still fail it.
- **Decided (picked by Claude, 2026-12-31):** a test waits for the very event it means. The gate test waits for the
  write session as the third write that came to the shard, because the first insert and the queued write are the first
  two.
- **Decided (picked by Claude, 2026-12-31):** the large entries test keeps its checks and its time limits as they are,
  because it holds with all CPUs busy now that its large records live for an hour before they are persisted.
- **Decided (picked by Claude, 2026-12-31):** the test that restarts a replica from its snapshot compares exact
  positions at moments when nothing can move them: it takes the snapshot when the replica has applied everything the
  master logged, and reads the loaded position before the restarted pod can follow. "At least that position" would be
  a looser check.
- **Decided (picked by Claude, 2026-12-31):** the test that a copy is no replica gives its source partition 10 seconds
  for a confirmation instead of 2, because it is not about speed. With all CPUs busy and with four busy loops per CPU
  the slowest of 10,000 confirmed writes took 19 ms and 66 ms, and no report to the master failed, so no confirmation
  was seen to be held up. The limit stays under the test's 30 seconds: a write that is on its way when the replica
  dies waits it out before the next one is refused.
- **Decided (picked by Claude, 2027-01-01):** failover times are measured on a real Kubernetes cluster
  (`make failover-test`, a `kind` cluster of its own with its own kubeconfig file), because a pod delete and a drain
  include what Kubernetes does: eviction, the grace period, taking the pod out of the Service. The chart runs with its
  defaults on three workers, one pod on each, so the times are those without tuning and a drain takes one pod.
- **Decided (picked by Claude, 2027-01-01):** it breaks the master in four ways, which take different paths in the
  election: SIGKILL to the process, `kubectl delete pod` with the normal grace period, `kubectl drain`, and
  `docker pause` of its node (`freeze`). Each is measured 5 times by default, because the time depends on where in the
  renewal interval the failure falls.
- **Decided (picked by Claude, 2027-01-01):** the time runs from right before the command that causes the failure to the
  end of the first good call that began after the first failure, because an old master that shuts down can still
  answer for a moment. A call that got an error failed when the error came. A call that got no answer within its 2 s
  failed at its start, so that a call that hangs cannot hide 2 s of outage. The time of the last failed call is
  printed too, because some calls still fail after the first good one.
- **Decided (picked by Claude, 2027-01-01):** a write and a read start every 50 ms, each on a new connection and without
  a retry, so that a call that hangs hides nothing. They go to one address in front of all ready pods. The read is good
  only with the value that was written: an empty answer of a new master is no recovery.
- **Decided (picked by Claude, 2027-01-01):** `make failover-test` fails only when a case cannot be measured, not when a
  time is long, because no target is set. It is not part of `make test`, which needs no Kubernetes.
- **Decided (picked by Claude, 2027-01-01):** the chart makes one PodDisruptionBudget per partition with a fixed
  `maxUnavailable: 1`. One budget for the whole release could still let all pods of a partition go. It needs no change of
  the server: a new pod is ready only once it is in sync, so the next eviction waits for it.
- **Decided (picked by Claude, 2027-01-01):** the budgets are on by default, also when an upgrade with `--reuse-values` does
  not know the value, because a drain should be safe without extra work.
- **Decided (picked by Claude, 2027-01-01):** with `replicas: 1` there is no budget. One that allows an eviction protects
  nothing, and one that forbids it blocks every drain.
- **Decided (picked by Claude, 2027-01-01):** with `autoGrow` the chart makes the budgets up to `autoGrow.maxPartitions` in
  advance. A budget without pods does no harm, and the controller needs no new rights and no new code.
- **Decided (picked by Claude, 2027-01-01):** users with budgets of their own delete them before the upgrade or turn off
  those of the chart, because Kubernetes refuses to evict a pod that two budgets match. The guide says so.
- **Decided (picked by Claude, 2027-01-01):** the NetworkPolicy is off by default, and when it is on it is closed to clients
  until `networkPolicy.allowFrom` names them, as a list of NetworkPolicy peers. All calls share one port, so a policy that
  is open to everyone would protect nothing. The notes of the chart warn while the list is empty.
- **Decided (picked by Claude, 2027-01-01):** the NetworkPolicy limits only incoming traffic. Outgoing calls go to the
  Kubernetes API, DNS, S3 and the receiver of the metrics, whose addresses the chart does not know.
- **Decided (picked by Claude, 2027-01-01):** drains are tested by a script of their own (`make drain-test`, a `kind` cluster
  of its own), because `make helm-test` uses a cluster of the user, whose nodes must not be drained.
- **Decided (picked by Claude, 2027-01-01):** the drain test starts all pods on one worker, because only then would a drain
  without a budget take a whole partition at once. It looks at ready pods all the time, and at the records and the
  replicas in sync after the drains, because `ClusterStatus` may name no master for some seconds during a failover.
- **Decided (picked by Claude, 2027-01-01):** the Search and the Aggregate page say that a query was stopped at its time
  limit only if the status is 504 and the error names `timeout_ms`. The server also answers 504 when a call between pods
  runs out of time, and changing the limit does not help then.
- **Decided (picked by Claude, 2027-01-01):** the text then says to raise or clear the time limit, and that the options or
  the steps are kept, like the texts for other failures. "Try this page again" on the Search page stays.
- **Decided (picked by Claude, 2027-01-01):** a browser test checks these texts and that an empty time limit sends none,
  because only a real page shows what an empty input sends. It fakes the failing answers: whether a real query passes a
  tiny limit depends on the speed of the machine.
- **Decided (picked by Claude, 2027-01-01):** the steps of `make scaling-test` are 1, 2, 4, 8 and 16 cores with one
  partition, then 1, 2, 4 and 8 partitions with 2 cores each on the same server. The step that is in both tables is
  measured once. Each line can then be read on its own.
- **Decided (picked by Claude, 2027-01-01):** a "pod" in it is one `rations-server` process held to its cores with
  `taskset`, without Kubernetes, and `--partition-peers` connects the partitions. The server takes its number of
  shards from the CPUs it may use, so it behaves as in a pod of that size, and the rented machines need no cluster.
- **Decided (picked by Claude, 2027-01-01):** one core means one physical core, of which one hardware thread is used,
  as `lscpu` lists them. Two threads of a core are not two cores and would make the scaling look worse, or the number
  of cores better, than it is.
- **Decided (picked by Claude, 2027-01-01):** the servers run with their defaults, one master per partition, without
  replicas and snapshots. That is what a user gets, and replicas on the same machine would take cores away.
- **Decided (picked by Claude, 2027-01-01):** the command is `deploy/scaling/run.sh` with environment variables as
  settings, like the other scripts under `deploy/`. The work is done in Python, as in other scripts there, because it
  follows many programs at once and has to end them all after a Ctrl-C.
- **Decided (picked by Claude, 2027-01-01):** the load program is an example of `rations-client` and uses the public
  client, because that is what an app would see. It turns the client's retries off, so that no failed call stays
  hidden, and an answer with a wrong number of results counts as a failure.
- **Decided (picked by Claude, 2027-01-01):** the calls are a hash set, a tag search and a sorted aggregation with the
  shapes of `make bench-grpc`, and the total number of records is the same in every step. One write and two reads show
  the scaling in a table that is easy to read.
- **Decided (picked by Claude, 2027-01-01):** the calls under way at once grow with the cores, 32 for each, and the
  clients share them evenly, with a connection to each partition for every 8. A fixed number would leave 16 cores idle
  or overload one.
- **Decided (picked by Claude, 2027-01-01):** a call counts if it ends in the window. The window opens 0.5 s after the
  clients start together, and they go on calling until the windows of all are closed, so that no client counts while
  another is not calling yet or any more.
- **Decided (picked by Claude, 2027-01-01):** a rate is marked if a client machine was above 80 % busy in any of its
  runs, not only in the median one, because a mark too many does less harm than one too few.
- **Decided (picked by Claude, 2027-01-01):** for other machines the programs are built on Debian 12 with Docker, and
  with cargo if every machine is `local`. What is built on a newer system may not start on an older one. Nothing is
  installed on the machines.
- **Decided (picked by Claude, 2027-01-01):** SSH uses the user's own settings and keys, never asks for a password and
  keeps the check of host keys on. The servers listen only on `SERVER_ADDR`, and the document asks for a private
  network, because Rations has no login and no encryption.
- **Decided (picked by Claude, 2027-01-01):** `make scaling-test` refuses to start if another program on the server
  machine listens on one of its ports. Its clients could otherwise write their records into somebody else's
  `rations-server`.
- **Decided (picked by Claude, 2027-01-01):** the tables go to standard output and the progress to standard error, and
  the command does not change `docs/BENCHMARKS.md`, so that the user can look at the result first.
- **Decided (owner, 2027-01-02):** a pod can also offer its metrics to a Prometheus that scrapes it. This stands next to the
  push of 2026-12-25 and replaces nothing.
- **Decided (picked by Claude, 2027-01-02):** the scrape port is off by default, like the push. An upgrade then restarts no
  pod, and no port without a login opens unasked.
- **Decided (picked by Claude, 2027-01-02):** the metrics have a port of their own with plain HTTP, and no Service names it.
  Prometheus scrapes each pod itself, a client Service that is open to the outside must not show the metrics, and a
  NetworkPolicy can treat the two ports differently.
- **Decided (picked by Claude, 2027-01-02):** the Helm setting is one value, `metrics.scrapePort`, and the examples use 9464, the
  usual port of OpenTelemetry's exporters for Prometheus.
- **Decided (picked by Claude, 2027-01-02):** `networkPolicy.allowMetricsFrom` is a list of its own, because a Prometheus needs no
  right to read or write data. The examples select a namespace and pods, never a broad range of addresses.
- **Decided (picked by Claude, 2027-01-02):** `job` and `instance` come from the scrape config in the guide, not from the endpoint.
  Prometheus sets these two itself, and the alerts then tell two clusters apart as they do with the push.
- **Decided (picked by Claude, 2027-01-02):** while the snapshot loads the endpoint answers 503. There are no numbers yet, and an
  empty answer with 200 would look healthy. The port is opened before the load, so one that is in use is found out at once.
- **Decided (picked by Claude, 2027-01-02):** the text format is written in our own code from the numbers that the OpenTelemetry
  library collects. The HTTP side uses `hyper` and `hyper-util`, which were in `Cargo.lock` already, and not `axum`, whose
  server has no time limit for a connection that stays silent.
- **Decided (picked by Claude, 2027-01-02):** push and scrape each have an OpenTelemetry pipeline of their own, made from the
  same list of instruments. In one pipeline the library lets the reading for one also leave numbers for the other, which
  would then report once more what is gone, such as the lag of a replica after a failover.
- **Decided (picked by Claude, 2027-01-02):** a connection to the metrics port has one request and ends after at most 10 s, which is
  the usual time limit of a scrape, so that silent clients do not pile up.
- **Decided (picked by Claude, 2027-01-02):** the metrics port of a pod holds at most 32 connections at once. A scrape is
  short and only a few Prometheus servers ask at once, so this leaves much room, and it is small next to the open files
  that the port shares with gRPC.
- **Decided (picked by Claude, 2027-01-02):** the 32 is a constant in the code, like the 10 s, and not a setting. Nobody
  needs another number so far.
- **Decided (picked by Claude, 2027-01-02):** a connection above the 32 is closed at once without an HTTP answer. If it
  waited, a queue of silent clients could block the port for minutes, as each 32 of them may take 10 s. A 503 would take
  more work and time for each connection that is too many, which is what the limit should avoid.
- **Decided (picked by Claude, 2027-01-02):** while others hold all 32 places, scrapes fail too. The limit protects the
  server and its calls and keeps no place for Prometheus. Who may reach the port is for the NetworkPolicy to say.
- **Decided (picked by Claude, 2027-01-02):** `--metrics-listen` with the port of `--listen` stops the start and says so. The error
  would otherwise name only the other one.

## Open questions
The owner answers each, or an agent chooses (see the top of this file). Delete the line
when the answer is recorded above.

None.
