---
status: started
with: ahmetasik
group: 2-an-alternative-1fa4
groupTitle: 2. An alternative to Mongo search
---
# Let an index set the language of its stems

> An index definition can set `language` to more than English, so the language of its stems is set once.

Today an index definition accepts only `english` as its `language`, so an index of Spanish texts must name the analyzer `spanish` on every text field. After this change the definition can say `language: spanish` once. Every text field that names no analyzer of its own then uses the Spanish rules for stopwords and stems, also a field that is added to the index later. A field that names its own analyzer keeps it. Indexes without a language, or with `english`, work and are stored exactly as before. It works in the Rust and Go libraries, both clients, the server and the playground.

## Done when

- [ ] An index created with `language` set to `spanish` and a text field without an analyzer finds a stored `zapatos` by `zapato`, and `index_info` shows the analyzer `spanish` for that field. The same holds for each of the 16 other languages with stems: the field shows that language as its analyzer, and `analyze` by that field's analyzer name gives its stems. Proof: a new test in crates/rations/tests/features_index.rs.
- [ ] In an index with `language: spanish`, a field with its own `analyzer` (also `english`, or a custom one) keeps it, a field with `no_stem` stays `standard`, each version of a field with `languages` keeps the analyzer it names, and tag, numeric and `no_index` fields show no analyzer. Proof: a new test in crates/rations/tests/features_index.rs.
- [ ] A text field without an analyzer that `alter_index` adds to an index with `language: spanish` gets the analyzer `spanish` and finds words by their Spanish stems in records stored before. This also holds after a synonym group was set and after the database was saved and opened again. Proof: new tests in crates/rations/tests/features_index.rs and crates/rations/tests/features_snapshot.rs.
- [ ] An unknown language, such as `klingon`, is refused by name when the index is created, also if the index has no text field, and no index is created. The name is read in any case (`Spanish` works like `spanish`). `standard`, `keyword` and the name of a custom analyzer are refused as a language. Proof: a test in crates/rations/tests/features_index.rs, and the parser tests in crates/rations-server/src/commands/index.rs.
- [ ] An index without `language` and one with `language: english` have the same stored definition bytes as before this change, and give the same analyzers and search results. A definition with another language is the same after it is stored and read back, also together with custom analyzers, a priority and synonym groups, and damaged bytes are refused. Proof: unit tests in crates/rations/src/index.rs.
- [ ] Over gRPC on a cluster with several partitions, `CreateIndex` with `language: spanish` and then `AlterIndex` with a new text field without an analyzer make both fields `spanish` in `GetIndex` and findable by Spanish stems on every partition. Sending an alter again after only some partitions made it finishes it, and sending it once more when all have it is refused as a duplicate field. Proof: new tests in crates/rations-server/tests/analyzers.rs and crates/rations-server/tests/alter_again.rs.
- [ ] The Go library and the Go client create an index with `Language: "spanish"` whose text field without an analyzer finds `zapatos` by `zapato`. Proof: new tests in go/rations_test.go and go/client/client_test.go, run with `make go-test` and `make go-client-test`.
- [ ] The playground's create-index request takes `language`, and the form has a choice for it with `english` as the default. An index made with `spanish` shows its plain text field with the analyzer `spanish`, and an unknown language shows the server's error. Proof: a test in crates/rations-playground/tests/playground/lab_analyzers.rs and the row `CreateIndexRequest.language` as `Body("language")` in coverage.rs.

## Not included

- The search option `language`, which keeps taking only `english`. A query already follows the analyzer of each field it looks in, so it has the right stems without it.
- A hash field that names the language of its own record (`LANGUAGE_FIELD`), which stays refused.
- Changing the language of an index that exists.
- Showing the language of the index as a value of its own in `index_info` and `GetIndex`. The analyzer of each field shows it.
- A way to have Spanish stopwords without stems. `no_stem` keeps meaning `standard`.
- Giving a default analyzer to the versions of a field with `languages`, or a custom analyzer as the default of an index.
- New languages, such as Greek or Hindi, and accent folding in languages other than English.

## Assumed

- Decision: the owner's decision of 2026-12-15 refuses another `language` "until the owner asks for them". This task is that request, so the builder updates that entry in docs/DECISIONS.md for the index option only. A hash field that names the language stays refused.
- Decision: an index language means the built-in analyzer of the same name, for each text field that is indexed and has no `analyzer`, `no_stem` or `languages`. Reason: stems, stopwords, highlights and scores then work as they do for a field that names the analyzer, with no second set of rules.
- Decision: `chinese`, `japanese` and `korean` are accepted too, although they have no stems. Reason: a user expects every language that an analyzer has. If the build or its dictionary is missing, creating the index fails with the same error as for a field with that analyzer, also when the index has no text field yet.
- Decision: the language is kept in the stored definition, in lower case, so that fields added later follow it. Reason: otherwise the language would not be set once. It is written only when it is not English, so other definitions keep their bytes.
- Decision: a field without an analyzer is given the language's analyzer when it is created or added. In an alter on the server, the added fields get it from the stored definition before they are compared with the fields a partition has. Reason: otherwise a repeated alter would not see that a partition is done.
- Decision: a pod of an older version refuses to read a definition with another language instead of reading it wrongly, as it does for a new filter. The docs say to use the option only once every pod runs the new version.
- Decision: `no_stem` stays `standard`, with English stopwords, also in an index with another language. Reason: the docs define it so, and an extra analyzer for each language is not part of this task.
- Decision: an unknown language keeps today's error text, `the language klingon is not supported by Rations`. Existing tests that use `german` or `french` as a refused index language are changed to an unknown one or to the new behaviour. No check is removed.
- The option already passes through the gRPC contract, both clients and the C API. Only their comments change there, and go/client/pb is generated again with `make go-client-proto`.
- The builder updates docs/SPEC.md section 3, docs/FEATURES.md (the row `language` of an index becomes Supported and names its tests), docs/GUIDE.md, docs/PLAYGROUND.md if it lists the form, and docs/DECISIONS.md.
- `make lint` also has to pass before a merge.
