# Rations: what the product guarantees

This is the source of truth for behaviour. `docs/FEATURES.md` lists every feature with its
limits and its proof; `docs/DECISIONS.md` says why the non-obvious choices were made. When code
and this file disagree, one of them is a bug: ask the owner which.

## 1. What Rations is

Rations is an **in-memory search and aggregation engine** for structured records. It ships as:

- a **Rust library** (`crates/rations`) that an application embeds;
- a **Go library** (`go/`) that embeds the same engine through cgo (`crates/rations-ffi`, the
  only crate allowed `unsafe`);
- a **gRPC server** (`crates/rations-server`) that runs on Kubernetes as a partitioned, replicated
  cache, with a **Rust client** (`crates/rations-client`) and a **Go client** (`go/client`, no cgo).

You write hashes, define indexes over them, and search or aggregate with query strings and typed
options. Every operation is a typed call with a name of its own, and no public API takes command
words. Rations is not Redis, does not speak the Redis protocol, and is free to differ wherever its
own design is better (`docs/FEATURES.md` lists what is supported). Apps in Kubernetes use the
network clients. The embedded libraries serve as an in-process cache and as the engine under the
server.

**Not goals:** compatibility with Redis clients or error texts, other Redis data types, scripting,
pub/sub, modules, geo and vector indexes, TLS and authentication (left for later), removing
partitions, global snapshots across partitions, more than one region. Rations is a cache, not a
database (§8.1): a search layer beside the application's own store. The app keeps its source of truth
and reloads Rations after a failure.

Rations is under the MIT or the Apache-2.0 license, at the user's choice, and every image holds both
license texts. `THIRD-PARTY-NOTICES.txt` at the top of the repository has the notices of all that is compiled in from
others: the copied files, the Rust crates, and the Rust standard library with the crates in it, from the toolchain
that the file was made with, whose version it names.

## 2. Data model

Two layers, one engine. A record is flat: field names map to values, and a `Tag` field holds
several values. There is no nested document or array type; an application flattens nested data
before it writes it (`docs/GUIDE.md`, "Hashes").

**Collections (the engine layer, Rust API).** A *database* holds named *collections*. A collection
is a set of *records*: a unique key maps to `{field: value, …}` plus an optional expiry time. Its
*schema* declares the indexed fields, each `Text`, `Numeric` or `Tag`. Only indexed fields can be
filtered, sorted or grouped; other fields are stored and returned.

- `Text`: compared byte for byte. With the `words` option the value is split into words, folded to
  lower case, and matched by word (full-text search, §3).
- `Numeric`: a finite 64-bit float, parsed on write; a value that is not a finite number fails the
  whole write. Returned in canonical form (`"10.50"` reads back `"10.5"`, never with an exponent).
  Whole numbers are exact to about 9 × 10¹⁵.
- `Tag`: a value split on a separator (default `,`), parts trimmed and lower-cased unless the field
  is case-sensitive, empty parts dropped (kept with the field option `index_empty`). One record can
  hold many tags.
- A field name may be any string, including the empty one. A database keeps at most
  `Config::max_field_names` distinct field names (default 65 536, never reclaimed).

**Hashes and indexes (the search layer, `rations::engine::Rations`).** A hash is a key with named
fields, stored as bytes. An *index* is made by `create_index` from an *index definition*
(`IndexDefinition`): its name, key prefixes, fields (`text`, `tag`, `numeric`) and options. A hash
whose key starts with a prefix is part of the index as soon as the write returns. Several indexes
may cover the same hash, each holding its own copy. A definition may carry a `filter` expression:
only hashes for which it is true are indexed, and a hash that fails it stays a plain hash until it
passes. A hash outside every index is a plain hash. Dropping an index keeps its hashes unless asked
to delete them. An *alias* (`add_alias`) is another name for an index.

Reserved names: collections and keys starting with `__` belong to the engine.

## 3. Search

The Rust and embedded Go libraries enforce `timeout_ms` (`Timeout` in Go) for search by index
and by key prefix. Zero or an omitted limit is unlimited. The accepted millisecond range is 0
through 9223372036854775807. One monotonic deadline covers query preparation, lock waits and all
shard work, including parallel shards. A query with a limit does not wait for worker
threads that other work keeps busy: the calling thread does the work itself. Work checks at phase
boundaries and roughly every 4,096 iterations in long loops. Tokenizing an individual text can
finish before the next check.
An expired query returns no partial result and releases its shard locks before returning.
Rust returns `Error::QueryTimeout(ms)`. Embedded Go callers can use
`errors.Is(err, rations.ErrQueryTimeout)` and the error message includes the requested milliseconds.
The C API reports this error with status 2.
Both Go packages send a positive duration under one millisecond as one millisecond, truncate
larger durations to whole milliseconds, and omit nonpositive durations. Over gRPC the limit holds on every
partition, and the deadline of the client's call is a limit too (section 8.2, "Time limit of a query").

A search (`search`) is a query string plus typed options: `SearchOptions` in the libraries and the
clients, the fields of `SearchRequest` over gRPC. This file uses the Rust names. Go writes most of
them in CamelCase (`sort_by` is `SortBy`), and `docs/FEATURES.md` gives the names that differ.

- **Query language:** `*`; `@f:{a | b}` on tags with prefix, suffix, infix and wildcard patterns;
  `@f:[lo hi]` on numbers with exclusive `(` and infinite bounds; words, prefixes, phrases, fuzzy
  `%word%`, suffix `*ing` and infix `*ell*` terms on `text` fields; AND (space), OR (`|`), NOT (`-`)
  and parentheses; `~` (a should part); `$param` with the option `params`; `dialect` 1 to 4. A term the
  index cannot answer fails with a clear error and never with a different answer.
- **Should parts:** `~` before a term, a field or a group makes it a part that never decides which records are
  found, only their score: `shoes ~red` finds what `shoes` finds, and those with `red` too score higher.
  - The part stands for every record wherever it is: `~red` alone and `shoes|~red` find all, and `-~red` none. For
    "any of these words" there is `red|shoes`.
  - `~` covers one term, field or group in every dialect: in `~red shoes` the word `shoes` must be there, also in
    dialect 1, where a `-` reaches further. A `~` right after another adds nothing.
  - Where stopwords leave only should parts of an AND, it finds what it does without them: `the ~red` finds nothing,
    and in `(the ~red) shoes` the group is left out, `~red` with it. A stopword in a should part adds nothing: `~the`
    alone finds every record.
  - A part without a word (a tag, a range, a negation) is an error that says so, as it would do nothing. A group with a
    word may hold them: `~(red @brand:{acme})` raises only the records that match all of it.
  - Synonyms, stems, `verbatim`, `in_fields`, highlights and the languages of a field work in it as without `~`.
- **Words:** a `text` field of an index is matched by its words, in any case. Stemming is on, in
  English unless the index or the field says otherwise. `no_stem` turns it off for a field and `verbatim` for
  a query. The option `language` of a search takes only `english`; another one is refused by name. Phrases work on every
  `text` field except a `keyword` or gram field (see **Analyzers**). `slop` and `in_order` apply to
  plain-word queries. An index with the storage option `NoOffsets` refuses all three.
- **Analyzers:** an index definition may name an analyzer for each `text` field: a built-in one (`standard`,
  `keyword`, `english` or another language, `chinese`, `japanese` and `korean` among them) or a custom one it
  defines. `no_stem` together with a named analyzer, two analyzers on one field, and an unknown name are
  errors. A field is indexed with its analyzer, and a query word goes through the analyzer of each field it is
  looked for in; all the terms made of it must be in the document:
  - `english` cuts words, writes them in lower case, drops English stopwords, folds accents and adds the English
    stem of each word; a word under 4 bytes, or one that is not valid UTF-8, gets none. It is the
    default. `standard` is the same without stems, and `no_stem` means `standard`. `keyword` makes
    the whole value one term, as it is written.
  - In `english` and `standard`, `cafe` and `café` match in both directions, including phrases,
    patterns, fuzzy terms, `@f:{…}`, plain text and synonyms. Pattern length and fuzzy edits count
    characters after folding. Stopwords are checked before folding, so `thé` is kept. Highlights
    use the original byte ranges, including any combining marks. Stored values, tags, `matched_terms()`,
    sorting and grouping compare or display their usual spellings. Existing indexes gain folding
    when loaded because their terms are built from the stored records.
  - The other languages are `spanish`, `german`, `french`, `italian`, `portuguese`, `russian`, `turkish`,
    `arabic`, `danish`, `dutch`, `finnish`, `hungarian`, `norwegian`, `romanian`, `swedish` and `tamil`.
    Each keeps accents and uses its own stopwords and stems. A word under 2 characters (3 in `spanish`)
    gets no stem, and neither does one that is only endings (Turkish `leri`).
  - In every language, `english` and `standard` included, these marks separate words too, also in a query:
    `?`, `¿`, `¡`, the quotation marks `«`, `»`, `„`, `“`, `”`, `‘`, `‚` and `’`, `…`, the dashes `–` and `—`,
    the no-break spaces U+00A0 and U+202F, and the Arabic `،`, `؛` and `؟`. A backslash before one does not keep
    it in the word. A prefix, suffix, infix or fuzzy term is read without the marks at its ends, before the
    length and stopword checks (`¿zap*` is `zap*`). One with a mark inside matches nothing, and so does one of
    marks only; neither is an error. The tokenizers of a custom analyzer that work on words (`standard`,
    `ngram`, `edge_ngram`) cut at the marks as well.
  - A plain `'` inside a word of a query string is an error, whatever the analyzer, unless it is escaped
    (`Ankara\'da`) or in quotes (`"Ankara'da"`). In a `text` it needs neither, and `’` never does.
  - In `french` and `italian` the article before an apostrophe (`'` or `’`) is a stopword: `l'homme` is `homme`.
    In `romanian`, `ș` and `ț` count as `ş` and `ţ` in the stopwords and the stems; the word itself is indexed
    as it is written.
  - `turkish` writes `I` as `ı` and `İ` as `i` in lower case, for the terms, a query of any kind, sorting and
    grouping. Its letters are not folded: `sisli` and `şişli` are two words. An apostrophe (`'` or `’`)
    ends the word, and what follows up to the next separator or mark is left out: `Ankara'da` is `ankara`. A
    query leaves it out too; in a `text`, one field with this analyzer does that for all the fields, as with a
    stopword, but for a `chinese`, `japanese`, `korean` or `keyword` one or one with a regex tokenizer, which
    read the word as it is written.
  - `chinese` cuts the text into words with a dictionary, also names and other words that it lacks,
    and writes Latin letters in lower case. The case makes no difference to the cut: `T恤` and `t恤` are the
    same word. A Latin word is never cut to make such a word of its end: `Android版` is `android` and `版`.
    It has no stems, and an English stopword is a word.
    - The shorter words inside a long one are indexed too, each with its own bytes and all with the
      position of the long word: `大学` finds `清华大学`. A phrase, `slop`, `in_order` and the length of a
      field count the long word once. A word, text or phrase of a query is cut in the same way, and only
      its long words are looked for. All the words made of one query word must be there, in any order; a
      phrase asks for them side by side.
    - Particles of one character (`的`, `了`, `吗`, also `地`, `过` and `等`) and what has neither a letter
      nor a digit (punctuation, emoji) are not indexed, take no position and are left out of a query. A
      single letter that is neither Chinese nor ASCII (`é`, `ж`, `カ`) is a word of its own. Bytes that are
      not valid UTF-8 separate words, and a query word of them matches nothing.
    - Simplified and traditional text do not find each other. The dictionary knows the common traditional
      words, but few of the shorter ones inside them, and it cuts some names wrongly (`臺灣大學` is `臺` and
      `灣大學`).
    - A pattern or fuzzy term is not cut: it is compared with each stored word, long or short, without the
      marks at its ends, which are `?` and all that are not ASCII. With such a mark left inside it matches
      nothing. The limit of two characters holds, and one edit is one character. A backslash in a value is no
      escape.
    - A highlight marks the bytes of the word looked for, also inside a long one; words that overlap are
      marked as one. A summary starts and ends with a whole word.
    - It needs the Cargo feature `chinese` of `rations`, which is off by default and on in the server.
      Without it the name is an error that says "not in this build", and it still cannot name a custom
      analyzer.
  - `japanese` and `korean` cut the text into words with a dictionary too, and take from it what kind of
    word each is. What holds for `chinese` holds for them, but for the following:
    - No word is inside another: each has a position of its own, but for the two readings of a Korean word
      below.
    - `japanese` indexes the base form that the dictionary gives (IPADIC): `食べる` finds `食べました` and `食べなかった`,
      and a query word is cut and written in its base form too. Particles, auxiliary verbs, conjunctions,
      fillers and symbols are left out; the words that a verb needs (`いる`, `する`) are not. A long name is cut
      into its words (`東京都` is `東京` and `都`), and so in every text: the cut of a noun does not depend on what
      stands beside it. In a row of nouns without a space the dictionary may see the borders elsewhere
      (`京都大学図書館` is `京都大`, `学` and `図書館`, and `京都` does not find it).
    - `korean` indexes the parts of a word that the dictionary gives (ko-dic): `학교` finds `학교에서`, `도서` and
      `도서관` find `도서관`, and `만나다` finds `만났습니다`. Particles, endings, the suffixes that make a verb or an
      adjective, the copula (`이다`) and symbols are left out.
    - The dictionary form of a Korean verb or adjective is its stem and `다`, and finds the other forms: `가다`
      finds `갔다` and `간다`. A word that the dictionary takes for a noun, but that is written like such a form
      and stands alone, is both, at one position: `오다` finds `왔다`, and the name `기시다` finds `기시다는`.
      Either reading is enough for a match, in a phrase too, and `verbatim` keeps both. In the score each reading
      that a value has counts as a term: for `오다`, a value that is `오다` alone counts both, and one with `왔다`
      counts one. Where the dictionary takes the word for the verb, it is only that: `기시다는` does not find
      `총리 기시다`, though `기시다` does.
    - The dictionary sees some Korean forms as those of another verb, and they are not found: `가는` as `갈다`,
      `걸었다` as `걷다`, and `판다` (a panda) as `팔다` where it is alone at the end of a text, as in a query of
      that one word, which does not find `판다는`.
    - A letter of a script that the dictionary does not know is a word or a part of one, as `학교` is for
      `japanese`. Only what has neither a letter nor a digit is left out as a symbol.
    - A combining character, such as the voice mark of a decomposed `が` (`か` and U+3099, as in macOS file
      names), is not joined with its letter. A decomposed word is not cut as the composed one is, and neither
      finds the other: write values and queries in the composed form (NFC). A highlight does not part a letter
      from its mark.
    - A highlight marks the word as the text has it, without what is left out after it: `<b>食べ</b>ました`.
      Where a Korean syllable holds the end of one part and the start of the next, each part has the bytes
      of all of them: `만나다` marks `<b>만났</b>습니다`.
    - A pattern or fuzzy term is compared with what is indexed, the base form or the part: `食べ*` finds
      `食べました`, and `食べま*` finds nothing.
    - The case of a letter makes no difference to the cut. Full-width letters (`Ａ`) are other letters than
      `A`, as in `chinese`. A row of Latin letters is one word, but one of full-width letters is cut where the
      Japanese dictionary has shorter words.
    - The Cargo features are `japanese` and `korean`, off by default and on in the server. The dictionaries
      are files: the folders `lindera-ipadic` and `lindera-ko-dic` in the directory that the app names
      (`Config::dictionary_dir`, `--dictionary-dir`, `Options.DictionaryDir` in Go). Without a directory, or
      with a folder that is missing, damaged or of another format, the name is an error, which names the
      folder. All files are checked when a dictionary is opened: that they are whole and that all numbers in
      them lead to a place. What is not seen is a value replaced by another one that fits as well: a cost, an
      id, a letter of a word or the text about it. The words are then cut or written wrongly. The databases of
      one process share a dictionary in one folder. The files must not change while one is open.
  - A stored index whose analyzer this build lacks, or whose dictionary cannot be used, is an error that names
    the index, the analyzer and what is missing (`Error::MissingAnalyzer`). `Database::open` fails with it and
    loads no older snapshot instead. A replica takes neither a copy nor a log entry with such an index, also
    one between the shards of a copy, and is not ready; if `alter_index` gives an index such a field, the
    replica stops before the change and keeps the index as it was. A database that has only the start of such
    a change is refused in the same way. A master that finds one in S3 stays `restoring` and leaves the store
    as it is. The pods of a new partition take no copy of the slots with such an index, so a split hands none
    over to them.
  - The indexes are built from the records on every load, so a build with another version of the dictionary
    opens the data and cuts it anew. Pods do not compare their versions.
  - A custom analyzer is one tokenizer and a list of filters that run in the order given. The
    tokenizers are `standard` (words), `keyword`, `ngram` and `edge_ngram` (`min` to `max`
    characters of a word, anywhere or from its start), `regex_split` (the matches of `pattern`
    separate the terms) and `regex_capture` (each match of `group` of `pattern` is a term). The
    filters are `lowercase`, `english_stopwords`, `english_stem` and `fold_accents`; in the Rust library
    `Filter::Stopwords` and `Filter::Stem` take any language, and the first one other than English gives
    the chain its lower case and its rule for apostrophes. A *gram field*
    has the tokenizer `ngram` or `edge_ngram`.
  - A custom chain folds accents only when it lists `fold_accents`. It removes marks from Latin
    A–Z and a–z in composed and decomposed spellings. It also maps `ß`, `æ`, `œ`, `ø`, `ł`, `đ`,
    `ð` and `þ` to `ss`, `ae`, `oe`, `o`, `l`, `d`, `d` and `th`, preserving case. Other
    scripts, invalid UTF-8, positions and byte ranges are preserved. The engine uses
    `unicode-normalization` for canonical decomposition. Snapshots and write logs keep the filter
    name and order. Readers that do not know the name reject the definition. Its wire value is 4
    in gRPC and 3 in the embedded Go/C API.
  - A gram tokenizer cuts a word after its accents are folded, wherever `fold_accents` stands in
    the list, so a gram field finds `straße` by `strasse` whatever the gram sizes. A stopword filter
    that stands before `fold_accents` still reads each gram as the text has it: `thé` keeps its gram
    `the`, and the query `thé` finds only the values that have it. A query for a longer word does not
    ask for such a gram if it has others, so `théatre` and `theatre` find each other.
  - In the Rust library's collections, a value or pattern given to a filter on a word field that
    folds accents is folded like the field's words.
  - Grams need `1 <= min <= max <= 15`. A pattern has the syntax of the Rust `regex` crate and at
    most 1,000 bytes. One that does not compile or can match the empty string is an error, and so is
    a `group` the pattern does not have. So is a custom analyzer with the name of a built-in one or
    a name given twice. An index that defined an analyzer before its name, such as `spanish` or
    `chinese`, became a built-in one keeps its own.
  - `alter_index` adds fields that use the analyzers of the index, but no custom analyzer.
  - Only the first 256 characters of a word are cut into grams, in a stored value and in a query word
    (`MAX_GRAM_WORD_LEN` in the Rust library). A word is each piece that the gram tokenizer gets after the
    text is cut at spaces and marks and escapes are undone, and its characters are counted before the
    filters. The write succeeds and the value is stored whole, but no gram holds a later character, so a
    longer query word finds what its first 256 characters find. A cut word keeps the position and byte
    range of the whole word, and counts as one word. A word that is not valid UTF-8 anywhere still has no
    grams. `analyze` shows the same terms; a synonym group compares whole words.
  - On a gram field a word is the gram it equals; one longer than `max` needs all its grams, and
    one shorter than `min` matches nothing. All the grams are there when those of size `max` are, so
    a longer word looks only for these, and only they count in its score. It looks for every gram
    where a filter breaks that rule: a stem is looked for too, a gram of size `max` is dropped as a
    stopword, lower case writes a letter by its neighbours (`σ`) or as two (`İ`), or accent folding
    can change the number of characters. A regex
    tokenizer runs on the query word alone, so a pattern that needs text around the term does not
    find it.
  - The time a regex tokenizer takes on a text has no limit. All the matches of a text take at worst
    time quadratic in its length, so a bad pattern on a long value can keep a core busy for long.
  - `verbatim` leaves out the stems. A word that the analyzer of one of the fields drops as a
    stopword is left out of the query; a field that keeps stopwords finds them when it is searched
    alone. `@f:{…}` looks for one word as written, `\` keeps a space in a word (`New\ York`).
  - Prefix, suffix, infix and fuzzy terms run over the stored terms. A phrase, `slop` and `in_order`
    are refused on a `keyword` or gram field, also when it is one of several fields. A dropped
    stopword takes no position. If `english_stem` comes before `english_stopwords` its stem is
    kept: that takes a position for `slop` and `in_order`, and none in a phrase or with `verbatim`.
  - A highlight or summary marks in a field only the words that are looked for in that field itself, as its
    analyzer reads them: `running` marks `runs` in an `english` field and not in a `no_stem` one next to it.
    In a `keyword` or custom field these are the words that have the terms of a query word.
  - The summary of a field that holds no word of the query is the head of its value, cut at a word, or the
    first character of a head that is part of one word. A summary of valid UTF-8 is valid UTF-8.
  - In scores a gram counts like a word, and the length of a field is its number of words, not of
    grams.
  - `analyze` returns the terms an analyzer makes of a text, with their positions and byte ranges:
    a built-in one by name, one an index knows by name, or a definition given in the call. An
    unknown name or index is an error, and so is a text over 64 KiB (65,536 bytes).
- **Language of an index:** the option `language` of a definition names the built-in analyzer of every indexed
  `text` field that has no `analyzer`, `no_stem` or `languages`. Without it that is `english`.
  - It is a language with stems, `chinese`, `japanese` or `korean`, in any case of letters. Any other name is
    refused, `standard`, `keyword` and a custom analyzer among them, also in an index without a `text` field.
    A language whose Cargo feature or dictionary is missing is refused as a field with that analyzer is.
  - The field gets the analyzer when the index is created or `alter_index` adds the field, and `index_info`
    shows it. The index keeps its language, also in a snapshot; it cannot be changed.
  - `no_stem` means `standard`, with English stopwords, in every language.
  - A query follows the analyzer of each field, so a search needs no option. A hash field that names the
    language of its record is refused.
  - A pod of an earlier version cannot read an index with another language than `english` and refuses its
    definition as damaged. Use the option only when every pod runs a version that has it.
- **Languages of a field:** a `text` field may declare `languages`, each a code with its analyzer
  (`description` with `en`: `english` and `es`: `standard`). Each is a **version** of the field, a
  `text` field of its own named `description.en` that reads the hash field of that name and has the
  other options of the field, `weight` too. The hash field `description` is stored, not indexed.
  - A code is two or three lower-case letters, then parts of lower-case letters and digits after a
    `-` each, 16 characters at most (`en`, `pt-br`). A field has at most 64 languages. Another form,
    a code given twice, one language too many, an unknown analyzer, and languages together with
    `analyzer` or `no_stem` are errors. So is another field with the name or alias of the field or
    of a version, in `create_index` and in `alter_index`.
  - `alter_index` adds languages to a field that has some, when the field is given again with the new
    ones only. Records that hold such a version are found without being written again. The field must
    be given with all its other options (hash field, alias, `weight` and so on) as they are: one that
    differs is an error that names it, and one that is left out counts as its default. A language the
    field has is an error, and the limit of 64 counts the old and the new ones. A field without languages gets none.
  - The `language` of a `text` picks one version: only that one is searched, and a record without
    the hash field of that version is never found, also when all the words are stopwords and
    something else is asked for too. A version with an empty value is there: such a text of
    stopwords only finds its record, and any other text does not. There is no fallback. Each of the
    `fields` must have the language. With no field named, the fields that have it are searched, and
    at least one must. An error lists the languages there are. Without `language` all the versions
    are searched. In a query string `@description.en:(shoes)` reaches one version, without an escape
    for the dot.
  - The name of the field stands for all its versions in the query string (`@description:…`, any of
    them), in `filters`, `in_fields`, `return_fields` (each version under its own name), `highlight`
    and `summarize`. `ismissing(@description)` finds the records without any version. What needs one
    field (`sort_by`, `return_as`, the steps of an aggregation) refuses the name and asks for a
    version.
  - In a search with a `language` a score counts only the `text` fields the search looks in, and of
    those no version in another language, also when a part of the query string looks there: such a
    part still decides which records are found, and adds nothing to a score. The length of a record,
    the average length, the number of records (those with one of these fields) and the number with a
    word are those over these fields. A field that only a negation looks in does not count. So text
    in another language never changes a score or the order.
  - `@description.en:(shoes)` scores as the text with `language: en`: words looked for in versions of
    one language only, by their full names, choose that language if no text has one. Versions of two
    languages do not, and neither do a negation, a value in braces (`@description.en:{shoes}`) and
    `in_fields`. A search without a language counts all the versions and the other `text` fields.
  - An expression reads a version by its full name (`@description.en`). A `-` before a letter or a
    digit belongs to the language, so a subtraction needs a space before it. A language the field
    does not have is an error that lists the languages there are. An index filter reads the hash
    field of that name, so it takes the name of the hash field and not an alias, and the bare
    `@description` is the hash field `description`. In an aggregation a version is loaded like any
    other field: `apply` and `filter` need a `load` of it, unless the field is `sortable`.
    With an alias, a version loaded by the name of its hash field is read by that name.
  - Each version marks its words like any other field (above): a text with `language: en` marks nothing
    in a version in another language.
  - `index_info` shows each version as a field with its `language`.
  - The search option `language` is not this: it is the language of the stems of the query.
- **Filters and text:** a search may also ask for `filters` and a `text`, with or without a query
  string. All that are given are ANDed; an empty query string is not given. They find, score and
  highlight what the equal query string does (`@brand:{x} @color:{y} @category|description:(abc)`),
  but values and words are data: nothing in them is query syntax or needs an escape.
  - A filter is `Tag` (the field has one of the values) or `Range` (`min` to `max`, written as
    `filter` takes them), and all of them must hold. Spaces around the value of a tag are ignored.
  - Every word of a `text` must be found, each in any of its `fields` (every `text` field if none is
    named). White space separates the words, and each field reads a word as it reads a stored value:
    `red-hat` is two words for `english` and one for `keyword`. The stopword rule above holds. A text
    with no word left adds nothing, and finds nothing if it is all that was given. A text over 4 KiB
    (4,096 bytes) is an error.
  - As in a query string, only the fields that `in_fields` leaves say what a stopword is. When it
    leaves none, a default English stopword is left out and any other word finds nothing.
  - With `analyzer`, that one reads the words for all the fields in place of their own, and it alone
    says what a stopword is as long as `in_fields` leaves a field. The terms it makes are looked for
    as they are, a stem only in the fields that have stems.
  - A text with a `language` differs from the query string in two cases. A text of stopwords only
    still leaves out the records without the version in the language, as told above. And next to a
    query string that looks in another language (`@description.es:playa` with a text with
    `language: en`) the score counts the language of the text only, while the equal query string
    names two languages and counts every field.
  - `should` is a second `TextQuery`: words that only raise the score. Each word finds, scores and highlights
    what the same word with a `~` before it does in a query string, read as a word of a `text` is. It has fields,
    an analyzer and a language of its own, and the limits and errors of a `text`; an error names `should`.
    - It never decides which records are found, so a record without the version in its language is found too.
      Alone it finds every record, also when no word of it is left. A `*` as the query adds nothing next to it.
    - Next to a `text`, or a query string, of stopwords only it finds nothing, as they do without it.
    - If the `text` and the `should` name one language, the score counts that one; if they name two, it counts
      every field. If only one names a language and the other looks in fields outside it, those count too.
      A query string that looks in another language adds nothing then, as next to a `text`.
      That no word of `should` is ignored is a rule of the option `language` only: next to a query string
      that chooses the language by a full field name (`@description.en:(shoes)`), a `should` in all of
      `description` adds nothing for words found only in `description.es`, as in the equal query string.
  - A field the index does not have, a filter on a field of another type, a text in a field that is
    not an indexed `text` field, a `Tag` filter without values and an unknown analyzer are errors
    that name it. `slop` and `in_order` are refused with them as with any query of two terms that is
    not only words; `red-hat` is two terms where one of the fields reads it as two words.
- **Synonym groups:** an index has named groups of words. `set_synonym_group` sets a whole group, in
  place of the words it had, `delete_synonym_group` deletes one, and `synonym_groups` lists them in the
  order of their names. The first two take the name of the index, not an alias; listing takes both. The
  libraries, the server and both clients have them (section 8.2). The groups are part of the index definition: snapshots keep them,
  `alter_index` leaves them and `drop_index` drops them.
  - A group has 1 to 100 words and an index at most 1,000 groups. A word is not empty and has no white
    space. A group over a limit, without words or with such a word is refused and nothing changes, and
    so is deleting a group that is not there.
  - The next search uses the changed groups. Warm analyzer lookups can reuse the analysis of
    unchanged groups. The write log carries the complete definition in the same format as snapshots.
  - A plain word of a query string or a `text` also finds the other members of the groups it meets:
    `car` finds, ranks and marks what `(car|auto)` does, also under `-` and in a field. A word in two
    groups gets both. What is added is not looked up again. Phrases, prefix, suffix, infix and fuzzy
    terms, `@f:{…}`, tag filters and every word of a `verbatim` query are as typed.
  - Each field reads the query word and the members with its analyzer (or the `analyzer` of the `text`).
    A word meets a member if they are the same in any case (lower case as the field's language has it: in `turkish`, `ILIK` is not `ilik`), or have the same term or stem: `cars` meets
    `car` in an `english` field and not in a `standard` one. On a gram field only the same word meets.
  - A member is looked for as typed: `car`, too short for a stem, does not find `cars` unless that is a
    member too. A member that is cut into several words needs all of them, also in a query string, and
    one that a field drops as a stopword is left out. A query word dropped as a stopword adds nothing.
  - A query word is what white space and the operators part, or white space in a `text`. In `chinese`
    and `japanese` text without spaces it is the whole of it, not each word that it is cut into.
  - With `slop` or `in_order`, a query of two words or more in which one has a synonym is refused.
  - A change of the groups is a change of the index definition: it ends page tokens made before it.
- **Options:** `limit` (the first 10 without it, at most 1,000,000), `sort_by` (one field, ties by
  key ascending), `return_fields`, `return_as`, `no_content`, `filters`, `text`, `should`, `filter`
  (numeric), `in_keys`, `in_fields`, `summarize`, `highlight`, `with_scores`, `explain_score`,
  `with_sort_keys`, `params`, `dialect`, `with_page_token`, `after`.
- **Order and exactness:** with a sort the order is the sort's, ties by key in byte order. Without
  one, an index with a `text` field returns the best score first, then by key; any other index
  returns an unspecified order, so a `limit` page of it is not stable, unless a page token is asked
  for or given: then it lists by key in byte order. Results are exact: an expired or deleted record
  never appears, and counts include no stale entry.
- **Size:** the server refuses a search whose reply is above its size limit (section 8.2); read it in pages or
  return fewer fields.
- **Page tokens:** `with_page_token` asks for a token with the page, and `after` returns what follows
  it and the next token. A page that is not full has no token. A full page always has one, so the
  page after a full last page is empty.
  - However deep the page, a shard and a partition supply at most one page of rows, and any pod can
    answer any page: a pod keeps nothing about a token. A record written or deleted between two
    pages does not make an unchanged one repeat or go missing, and `total` still counts every match.
    Pages ordered by score are scored with the word statistics of the first page.
  - The pages are not a frozen view: a record whose own sort value or words change between pages can
    come twice or not at all, and one added before the place of the token is not seen.
  - A token belongs to the index (not to an alias that named it), the query and every option that
    chooses or orders the documents, given again as they were. `limit`, the returned fields, scores,
    sort keys, `summarize`, `highlight` and `timeout_ms` may change. A token of another search, a
    damaged one, one of an unknown version, and one with an offset above 0 are invalid arguments.
    So is a token made before the definition of its index changed (`alter_index`), as that can
    change every score.
  - While the partitions do not hold the same definition, a search with `with_page_token` or `after`
    fails with `UNAVAILABLE`, which the clients retry, or with the invalid argument above if the
    change has already ended its token. Without this a token could skip unchanged records. Other
    searches by index name are answered; those by key prefix are under "Search by key prefix". It lasts for a moment during `alter_index`. If `alter_index` failed on
    some partitions, it lasts until the same call, sent again, has finished the change (§8.2), or the index is
    dropped and created again.
  - It is opaque bytes, not encrypted: it holds the last key and its sort value, or its score and the
    statistics of the words of the query, which are large for a pattern that matches many words.
    A token takes about 24 bytes for each word: over gRPC, a pattern that matches more than about
    170,000 words gives a token too large to send back (a request holds at most 4 MiB), so the next
    page fails with `OUT_OF_RANGE`. Its first page works.
- **Scores:** `BM25STD` is the scorer. The `weight` of a field and the `default_score` of the index
  multiply it. Another scorer name is refused. An index without a `text` field scores every
  document 1. Statistics are those of the whole collection, so a score does not depend on the shard
  or partition count. A word or pattern looked for in several fields counts a word of the document
  once, whichever of the fields hold it. So does a word over a field that stems and one that does
  not: it counts with its stem, as when the field that stems is searched alone. Over a field that
  keeps case and one that folds it, `Fox` is stored as `Fox` in one and `fox` in the other: `Fox`
  and `Fo*` count `fox` if the field that folds holds it, as when that field is searched alone, and
  else `Fox`. Accents go the same way: over a field that folds them and one that keeps them, `café`
  and `caf*` count `cafe` if the field that folds holds it, and else `café`. If the field that keeps case also stems and the other does not, a word counts as in the
  field that stems. Two different patterns joined by OR each count, also for the same word.
  A should part (`~`) adds the score of its words to that of a record that matches the whole part, and
  nothing to any other; each part counts on its own. The order stays that of the score, so a short record
  without the word can stand above a long one with it. With `sort_by` it changes only the scores returned.
- **Search by key prefix:** `search_prefix` (`SearchPrefix` in Go, `key_prefix` in a gRPC request)
  takes a key prefix in place of an index, and Rations picks the index. The result of every search and aggregation names the `index`
  that answered, an alias as the index it stands for. The pick never leaves documents out:
  - Only an index whose one key prefix is the prefix asked for can answer, and only without a `filter`.
    The empty prefix stands for the indexes over all keys.
  - It must have every field that the query, `filters`, `text`, `should`, `filter`, `in_fields` and `sort_by`
    name, indexed and of a type that can answer. A field that no index has, or none can search that
    way, is an error in every dialect, not an empty result.
  - A pattern of a tag that matches the empty value (`w'*'`) needs an index with `index_empty` on the
    field if one of them has it.
  - A name stands for all the hash fields that the possible indexes read by it. So the name of a field
    with languages needs an index with all the languages that any of them has, and
    `@description.en` or a `text` or `should` with a `language` needs only that one. If one index reads the
    languages and another the plain field, or an alias is another hash field in each, no index has all
    and the call fails.
  - A word without a field (`red`) needs an index with all the `text` fields that the possible indexes
    have, unless `in_fields` names the fields. A `text` or `should` with a `language` and no fields needs all their
    versions in that language.
  - `return_fields` does not restrict the pick, as every index keeps the whole hash, except for a name
    that is not that of the hash field (an alias, a field with languages): it needs an index that has
    it, and shows the hash field or languages of the one picked.
  - `highlight` and `summarize` never restrict the pick, whatever they name. A name that the picked
    index does not have is no error: nothing is marked, and a summary of a hash field that is no `text`
    field of that index is its start.
  - Of those left, the highest `priority` answers (a 32-bit whole number in the index definition, 0
    without one; `alter_index` does not change it), then the one with the fewest indexed fields (each
    language is one), then the first by name. An index that refuses the call (a phrase with
    `NoOffsets`) is passed over; if all do, the error is that of the first. Two indexes may still read a
    field in different ways: its type (`tag` against `text` or `numeric`), `case_sensitive`, analyzer,
    separator, weight, or `sortable` and `unf`. So the documents found, their scores, their order and
    the page are those of the one picked, also with `sort_by`: a `tag` sorts as text and a `numeric`
    as a number, and a `sortable` `tag` or `text` without `unf` or `case_sensitive` sorts by its
    lower-cased value.
  - The page after a token comes from the index of the token, also if a better one was created since.
  - The error for a call no index can answer names the fields that no single index has together.
  - Over gRPC a request has exactly one of `index` and `key_prefix`: both or neither, and a call that no
    index can answer, are `INVALID_ARGUMENT`; a prefix that is not the one prefix of any index is
    `NOT_FOUND`.
  - In a cluster the pod that takes the call picks once, by the definitions on the master of the first
    partition, and every partition answers from that index with the same definition. While an index is
    being created or dropped some partitions lack it, and while `alter_index` runs, or after it failed on
    one, some have another definition of it: the pod then picks again without it. Only if no other index
    can answer does the call fail, with `UNAVAILABLE`, which the clients retry, if a definition differs,
    else with `NOT_FOUND`. A page token never moves to another
    index: its call fails as above, or as under "Page tokens" if the change has ended the token.
  - The new pick follows the rules above among the indexes left. So a word without a field, an alias and the
    name of a field with languages stand for the hash fields that those read, which may be fewer: with
    `wide(title, body)` passed over and `narrow(title)` left, `red` is looked for in `title` only. The
    `index` in the result tells which one answered.
  - A call by index name does not compare the definitions, unless it uses page tokens.
- **Suggestions:** `suggest_add`, `suggest_get`, `suggest_delete` and `suggest_len` keep named
  dictionaries of strings with scores, payloads, prefix and fuzzy lookup. A dictionary is not a hash
  key.

## 4. Aggregation

`aggregate` runs a pipeline over the documents an index query selects:

- steps `group_by` (with reducers), `sort_by` (with a maximum), `limit`, `filter`, `apply`, `load`,
  `load_as` and `load_all`, in any order and repeatable;
- options `params`, `dialect`, `verbatim`, `in_fields` (as in a search), `add_scores` and
  `timeout_ms` (`Timeout` in both Go packages). The library time limit from Search also covers
  grouped and document aggregations by index and by key prefix, including cursor opening.
  Expiry returns the same error with no rows and leaves no new cursor. Reads of an opened cursor
  have no query time limit. Over gRPC the same holds (section 8.2, "Time limit of a query").
  `summarize` and `highlight` are search options, and an
  aggregation refuses them with an invalid-argument error that points to `search`;
- reducers `COUNT`, `COUNT_DISTINCT`, `COUNT_DISTINCTISH`, `SUM`, `AVG`, `MIN`, `MAX`, `STDDEV`,
  `QUANTILE`, `TOLIST`, `FIRST_VALUE`, `RANDOM_SAMPLE`;
- an expression language with operators, comparisons, math, string, date and conversion functions;
  an expression (an index filter, an apply expression, an aggregate filter expression) may nest 128
  levels and have 1000 terms; one over a bound is refused with an invalid-argument error that names
  the bound;
- cursors (`aggregate_cursor`, `cursor_read`, `cursor_delete`, `cursor_sweep`): at most 128 open per
  index and pod, each freed when it is not read for its idle time (at most and by default 5
  minutes). The server also limits the memory of the rows that a pod's open cursors still keep
  (`--max-cursor-bytes`; 256 MiB, but at most a quarter of the memory limit; 0: no limit). A new cursor whose
  rows do not fit beside the others is refused with `RESOURCE_EXHAUSTED`, after idle cursors and those of
  dropped indexes are freed; the open ones go on. When the limit is already reached it is refused before any row is
  made. A result that ends with its first batch is not kept. The libraries have no such limit.

**A missing field.** An `apply` or `filter` step that reads a field a document lacks ends the rows at
that document. The call succeeds, also when no row is left, and the answer has a list of `warnings`
next to the rows: at most one text today, `Could not find the value for a parameter name, consider
using exists() if applicable for <field>`. It is empty otherwise, also when an unsorted page is full
before that document; a `limit` of count 0 is no full page. A cursor gives the warning with its last
batch only (id 0), also when that batch is empty; a batch that is exactly full is not the last. The
reader that Go's `OpenCursor` gives has them in `Warnings()` once `Next` returned `io.EOF`. One
case is an error instead, with the same text: a `sort_by` or `group_by` step after the step that met
the document. To keep the later documents, guard the field: `exists(@stock) && @stock > 1`. During a
rolling update a pod of a version without warnings may still refuse an empty last batch.

A grouped result has one row per group; a record missing a group-by field falls into a *missing*
group, so group counts add up to the match count. Sums are exact (the correctly rounded true sum).
Group, count and reducer results merge exactly across shards and partitions: counts and sums add,
min and max combine, an average is total sum over total count. Steps before the first `group_by`
read the documents; they run on the pod that answers, over at most 1,000,000 documents, and fail
clearly beyond that. A cursor lives on the pod that opened it; any pod forwards a read to it. A
cursor is read and deleted only through the index that opened it or an alias of that index; through
another index the call fails with a not-found error that names the cursor's own index, and the
cursor is untouched.

`aggregate_prefix` and `aggregate_prefix_cursor` (`AggregatePrefix` and `AggregatePrefixCursor` in Go)
take a key prefix in place of an index, and the index is picked as for a search (§3). It must also have the fields that the steps up to the first
`group_by` read from the documents. `load` does not restrict the pick, except for a name that is not that of
the hash field. A step that reads a loaded field needs an index that has it if one of them has it as
`numeric`: without that its values would be compared as text. The rule covers only `numeric`: an index
that has the field as `tag` may be picked, and still compares it as text. A batch of a cursor names the `index` that
the next one is read through.

## 5. Hashes, keys and expiry

Hashes: `hash_set`, `hash_set_many`, `hash_get`, `hash_get_many`, `hash_get_all`, `hash_remove`,
`hash_set_if_absent`, `hash_has`, `hash_len`, `hash_field_names`, `hash_field_values`,
`hash_field_len`, `hash_increment`, `hash_increment_float` (64-bit floats), `hash_random_fields`,
`hash_fields_matching` (a glob, the whole matching set, no cursor). Keys: `delete`, `exists`,
`list_keys` (a glob), `expire`, `expire_at`, `ttl`, `persist`. `delete` takes one key in the Rust
library and in the C API. The Rust client also has `delete_many`, and `Delete` in Go takes several
keys. Keys and field names must be valid UTF-8; values may be any bytes.

`list_keys` of the server has no pages: a listing above its size limit fails (section 8.2), and a
narrower pattern reads it in parts.

- A write to an indexed hash updates its indexes before it returns; on failure nothing changed.
- `hash_set_many` writes many hashes in one call, with the result of a `hash_set` for each entry in
  order (the last value of a repeated key wins). An entry that `hash_set` would refuse is left out and
  reported in `rejected`; the others are written. The call is not atomic, and has no size limit.
- **Expiry is exact.** A record past its expiry is missing for every read, count and aggregation
  even before it is removed. Removal runs the normal delete path (so the index stays exact) when a
  write touches the shard and on a timer (`expiry_tick`, default 100 ms). A TTL of 0 expires at
  once; expiry is capped at the end of year 9999. A plain write that sets no TTL clears the old one.

## 6. Engine architecture

- **Shards.** A collection splits into N shards (default 2 × CPU cores) by a hash of the key. A
  shard holds its records and the index over exactly those records, so a write updates both under
  one lock and releases unused values at once: no garbage collector, no stale entries, no background
  cleanup.
- **Inside a shard.** Keys map to compact `u32` record ids (reused after delete). Each indexed field
  has a dictionary of distinct values, each with a compressed (roaring) bitmap of the ids of its
  records. The number of records with a value is the size of that set; no count is stored.
  Every distinct value is stored once per shard and shared by reference; numbers are stored as
  8 bytes. Field names are stored once per database. Expiry times are a list by record id, which a
  shard that never had an expiry does not have, beside a queue of them ordered by time. The lists of records
  and of distinct values grow by a quarter when they are full.
  A field matched by words also keeps, for each distinct value, its length in words and the words and
  stems that do not occur in it just once, with how often they do. Scores are made from these, without
  the field's weight, which comes with the query; no search reads the text of such a field to score a
  match. Counts and weighted lengths stop at the largest 32-bit number.
  Snapshots and the log do not hold them: they are counted again when records are loaded.
- **Write path.** Under the shard's write lock: compare old and new values, remove the record id from
  the bitmap of each removed value (deleting the entry with its last record), add it to each new value's
  bitmap, update the expiry queue. Cleanup never scans the index.
- **Read path.** A query runs on all shards in parallel under read locks and merges. Filters are
  bitmap operations (smallest first for AND); group counts intersect bitmaps and visit no record;
  sort walks the sort field's dictionary and stops at `offset + limit`.
- **Range buckets.** A numeric dictionary that reaches 4,096 distinct values also keeps bitmaps of
  slices of the number line (three levels, 16× apart), so a wide range merges a few big bitmaps.
  They are updated on every write, built in small bounded steps by the writes that follow, and give
  the same answer at every moment.
- **Concurrency.** Writes to different shards never wait for each other. A single-record write is
  atomic: no reader sees a record without its index entries. A query sees each shard at one
  consistent moment but not all shards at the same moment. A write that waits for a shard is not
  starved by reads that arrive later; while a snapshot reads a shard, reads join it so searches do
  not stall.
- **Leaving records.** In the Rust library a collection can have a rule on the key
  (`Collection::set_leaving`) that marks records as leaving, those stored and those written later. Reads,
  counts, aggregations, lists, expiry times and the statistics behind scores answer as if they had never
  been there, except through a handle from `with_leaving`. Each shard keeps the marks as a bitmap of record
  ids. Writes work on marked records as on others, and snapshots keep them; the rule is not saved or
  replicated. `remove_leaving(budget)` deletes them a few at a time as ordinary, logged deletes, and
  `clear_leaving` forgets the rule. `Database::set_leaving` sets one rule on the collection name and the
  key for every collection, also those created or loaded later.
- **Unused memory.** Deleted and expired records leave empty places in a shard's tables, which later records
  take. `Database::free_unused_memory` gives the memory back: it copies the shard with the most unused room
  into tables that fit, and says whether there was one. Room is worth it from **a fifth** of a shard's tables
  (and 4 KiB) on; no setting changes that. Room that a table made when it grew and nothing has used yet does
  not count. `Database::has_unused_memory` says whether a shard has that much.
  Reads go on during the copy, answers and their order stay the same, and a snapshot goes first. Writes wait
  for one step of the copy at a time: 2 ms at first, and longer, up to 1 s, while they change records faster
  than they are copied, so that the copy ends under load too. If steps of 1 s do not suffice, the call gives
  the copy up, its memory is free again, and no shard is copied for the next minute. The shard is there twice
  until the copy is done. The libraries never do it by themselves; the server does (section 8.1).
- **Listing keys in pages.** `Collection::scan_keys` lists a shard's keys page by page. Each page says
  where the next one starts, with an opaque position, and following them gives each key that existed
  throughout exactly once. If the shard's memory was freed since a position was returned, the listing
  refuses it (`Error::OutdatedPosition`): the caller drops what it has of that shard and begins the
  shard again. The start is never refused, and positions in shards that were not copied stay good. So
  no key is missed without notice; a shard that is copied between any two pages is never listed to
  its end. `Collection::matching_keys` lists a shard's keys in one call and begins again by itself.
  Page tokens of a search hold a key, not an id, and stay right.
- **Bulk loading.** `insert_batch` spreads records over shards in parallel, taking each shard's
  lock once per chunk; into an empty collection it builds bitmaps directly. It reports loaded and
  rejected records.
- **Memory of a collection.** `Collection::memory_estimate`, and `index_info` with it, tells about how many
  bytes a collection takes, in two numbers. **Data** is the keys, the records, the values (each stored
  once) with the order that finds them, and the expiry times. **Index** is what only searches use: record
  sets, the records that have a field, words with how often they occur, tags, lower-cased values and range
  buckets. Nothing is
  counted on writes: each shard is read-locked once for a short time. Lists and tables count by their
  capacity, ordered maps by their length, and values, keys and record sets by an even sample of at most
  1,024 entries of each dictionary, scaled up. From 100,000 records on the sum is usually within 15% of
  the real memory; with few records it can be far off. One or two entries of a sample that are far larger
  than the rest are not scaled up: each counts once, so a rare huge value never counts for many. Three or
  more of about the same size are scaled up like the rest. So if only one or two entries in a thousand are
  very large, the estimate can be too low by the memory of those that the sample does not meet; if a few
  more are, it can be off by a quarter or more either way. The write log, field names and open cursors are
  left out. Records that are due or leaving count until they are deleted, and the room they leave until it is
  freed ("Unused memory" above); a copy that is being made does not count.

## 7. Persistence

Snapshots are for recovery, not durability. The database writes a snapshot of every collection on an
interval (default 5 minutes), on demand, and on clean shutdown, one shard at a time under that
shard's read lock (so writes to one shard pause briefly and reads never do). Files are written to a
temporary name and renamed, have a format version and a checksum per shard, and keep expiry as
absolute times (records already expired at load are dropped; a snapshot written before a replica has caught up keeps
their keys, so that with `keep_due` off a change to one of them leaves no part of it after another restart either).
`Database::open` loads the newest valid snapshot; writes after it are lost on a crash. It checks a whole file
before it loads anything of it, so nothing of a damaged file ever shows. Then it reads and indexes the shards side
by side on all CPUs, and returns only when everything is loaded: no read is answered from a part of the data.
It may be called from any thread, also from all threads of the global pool of `rayon` at once. The
records that are read but not yet indexed take about 32 MiB at most in all, whatever the number of CPUs; a record
larger than that is held by one thread at a time, beside it. So a start needs little memory beside the loaded data.
A snapshot of the interval that fails is reported
(`Config::snapshot_failed`; the server prints it to stderr) and the next tick tries again; a failed final
snapshot is silent. `Database::last_snapshot` tells when the newest snapshot was written (after `open`, the
modification time of the file that was loaded) and the error of the newest try, whoever made it; the next good one
clears the error. A snapshot also carries the log position (LSN)
and a history tag the server uses (§8.3).

## 8. Server and cluster

### 8.1 Guarantees: a cache, not a database

Always: a single-record write is atomic on every pod; per key, every pod applies writes in the
master's order; no pod has stale index entries; a batch is atomic per record, not as a whole.
Best effort (depends on `acks`): that an acknowledged write survives a failover or a full loss.
After a failure the client reloads what it needs from its own source of truth. Each partition has a
**generation** number that rises whenever it may have lost writes (every failover and restore);
`ClusterStatus` lists it with the reason, so a client or operator can tell.

A partition that is **nearly full** refuses calls that add data, an overwrite included, with
`RESOURCE_EXHAUSTED`, and changes nothing: its master does so while its memory in use is above
`--memory-guard-percent` of its memory limit, and takes data again by itself 5 points below that. Only
a call that writes many records can be done in part: what was written before the refusal stays. The
write log counts on neither side: not as memory in use, and its buffer is taken off the limit. Freed memory that the threads
of the master keep for their next allocations does count, because the process has it (`memory_cached_bytes`). So a
full log refuses nothing, and deleting records always makes room. An index or a collection is then
created on no partition; creating a collection that exists with the same schema still succeeds. Reads,
deletes, expiry changes, aliases and drops always work, and a replica always applies its master's log.
A refused `Data` write with `NONE` acks is dropped and the caller is not told; the hash and suggestion
calls, which name no acks, always return the error. `ClusterStatus` says which partitions refuse
(`writes_refused`), and above how much data each one does (`memory_guard_bytes`). Without a known
memory limit, or with a log buffer as large as the limit, there is no guard.

On Unix the server's jemalloc thread caches accept allocations of up to 4 KiB each, at most 16 of each
size, by default. On Linux, `memoryCachedBytes` stayed below **2 MiB** in all 30 status samples, taken at
least 100 ms apart during continuous writes to one server with a 256 MiB memory limit and the default
48 MiB guard threshold. The server had four Tokio workers and eight shards. Its 128 concurrent writers
each sent batches overwriting the same 256 records, with four indexed fields. It was measured on an Intel
Core i5-14400F, on all cores and pinned to as few as one. Other workloads and thread counts can retain
more.

A master **warns before its partition is full**: its data is above `--memory-warn-percent` (70) percent of what the guard
allows. It looks once a second. The warning begins when 10 looks in a row were above that level, or at once when the
guard refuses new data, and ends 5 points below the level, but not while the guard refuses. Its begin and end, and those
of the refusals, are one line each in the log, and it is a metric (section 8.2). While memory is being freed the line
says to wait for that; if the partition is still nearly full afterwards, one line says to raise `partitions` or the
memory limit, or to delete data. A new master begins anew. There is no warning on a replica, while the master restores,
at 0 percent, or without a guard.

Every pod **frees unused memory** by itself, so deletes and expiries lower its memory in use without a restart. It
looks once a second, and copies one shard at a time (section 6, "Unused memory") as long as one has a fifth of its
room unused; there is no setting for it. Reads go on, and writes wait for short steps of it, longer ones under a
heavy load of writes. A pod waits with it while it loads or restores data, sends a full sync, writes a snapshot, or
still deletes the records of slots it handed over. Nothing of it is in the log: masters and replicas do it each for
themselves, and a pod that dies meanwhile loses nothing.

### 8.2 Shape and API

```
        apps (Rust or Go client, gRPC)
                  │  headless Service lists ready pods; any pod answers
   ┌── partition 0 ───────────────┐   ┌── partition 1 ──┐  …  P partitions
   │ master ──log──► replica …    │   │ master, replicas │
   └──────────────────────────────┘   └──────────────────┘
```

- `P` partitions (at most 5040). A key belongs to slot `crc32(key) mod 5040`, and a table inside the
  server says which partition holds each slot: at first slot `s` is in partition `s mod P`. When `P`
  divides 5040 (1 to 10, 12, 14, 15, 16, …) that is partition `crc32(key) mod P`, as in versions
  without slots. For any other `P` keys are elsewhere than in those versions, so data
  of such a version is refused. Until slots move for the first time, a pod checks every key it loads or
  replicates, and refuses data with a key of another partition, with the reason; after that a partition
  may have records left of slots it gave away, which it hides and deletes. A partition without a
  slot may hold any key if its data is marked as a copy; other data is refused there. Partitions can be
  added while the cluster serves (below), and are never removed.
- **One slot table per cluster.** In Kubernetes it is a ConfigMap (`<release>-slots`) that the pods
  write; every change names the version it replaces, so of two writers one wins. It holds the slots,
  the addresses of each partition's pods, whether slots have ever moved, and the split under way. A pod
  serves only after it has read a table, uses a new one within 2 s while its connection to the
  Kubernetes API works (about 36 s after one that broke silently), and keeps the last one while the API
  is away. The first pod that finds none makes it from what the chart says (`<release>-layout`), which
  the pod template only refers to, so changing `partitions` or `replicas` restarts no running pod.
  - A starting pod whose list of addresses differs from the table writes the new ones; the slots stay.
    After scaling down, removed pods stay listed, and are tried and skipped, until some pod restarts.
  - The first pod of a new partition adds it with no slots. Its pods are ready and answer any request,
    but the partition gets no keys and no queries until a split gives it slots.
  - **A split fills a new partition** once all its pods are ready. The master of the partition with the
    most data in memory (without the write log) picks half of its slots, so that both halves take about
    the same memory, and writes the split into the table; the pods of both partitions then copy the
    slots and change their owner. Partitions whose data differ from the most by at most a tenth of the
    guard's threshold (section 8.1; 16 MiB without a guard or a known limit) count as equally full: of
    these the one with the most slots is split, then the first.
  - The split stays in the table until the slots have moved, also when a pod starts or another master takes
    over; the pods then go on with the same slots. If the new partition is gone, the old one keeps the
    slots and serves them, and no other split begins until the new one is back. A split cannot be cancelled.
  - There is one split at a time in a cluster. The next one begins when the records that moved are
    deleted at their old owner and it has freed their memory (section 8.1), so that the fullest partition is picked
    by what it really holds. New partitions are filled in the order of their numbers.
  - No split begins unless every pod that the table lists answers that its version knows splits, so one
    `helm upgrade` may change the version and `partitions` together. A pod that is down holds it up.
  - The memory guard (section 8.1) stays on during a split and does not hold it up; the partition takes
    new data again when its memory in use has fallen enough. Its pods free the memory of the records that
    moved by themselves (section 8.1), without a restart.
  - **Calls between pods with different tables are never answered wrongly.** Such a call carries the
    version of the sender's table. A pod with an older one reads the table before it answers. A pod
    refuses a key that its partition does not hold, and its part of a call over all keys (a search, a
    count, an aggregation, a key listing, an index change) unless its table has the same version; the
    sender then reads the table and tries again, once. If the newer table cannot be read, such a call over
    all keys fails with `UNAVAILABLE`, also when that table changes only the addresses of pods. A pod of
    a version that sends no table version is answered, except for keys the partition does not hold.
  - **Slots change owner** (`hand_over`, run by the pods of the partition that has them) once the new
    partition has copied them (section 8.3). The master that has them holds the writes to these slots,
    and changes of collections and indexes, until the new partition's master and as many of its in-sync
    replicas as `min_insync_replicas` asks for (at most those it has) have every write before. Then it
    replaces the table, which is the only record of who holds a slot, and the writes it held go to the
    new owner. With the S3 sink the new partition's store must have every write before too (section 8.3).
    Reads go on, and answers over all keys count every record once, before, during and after.
  - Writes wait for at most `--handover-pause-max-ms` (2 s). If the copy is not complete by then, they
    go on at the old owner, which tries again later (after 200 ms, then up to 30 s). If the store of the
    table has not answered by then, nobody knows who holds the slots: writes to them, and changes of
    collections and indexes, fail with `UNAVAILABLE` until the table can be read again. So do reads of
    the moving keys and reads over all keys that need this partition. Reads and writes of its other keys
    go on.
  - While it does not know whether the table was replaced, a master reads the table before it lets such a
    write or read answer. After a promotion it does so before any write and any read. While a
    partition waits for slots it also raises the table's version, so that a change sent by a master that
    died can no longer take effect.
  - The old owner then deletes the records in small steps, as logged deletes. They are invisible from
    the moment the table changes. A new master goes on with it. `ClusterStatus` shows on the partition
    that gives slots away which one gets them, the step (copying, switching, cleaning) and how far the
    copy is.
- **The cluster can add partitions by itself** (`autoGrow` in the Helm chart, off by default). A controller pod reads
  `ClusterStatus`, and when the data of a partition stays above 70% of the guard's threshold (section 8.1) for 60 s it
  creates the StatefulSet and the Service of one more, up to a maximum that the user must name. If it could not read that
  for more than half of the 60 s, they start again. The split above fills
  it. The next one is added only when that split is over and the memory of what moved is free. If the partition that was
  split is then below 70% without the freed memory that its threads keep, its 60 s start again; if not, they go on. While the pods of a new
  partition do not run, no other one is added.
  - When a split did not help, because one key or suggestion dictionary holds most of the data, that partition is no reason
    for another one until it was below the threshold once or holds clearly more (`OPERATIONS.md`, "Known limits"). What a
    pod needs without any records does not count there: the controller looks four times a second, not every 5 s, while a
    new partition waits for its slots, to see that before the split begins. If it misses it all the same, nothing is taken off.
  - Partitions below `partitions` of the Helm values are Helm's: the controller never creates or changes them. While
    the ConfigMap `<release>-layout` is missing it makes nothing.
  - How many there are to be is the largest of `partitions`, the partitions in the slot table and the count in the
    controller's ConfigMap `<release>-layout-added`. What is missing of its own it makes again. Of two controllers one
    adds a partition.
  - **Upgrades reach the added partitions.** The chart gives the controller a template of one partition. At its start
    and at every look it compares the hash of the template that each added Service and StatefulSet was made from with
    that of now, and applies what differs, so a change also arrives if it was made while no controller ran. It writes
    `<release>-layout-added` first, because new pods put the addresses in it into the slot table. When the
    template changes, it wins over what was changed by hand. A change that Kubernetes refuses is logged once and tried
    again at every look; it stops neither the other partitions nor growth. The success of `helm upgrade` does not cover added partitions.
  - **A change waits while it could stop the only pod that has the keys.** With two or more replicas the controller changes a
    StatefulSet only if another pod than the first one that Kubernetes stops is the master or a replica in sync, and
    is not about to be stopped for the change before. Without an answer of the cluster the change waits, and also while no
    pod is ready, for at most 60 s: a pod that has the keys may just not be ready, such as a master that could not renew
    its lease for a moment. So a template whose pods do not start can be corrected. With one replica nothing waits. Helm's own partitions have no such guard.
  - The addresses of the pods of Helm's partitions always come from `<release>-layout`, also for the pods of an added
    partition, because nobody keeps `<release>-layout-added` up to date while `autoGrow` is off.
  - The controller deletes nothing. `helm uninstall` deletes the added partitions by a Job, but not their volumes, and that
    Job deletes nothing while `<release>-layout` or the StatefulSet of partition 0 exists. No added object has an owner
    reference, so none is deleted with another object.
  - Raising `partitions` to a number that the controller has reached hands these partitions to Helm and restarts their
    pods once, one at a time. A rollback to before that removes them with their keys, as lowering `partitions` does.
    A setting that the same upgrade removes from the values stays in these partitions. If they are given back, because
    the upgrade failed, the controller brings them up to the template again.
  - With `autoGrow` turned off the added partitions run on, but no upgrade reaches them until `partitions` is raised to
    the live number.
  - Data pods have no right to create workloads; the controller has an account of its own.
- Each partition is a StatefulSet of `R` pods (default 3): one master, `R − 1` replicas, each holding the
  partition's full data. Any pod accepts any request: writes go to the owning master, queries fan
  out to every partition and merge with the shard rules.
- **API** (`crates/rations-proto/proto/rations/v1/rations.proto`, standard gRPC health): the typed
  `Rations` service has one call per index, alias, hash, key, search, aggregate, cursor and suggestion
  operation. The `Data` and `Admin` services expose collections and `ClusterStatus`.
- **Calls at once.** A pod runs at most `--max-calls` calls of clients at once (2,048; 0: no limit) and refuses more
  with `RESOURCE_EXHAUSTED` before it reads them, so a refused call has done nothing. The calls of `Data` and `Rations`
  count, on the pod that the client asked, from their headers until the reply was handed over to the
  connection but for its last pieces, or the client gave up. A client that stops reading a large reply keeps its place.
  Work that a call has begun on that pod off the threads that serve calls (a search of a text, an aggregation, a key
  listing, a read, a write) runs to its end when the client gives up or its deadline passes, except that a query ends at its
  time limit (next point). The call counts until
  then, so a client that gives up slow calls may be refused until they end. A write of several steps (rounds or
  partitions of `HashSetMany`, a delete of many keys, an index or collection change on every partition) runs to its
  last step too, unless a step fails or the pod stops; of a `WriteBatch` stream the messages that the pod has begun do, and no further one is read. A
  write with `NONE` acks counts only until it is queued; that queue has its own bound, and a full one holds the caller.
  What a pod does for a call that another one passes on is not counted there, and runs to its end, or for a query to its
  time limit, also after the asked pod gave the call up and freed its place: the limit does not bound that work. What
  another pod passes on, replication, health and `Admin` are neither counted nor refused, so a call that was let in does
  not fail half way and an operator can look at a busy pod. The clients do not try a refused call again.
- **Time limit of a query.** `Search`, `Aggregate` and the opening of a cursor, by index and by key prefix, stop on every
  partition once `timeout_ms` or the deadline of the client's call has passed, whichever is first. The call fails with
  `DEADLINE_EXCEEDED`, without a row and without an open cursor.
  - The time counts from when the pod got the call, with the wait for a thread, for an index change and for other
    partitions, and with merging. Every step of the call has this one limit. Work that still waits when it passes never begins.
  - `timeout_ms` of 0, or none, leaves only the client's deadline. A value above 9223372036854775807 is
    `INVALID_ARGUMENT`. A limit longer than one year counts as one year.
  - The server ends its work a tenth of the time before the client's deadline, at most 20 ms, so that its error still
    arrives. `timeout_ms` is not shortened. When both pass at the same moment, the error names `timeout_ms`.
  - The text says which limit passed, and so does the metadata key `rations-time-limit`: `timeout_ms` or `client_deadline`.
    Other `DEADLINE_EXCEEDED` errors, such as that of a silent pod, do not have the key.
  - The pod that was asked sends the others the time that is left, worked out just before each send, as the metadata
    `x-rations-time-left` in microseconds. They take a limit from nothing else. The asked pod also stops waiting by itself.
  - A partition that ends at the limit is not unreachable: the call is not `UNAVAILABLE`, no other pod is asked, and the
    pod is not passed over for the next query.
  - Work stops at the checks of section 3, so it can go on for a moment after the error.
  - A pod of an earlier version ignores the time left and runs its part to the end, while the asked pod answers at the
    limit. A query that an earlier pod passes on has no limit on its partitions.
  - Writes, hash calls, `ListKeys`, suggestions, index changes, `Data.Query` and `Data.Count`, and reads of an open cursor have no such limit.
- **Size of a reply.** A search (`Search`, `Data.Query`) or a key listing (`ListKeys`) whose reply is larger than
  `--max-reply-bytes` (64 MiB; 0: no limit) fails with `RESOURCE_EXHAUSTED`; it is never cut short. A row counts by
  the bytes it takes between pods (key, field names and values, sort values, explanation), a listed key by its bytes.
  The limit holds for the part of each partition, which stops while its rows are copied, and for the merged reply.
  A partition sizes a page of more than 1,024 rows before it copies any, so that a refused one takes little memory:
  exactly for unsorted rows, and for a page of all matches but for explanations. A sorted or scored page that holds
  only some of the matches is held to what as many of the smallest rows take, so with rows of very different sizes,
  or long explanations, it is refused only after it was picked. A page within the limit takes several times its
  reply's bytes while it is built, the more the smaller its rows are. A key listing of very short keys may take more
  than twice the limit while it is refused (an estimate, not measured).
  A partition makes its first `offset + limit` rows, so a small page at a deep offset can fail; a page token reads
  it cheaply. The message of a search says to read it in pages or return fewer fields, that of a key listing to use a
  narrower pattern. Aggregations, a hash read whole, `HashGetMany` and counts have no such limit. In a rolling upgrade
  a pod of an earlier version sends its whole part, and only the merged reply is checked; a `Search` that such a pod
  answers is not checked at all. The libraries have no limit;
  `query_parts_within` and `matching_keys_within` take one.
- **Dead connections.** A pod pings every connection after 30 s and closes it when no answer comes within 20 s, which
  ends its calls. There is no setting for it.
- **Last snapshot.** For the master and every replica `ClusterStatus` tells when the last local snapshot was written
  (`last_snapshot_unix_ms`; 0: none) and why the newest try failed (`last_snapshot_error`, at most 256 bytes; empty if it
  did not). A replica tells its master with its reports. Snapshots in S3 are not meant.
- **The error text of a failed call** is at most 4,096 bytes as sent, in the percent-encoding of gRPC, where a byte that is not
  plain ASCII takes three. A longer one, such as one that repeats a very long name, loses its middle:
  ` [... cut ...] ` stands there, and the start and the end stay. Its code is that of the whole text.
- **Metrics.** With `--metrics-otlp-endpoint` every pod sends OpenTelemetry metrics by OTLP over HTTP, and with
  `--metrics-listen` it answers `GET /metrics` on a port of its own, for a Prometheus that scrapes it. Both give the same
  numbers under the same names, alone or together: its memory,
  the refusals of the memory guard, whether it leads, with a snapshot directory the time of its last snapshot and how
  many failed, and how long the calls of clients take. What only a master
  knows (generation, lag, slots, split, uploads, whether the partition is nearly full or frees memory) comes only from
  the pod that leads. `deploy/alerts/rations.yaml` has alert rules for Prometheus. Without the flags nothing is
  sent and no port is opened. A receiver that is away holds up neither the start nor a call, and a stop for at most 2 s.
  The names are in `OPERATIONS.md`, "Metrics".
  - The port speaks plain HTTP without a login, in the text format 0.0.4. It is open before the snapshot is loaded and
    answers 503 until the pod is about to serve. Another path gets 404, another method 405.
  - An address that is not valid, is in use or has the port of `--listen` stops the start.
  - Each connection has one request and ends after at most 10 s. A pod holds at most 32 connections to the port at once,
    a fixed number, and closes each further one at once without an answer. As soon as one ends its place is free again.
  - A client that sends or reads nothing holds up neither a call nor the stop, and no other scrape while fewer than 32
    connections are open. While others hold all 32, scrapes fail too, but calls over gRPC go on.
  - In the chart `metrics.scrapePort` sets the port (0, the default: none). The container port is called `metrics`, and
    no Service names it. `job` and `instance` come from the scrape config, which `OPERATIONS.md` has.
- **Size of an index.** `GetIndex` sums the two numbers of section 6 over the partitions. The master of
  each answers, so one copy counts and replicas do not. Both are 0, which means unknown when the index
  holds records, if a partition does not tell: its pod runs a version without them or cannot be asked.
- **Analyzers over gRPC:** `CreateIndex`, `AlterIndex`, `GetIndex` and `Search` carry the analyzers,
  languages, filters and text of section 3, with the same rules and errors, and `Analyze` returns the
  terms of a text. Any pod answers them.
  - The `filters` of the library are `field_filters` in a `SearchRequest`, where `filters` are the
    numeric ones. A range has the typed bounds of a `NumericFilter`.
  - A text that names an analyzer of an index takes its definition when the search starts, and every
    partition reads the words with that one.
  - An analyzer in a request has at most 16 filters and an index at most 64 custom analyzers: a small
    message could otherwise keep a pod busy for minutes. `Analyze` refuses a text whose terms need
    more than 4 MiB, the largest message that a client takes by default. All three are
    `INVALID_ARGUMENT`.
- **Synonym groups over gRPC:** `SetSynonymGroup`, `DeleteSynonymGroup` and `SynonymGroups` have the
  rules of section 3, and any pod answers them. A change is checked on every partition and then
  applied on each master, so a refused one changes nothing; one that failed half way is completed by
  sending it again. A delete is refused as unknown only if no partition has the group. While a change is under way a
  search may find by the old groups on one partition and by the new ones on another, also by key
  prefix, which picks the same index as if they agreed, except that a first page with a token may be
  answered by the next index that can. It does not fail for that, except with page tokens, and with `slop` or `in_order` where a partition's groups give the query a synonym that
  section 3 refuses them with. Make one such change at a time.
  - The release performance check requires one successful `SetSynonymGroup` call to complete in
    under 40 ms on three local partitions after setting 999 groups of 100 distinct words each.
    The added group also contains 100 distinct words, with no words shared across the groups.
    The check times the whole call and excludes setup and verification.
- **`HashSetMany`** takes hashes of any partitions in one request of at most 4 MiB (a larger one fails
  with `OUT_OF_RANGE` and stores nothing). Each partition's entries are written on its master in their
  order, in rounds of at most 1,024, so other calls get their turn. If a partition cannot be reached the
  call fails with `UNAVAILABLE` and what was written stays; the same call may be sent again.
- **Reads** go to the master by default, or to any in-sync replica when the caller allows it, so
  more replicas spread search load only for callers that allow it. While no master leads, a replica
  that had caught up answers every read: searches, aggregations and reads of single records. No
  setting or change in the app is needed. **Such an answer may miss the last writes**, also those of the
  caller, and nothing in it says so. As soon as a new master leads, reads go to it. Writes, index
  changes and everything that reads for a change still need the master. The rules are in 8.3, "A replica
  that lost its master".
- **Write acks:** `NONE` (returns when the master has the request), `LEADER` (default; the master
  applied it), `ALL` (the master and every in-sync replica applied it; fails with
  `NOT_ENOUGH_REPLICAS` below `min_insync_replicas`). A replica is in sync while within
  `replica_lag_max` (10 s) of the master and in possession of every entry acknowledged with `ALL`; with a
  lease, a lag limit below the lease duration counts as the lease duration. A write that times out may
  still have been applied.
- Index changes go to every partition. Creating or altering an index checks every partition first, and
  `drop_index` first asks every partition for the index: with one that cannot be reached the call is
  `UNAVAILABLE` and changes nothing. A partition can still fail later, and then some have the change:
  - `drop_index`, sent again, drops the index where it is left, also if partition 0 does not have it. It is
    `NOT_FOUND` only if no partition has an index of that name, and an alias is refused only then.
  - `alter_index`, sent again, adds the fields to the partitions that lack them and leaves those that have
    exactly these fields: every field with the same options. When languages are added to a field, the languages
    it already had must be the same as on the partitions that lack the new ones. It is
    refused with the invalid argument of a duplicate field if every partition has them, or if one has a field
    of the same name with other options, and then changes no partition. A partition without the index makes
    it `NOT_FOUND`: drop the index and create it again. A different `alter_index` sent in between is not
    refused for the change that is half done, so finish that one first.
- No TLS or authentication: use network policies.

### 8.3 Log, replication, election, recovery

- Every change is a log entry with a per-partition LSN. Replaying entries in LSN order on an empty
  database gives the same records and expiries; expiry travels as absolute times. This holds for entries
  that are applied before the expiry of the record they change, or while the database keeps the records
  that are due (`Database::keep_due`, or `keep_due_after` with a time of the source's clock). `apply` does
  not keep them by itself, `restore` does until it has applied the entries it was given. A merge of
  fields that finds no record is logged as a new record.
- **A replica that is behind applies the changes of different shards at the same time**, up to 4,096 entries
  at once. Its log gets them with the master's numbers and order, a snapshot reads none of their shards before
  the log has them, and `applied_lsn` rises only once everything up to it is applied. The entries of one key
  keep their order. A collection created or dropped and a change of an index definition wait for all before
  them, and all after them wait for them. Searches of the shards that such a run touches wait for it. An
  entry that fails stops the replica with `applied_lsn` before it; other shards may hold later changes, so it
  asks for a full sync and may not lead until that has replaced its data. It also forgets the history it
  followed: if it takes over anyway, by a local recovery, its replicas do a full sync. With one CPU, while an index
  is altered, and for fewer than 64 entries at a time, they are applied one by one.
- **A replica removes due records by its master's clock.** The master sends its clock along with the
  stream, about every 100 ms, also while there is nothing to write. A replica removes a due record only
  once that clock says that it is due and it has applied every entry logged before the clock was read, so
  a change of the expiry never comes too late, however far the replica is behind or its clock ahead. Until
  then the record takes memory; reads judge by the pod's own clock and never show it. While a full sync, a
  local snapshot or a restore is loaded, and until a master tells its clock, nothing due is removed. A pod
  that is promoted goes by its own clock from then on, up to the end of its lease: what is due later the
  next master may extend. Under a master of an older version, which sends no clock, a replica goes by its own.
- **A replica never keeps a part of a record.** A master removes what is due at a time before it tells that
  time, so it extends none of it later, also if its clock steps back. If the clock of a new master is
  behind that of the one before, it may still have a record that a replica has removed, and change it. A
  master logs a change of fields or expiry only for a record that it has, so a replica that lacks the
  record does not apply the change but asks for a full sync. If the master never changes the record, it
  expires there too and nothing has to be repaired.
- A replica streams from its last LSN against the same master history; otherwise the master sends a
  full sync (snapshot, then later entries), one shard at a time. **Entries logged meanwhile go between the
  shards:** before a shard the replica gets those it lacks up to the LSN at which that shard was read. It applies one to a
  shard it has loaded, and skips one for a shard or collection that is still to come, which holds the change. A
  collection that is dropped meanwhile is loaded no further, and one created under its name after that is new. So the
  log has to hold only what is written while one shard is sent; if it rolls over within that time, the full sync starts
  again. To a replica of an older version every entry goes after the snapshot, and the log must
  hold them all. The replica drops its data when the
  full sync begins; until it has completed the replica serves nothing, belongs to no history and may not
  lead, and one that is cut off or damaged leaves it empty and starts again, after a wait that
  grows with each full sync that fails (at most 5 s). The master keeps the
  newest entries that fit in `log_buffer_bytes` of memory (256 MiB, but at most a quarter of the memory
  limit unless set). What counts is the memory they take, with what the allocator and the list of
  entries add, not only their encoded bytes.
- **Copy of slots.** The master of a partition that holds no slot can copy given slots from another
  partition's master (`copy_slots`): a full sync, then the log, both with only the records of those
  slots, and with every collection, index definition and alias. A suggestion dictionary belongs to the
  slot of its name. The entries logged meanwhile go between the shards, as in a full sync, so the source's log has to
  hold only what is written while one shard is sent; if either master is of an older version they go after the snapshot,
  and the log must hold them all. The copy counts as loaded, and can be handed over, only once it has the
  entries that finish the snapshot. The copy is written through the new partition's own log, so it has its own history
  and LSNs and its replicas follow it as usual. It is no replica of the source: no write waits for it
  and `ClusterStatus` does not list it. When either master dies or the connection breaks, it starts
  again from an empty database. It never writes to a partition that holds a slot by the table of the pod
  that copies, and reads the source's table, if that is newer, before it applies what the source sent.
  It ends before the slots are handed over, and the mark that the data is a copy goes once the partition
  holds slots. If the slots did not move after all, it goes on as soon as the source knows that.
  A source that never had a write is copied and handed over like any other.
  - **A copy keeps the records that are due**, on every pod of the new partition, until that mark goes: it
    may lag, and a change that extends or takes away their expiry may still be on its way. Reads never show
    them. They take memory until then.
- **Replicas follow the table of their master.** The log stream carries the version of the master's slot
  table. A replica with an older one reads the table before it applies what follows, so it never shows
  records twice or not at all because its master has begun to delete what it handed over.
- **A lost master is found without comparing clocks of nodes.** Each pod measures by its own monotonic
  clock how long it has seen the same renewal (holder, process, term and `renewTime`) in the partition's lease. The lease has
  run out for it after a whole lease duration, which is never before the master, by its own clock, stopped writing. No
  other edit of the `Lease` counts as a renewal. The first look at a lease with a holder counts as one, so a pod
  that starts waits a whole lease duration. A lease that was released, or never held, is free at once. A master
  that dies is replaced at the latest one lease duration and one renew interval after its last renewal, plus the time
  of the takeover itself. For that, a replica looks at the lease when it runs out by its own clock, if that is before
  its next regular look, or at once if that moment passed while it dealt with its last look. It never takes it before.
  - **A lease lasts as long as its holder wrote** into it, whatever the pod that looks is set to. So pods with different
    times can run side by side.
- **Writes are back in under 3 s** after a master crashes, freezes or loses its node, with the default times and for
  calls that reach a living pod, if a replica has the master's answer for its last renewal (see "The gap" below).
- **One call to the Kubernetes API that hangs does not cost a master its lease**, if the renew interval is at most half of
  the lease. An attempt to renew is given up after half of what the lease has left after a renew interval, 0.75 s by default,
  and the next one begins at once. One that was given up never extends the time in which the master takes writes,
  even if it is stored later. If the API stays away, the master refuses writes with `UNAVAILABLE` at the latest one
  lease duration after its last renewal began. It takes them again once the API answers, unless another pod was first to
  take the lease.
- **Who is in sync.** The replica is less than `replica_lag_max` behind, has reported within that time, and
  has every entry that was acknowledged with `ALL`. One that was silent, or has just joined, is in sync again
  only once it has them; `ALL` writes already wait for it once it is within the limit, so that it catches up.
  A new master counts everything it holds as acknowledged. With a lease, a `replica_lag_max` below the lease
  duration counts as the lease duration wherever the master judges its replicas, so a silent replica may hold
  up an `ALL` write that long. A replica numbers its reports, and the master ignores one that arrives after a
  newer one. A replica of an older version numbers none, and all its reports count.
- **Who may take over.** The master names its last lease renewal in its answer to a report if the replica is
  in sync and cannot drop out before the write window of that renewal ends (one lease duration after the
  renewal began), even if it never reports again. A lease that was held is taken over only by a replica whose
  last verdict names the last renewal of the lease, however old the verdict is; this is checked in the same
  read of the lease that the takeover is written on top of. A replica that sees a new renewal reports at once.
  - **The master tells of each renewal** on the replication stream, once, in a message without content. A
    replica whose last verdict does not name that renewal reports at once, however far off its next look at
    the lease is. The message is no verdict and counts for nothing else. A stream also names the current
    renewal when it begins, but not before a full sync that is still to be sent; a copy of slots is told none.
    Data that is already queued for a replica goes first.
  - **A released lease** keeps the name of the last renewal (annotation `rations.io/released-renewal`), and the
    same rule applies. If an older version released it, the replica compares with the last renewal that it saw
    itself in that term.
  - **The gap,** about one network round trip for a replica that is caught up: a master that dies after a
    renewal and before the answer to the next report of a replica
    reaches it, or a report that is lost then, leaves that replica with a verdict of an earlier renewal, so it
    does not take over. A replica of a master of an older version, which names no renewal, never does.
  - A replica that may not take a lease that has run out or was released is no longer eligible, so the restore
    paths are open to it.
  - While the lease is live, a replica is ready while its verdict "in sync" is younger than `replica_lag_max`,
    or names the renewal that the lease shows. One that lost its master stays ready too, see below.
- **A replica that lost its master** is one that was in sync when its stream from the master ended. Only pods with
  elections have this state.
  - **It answers the reads that are for the master**, but only if the pod that asks first looked for the master among
    the pods of the partition, found none, and says so in its request. Any other pod refuses such a read, and so
    does a pod of an older version, which ignores the remark. The pod that asks takes the first such replica
    that answers, not the one with the newest data.
  - **A pod that only takes its time may be the master.** If a pod has not answered the read and could not be reached
    the last time, or its connection broke during the read, the pod that asks first sends it a health check. With an
    answer within 0.5 s, whatever it says, that pod's answer to the read is waited for (after a broken connection
    the read is sent to it once more), and no replica is asked in its place. Only without one it counts as not found.
    Only the newest health check of a pod counts. One whose connection breaks is sent again within the same 0.5 s. A
    pod that refuses connections counts as not found at once. A check that was sent is not cancelled when
    the read has its answer before.
  - **As soon as a master feeds it again it refuses them.** It takes `REPLICA_OK` reads all the while, also while it
    catches up.
  - **It stays ready**, because clients find only ready pods. It is ready until it must replace its data by a full sync
    or a restore, cannot follow the master or its slot table, or is cut off from a master that lives.
  - **Cut off from a master that lives**, it stops to answer after one lease duration: then it still sees new renewals
    in the lease. A new term gives it another lease duration to find the new master. It compares no clocks.
    While a master feeds it, from the first message until that stream ends, it is not cut off, however long it takes to
    catch up. If it loses that master too, the lease duration counts anew from that loss.
  - **If no replica may take over**, the replicas go on answering until a pod leads or they must replace their data.
  - **It is not in sync.** The state counts neither for write acks, nor for what `ClusterStatus` shows as in sync,
    nor for who may take over.
  - The slots are checked as for every read. If it is in doubt who has a slot, the read is `UNAVAILABLE`.
- **Pods notice a silent pod within about 5 s.** While a call is under way on a connection to another pod, they ping it after
  2 s without a message, and close one whose ping has no answer within 3 s. A read then goes to another pod. For
  a while after that, a read first waits at most 0.5 s for a sign of life from the lost pod before the other pods are
  asked too. A write
  or another call that must not run twice is not sent again: it fails, and may have been applied.
  - **Later writes leave a silent pod within about 1 s.** If a call for the master, such as a write, has no answer after 0.5 s, or its
    caller gives up before, the pod that passed it on sends the target a health check. Without an answer within 0.5 s
    the target is silent for it. That call is left alone. Later ones go to the other pods of the partition first, which refuse them
    unless they lead, and to the silent pod only after a sign of life, for which each of them waits at most 0.5 s per round.
    Any answer of the pod is one, also if it comes while a health check is under way that then gets none. If no pod takes the call, it is `UNAVAILABLE` and may be retried.
  - A master that gives signs of life keeps a call that takes long, and later ones still go to it. Only one
    health check of a pod runs at a time for this, so the newest one counts.
- **Clean shutdown:** within the drain time the master also waits until every replica in sync was told that the
  master waits for it until the end of the window of its last renewal. If the time ends first, it releases the
  lease all the same.
- **After its write window a master acknowledges no `ALL` write by giving up on a replica.** Who is in sync is judged
  at the latest at the end of the window, which every renewal moves. A write that a silent replica lacks then ends in
  `DEADLINE_EXCEEDED`, as does one whose master stepped down; it may still have been applied. A write that every
  replica in sync has is acknowledged, also after a clean shutdown released the lease.
- Each partition elects its master with a Kubernetes **Lease** (2 s, renewed every 0.5 s). Terms
  fence old masters. Only a replica that was in sync at the last renewal may take over, so no
  `ALL`-acknowledged write is lost by a failover. A master that cannot renew stops accepting writes. Clients follow a new master
  within about one lease period and a renew interval; in-flight writes fail `UNAVAILABLE` and can be retried.
- **Both clients try long enough for a failover.** By default they try a read or a repeatable write up to 20 times after
  `UNAVAILABLE`. The first wait is 50 ms, each further one is twice as long up to 500 ms, and each is shortened by up to half at
  random, so the waits add up to at least 4 s. With the default lease such a write then takes longer during a failover and does not fail.
  - One deadline, 10 s by default, covers all tries. When it passes the call ends in `DEADLINE_EXCEEDED`, and the text
    also says why the last failed try failed.
  - A call that must not run twice is sent again only if the request certainly never left, or if the pod says that
    it did not start the call. So it can fail during a failover.
  - An app can set the number of tries, and 1 means no retry. The Go client takes 1 to 100.
  - In the Go client an interceptor of the app runs once for each call, not for each try.
- **A failed call answers the code of what went wrong,** whatever its keys, fields, values and names say: the code is
  decided where the error is made, by the word for its kind that pods put before a reply's text, or else by the fixed
  parts of the message alone. A connection between pods that breaks during a
  call is `UNAVAILABLE`, also for a write, which may have been applied; the server does not send it again. A call that
  ran out of time on the way, also at a deadline of the connection itself, is `DEADLINE_EXCEEDED`. A fault of the pod
  that was passed the call (a failed task, damaged data) stays `INTERNAL`. During an upgrade a pod reads the replies of
  an older one without such a word as before, and its own replies stay readable for an older one.
- **`alter_index` is one step for whoever takes over.** If the master dies while it alters an index, the new
  master has the index as it was before, with every record, and its replicas do a full sync. So does a restore
  from S3 whose log ends there, and a pod that starts from a snapshot written meanwhile. The call was not
  confirmed: send it again. Partitions that have the new fields already are left as they are (§8.2). Every pod keeps both copies of the index in memory
  until the alter is done, which counts for the memory guard: on a partition that is more than about half full,
  calls that add data can be refused with `RESOURCE_EXHAUSTED` until then. The check of the records and the
  rebuilding list the keys of one shard at a time, not of the whole partition, and lock no shard while a record is
  visited. If several records do not fit an added field, which of them the error names is not promised.
  Other writes, also those of the `Data`
  service, wait for the end of the alter, so none that is confirmed is lost. Searches, aggregations, hash reads and
  the reads of an index's definition, counts, sizes, tags and checks between pods wait too, so none sees a half-altered
  index. A waiting one of these reads, or a waiting write of the `Data` service, holds none of the pod's threads for
  blocking work, which replication needs. A read that had to wait is refused like a new one if its pod may no longer
  serve it. It keeps its place under the limit of calls until it is answered or its caller gives up. A copy of slots that breaks off during an
  alter starts again from nothing, as any does.
  A snapshot written during an alter can hold the records from before it and the definition from after it. An index
  loaded from such a snapshot gets the fields of its definition, with a library that opens or restores it as with a
  pod, whether or not a log follows. If a record does not fit them and no log follows, no record is dropped: the
  alter counts as not done, can be repeated, and a line on stderr says why.
  A pod that leads with a snapshot that was written under writes, before it has all of them, starts a new history:
  its replicas make a full sync.
  This needs a version that knows it both on the master that dies and on the pod that takes over. During an alter whose
  entries no longer fit in the log, a replica that needs a full sync and a snapshot for S3 wait for its end.
- **A pod that loads its snapshot answers its probes.** Its port opens once the slot table is read, before the
  load. Until the data is loaded and its keys are checked, the health service says `SERVING` for
  `rations.v1.Replication` and `NOT_SERVING` for the overall status and the client services, and every other
  call, `ClusterStatus` too, fails with `UNAVAILABLE` and the metadata key `rations-not-started`, by which the clients
  know that any call may go to another pod. The pod takes no lease and follows no master
  meanwhile. Then it serves on the same port, which refuses no connection in between; a health `Watch` begun
  during the load ends. SIGTERM during the load ends the process at once with code 0, without a snapshot.
- **A stop reaches the final snapshot within 15 s**, so that it fits the grace period: every wait before it has a
  limit. These are the end of the election loop (1 s), a promotion that still runs (2 s; then its lease runs out by
  itself), the writes in progress and the last entries for the replicas (2 s), the release of the lease (5 s) and open connections (5 s; calls
  that run longer are cut off). With and without elections the pod takes no writes from then on
  (`UNAVAILABLE`), and once the snapshot begins no call succeeds any more, so **a clean stop with local snapshots
  loses no write that was acknowledged with `LEADER` or `ALL`**. The snapshot is written once, and the log says how long closing the database took.
- **A server that lost a background task exits.** If the election, the replication, the S3 sink or restore, or
  the work on the slot table ends or panics, the server logs which, stops as on SIGTERM (lease handed over, final
  snapshot) and exits with code 1. A stop that was asked for exits with code 0.
- **Local snapshots** (`--snapshot-dir`, a persistent volume): a restarted pod loads its newest
  snapshot and resumes as a replica from that LSN when its data is a prefix of the master's history,
  or full-syncs. A snapshot written under writes can reflect entries past that LSN, where a master of another term
  may have other entries. Until the replica has applied all of them, it tells such a master how far its snapshot
  reaches. It resumes only if that master took over all of those entries from the very term that the data is of, in
  the same history, and its log still holds what the replica lacks. In every other case it makes a full sync, also
  from a master of an older version, which does not know this. A snapshot that it writes meanwhile reflects those
  entries too, so this also holds after another restart, and no entry is applied twice. For that, a collection that is loaded from a snapshot which reflects entries past
  its LSN keeps that snapshot's number of shards, also if `--shards` or the CPUs differ now; a restart from a
  snapshot written without writes meanwhile, as after a clean stop, takes the configured number again. A fixed master (no election) writes itself from the
  start: it ends this when it starts, and feeds its replicas from its own log. A program that uses the library
  does the same with `stop_resuming` before it writes or feeds another database. If every pod of a partition was lost, after `--orphan-restore-ms` the first pod
  that restarted from a snapshot leads with its data and the generation rises (reason `restore`),
  unless the `Lease` could not be marked in time: then the pod leads in the old generation. An
  empty snapshot of no known history does not count. A snapshot written while a full sync loads is
  marked incomplete: a pod that restarts from it drops its data and starts empty.
  What was written after that snapshot is lost.
- **S3 sink: deprecated.** Log segments and snapshots to S3 and restore from it still work and warn
  at start; it will be removed once local snapshots cover recovery. `docs/OPERATIONS.md` has the layout.
  - **Old objects are deleted only once the segments have reached the newest snapshot**, also when one
    snapshot is kept. Until then the clean-up stays due and does not list the store.
  - **The slot table is in the store too**: its slots, the count of partitions and whether slots have
    moved. A cluster with S3 that finds no slot table of its own starts from the saved one. If
    `partitions` is another number, no pod serves, nothing is written, and the reason names the right one.
    A store without a saved table is read as if slots had never moved.
  - **The saved table fits the data beside it at any moment.** Slots change owner only once the store has
    their records under the new partition; then the master of that partition saves the table, and only after
    that the old one deletes the records. Until the table is saved, a restore finds the records as they
    were when the slots changed owner, and `lastUploadedLsn` of the new partition stands still.
  - The master of the last partition that holds slots saves a table that differs from the newest saved one,
    also the first time after an upgrade. While none was ever saved, it waits until every partition
    that holds slots serves and every pod of the cluster answers and runs a version that saves the table;
    with S3 no split begins while a pod does not. An older master would delete what it handed over at once.
- **Packaging:** one multi-stage Docker image; a Helm chart (`deploy/helm/rations`) with a
  StatefulSet and headless Service per partition, a ClusterIP client Service, a headless client
  Service over ready pods (the address clients use), RBAC for the
  Leases and the slot table, readiness and liveness probes. With `autoGrow` also the controller, with an account
  and rights of its own, and the Job of the uninstall.
  - **A node drain takes one pod of a partition at a time.** With two or more replicas the chart makes a
    PodDisruptionBudget per partition with `maxUnavailable: 1`, unless `podDisruptionBudget.enabled` is false. A new
    pod is ready only once it is in sync, so the next eviction waits for it. With `autoGrow` there is a budget for
    every partition up to `autoGrow.maxPartitions` in advance. With one replica there is none.
  - **The NetworkPolicy is off by default.** With `networkPolicy.enabled` the data pods take calls only on the gRPC
    port, and only from the data pods and the controller of the release and from the peers in
    `networkPolicy.allowFrom`. An empty list admits no client, and the notes of the chart say so. Outgoing calls
    are not limited. The port of `metrics.scrapePort` is open only to the peers in `networkPolicy.allowMetricsFrom`,
    who do not get the gRPC port by it. While that list is empty the port is closed, and the notes say so.
  - Turning either on or off restarts no pod.

## 9. Playground

A developer aid for trying the cluster by hand on a local Kubernetes (`make playground`): see which
pod leads each partition, kill pods, stop MinIO, and watch recovery while generated rows
are written to an index the user chooses (`docs/PLAYGROUND.md`). It has no authentication and must
never be exposed outside a local cluster.
It works on any dataset (the hashes under a set of key prefixes and the indexes over it), also one that an application
made, and its UI reaches every call of the `Rations` service that a client uses, except the maintenance call that
sweeps idle cursors (`cursor_sweep`). `make playground-local` gives the same
pages over one server without Kubernetes, except the cluster view.
One dataset picker, kept over a reload, serves the pages Datasets, Documents, Search, Aggregate, Suggestions and Analyzer. They try the
engine itself on the chosen index: indexes, full-text search, aggregation and cursors. For a dataset with one prefix, or over all keys, Search
and Aggregate can also leave the index to Rations (section 3) and then name the one that answered. The page Datasets shows for each dataset the estimated
data and index memory (section 6), summed over its indexes, and for each of several indexes its own; what a server does not tell
is shown as unknown, never as 0. Rows are generated from the
fields of the index or imported from CSV or JSON. A search is asked in the query language or with a form of filters, sort keys and groups. The page Suggestions
fills a suggestion dictionary and tries it as a type-ahead box. A record opened from a page has the forms for single hash and expiry calls.
