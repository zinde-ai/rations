/* The C API of the Rations engine (crates/rations-ffi). Hand-written to match src/lib.rs. */
#ifndef RATIONS_H
#define RATIONS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct RationsEngine RationsEngine;

/* A borrowed byte string. */
typedef struct {
  const uint8_t *ptr;
  size_t len;
} RationsBytes;

/* A reply owned by Rust: free it with rations_buf_free. */
typedef struct {
  uint8_t *ptr;
  size_t len;
} RationsBuf;

/* An engine over a new in-memory database; free it with rations_engine_free. */
RationsEngine *rations_engine_new(void);

/* The same with the directory that holds the dictionaries of the analyzers japanese (the folder
 * lindera-ipadic) and korean (lindera-ko-dic), a path in UTF-8. Returns NULL and sets *err (if err is
 * not NULL) to an error text, freed with rations_string_free, if the path is not UTF-8. */
RationsEngine *rations_engine_new_with(RationsBytes dictionary_dir, char **err);
void rations_engine_free(RationsEngine *engine);

/* A query exceeded its requested time limit. */
#define RATIONS_QUERY_TIMEOUT 2

/* Runs one typed operation: `op` is a number from the table below, `request` the arguments in
 * the layout given there. Returns 0 and fills *out on success. A query timeout returns
 * RATIONS_QUERY_TIMEOUT. Other errors return 1. Errors set *err (if non-NULL) to their text. A NULL engine or out, a NULL request.ptr with a len above 0, an op that
 * is not in the table and a request that is too short, too long or malformed all give an error
 * text. Free *out with rations_buf_free and *err with rations_string_free.
 *
 * REQUESTS. All integers are little-endian. The primitives are u8, u16, u32, u64, i64, f64
 * (8 bytes, IEEE 754), "bytes" (a u32 length, then that many bytes) and "string" (bytes that are
 * UTF-8). A flag is a u8 that is 0 or 1. "opt X" is a u8 1 and X, or a u8 0 and nothing. "n x X"
 * is a u32 count n and n items X. A request must be read to its end: bytes left over are an
 * error. A time is a u64 seconds and a u32 nanoseconds (below 1000000000).
 *
 *   op   operation             request                                  reply
 *   100  hash_set              key; n x (field, value: bytes)           integer: fields added
 *   101  hash_get              key; field                               bytes, or nil
 *   102  hash_get_many         key; n x field                           nullable list
 *   103  hash_get_all          key                                      pairs
 *   104  hash_remove           key; n x field                           integer: fields removed
 *   105  hash_set_if_absent    key; field; value: bytes                 integer: 1 set, 0 not
 *   106  hash_has              key; field                               integer: 1 or 0
 *   107  hash_len              key                                      integer
 *   108  hash_field_names      key                                      list
 *   109  hash_field_values     key                                      list
 *   110  hash_field_len        key; field                               integer
 *   111  hash_increment        key; field; by: i64                      integer: the new value
 *   112  hash_increment_float  key; field; by: f64                      bytes: the new value
 *   113  hash_random_fields    key; opt count: i64                      pairs
 *   114  hash_fields_matching  key; opt pattern: bytes                  pairs
 *   115  hash_set_many         n x (key; n x (field, value: bytes))     report
 *   200  delete                key                                      integer: 1 deleted, 0 not
 *   201  exists                key                                      integer: 1 or 0
 *   202  list_keys             pattern                                  list
 *   203  expire                key; time: how long from now             integer: 1 set, 0 no key
 *   204  expire_at             key; time: since the Unix epoch          integer: 1 set, 0 no key
 *   205  ttl                   key                                      integer: nanoseconds left,
 *                                                                       or nil: none (no key, or
 *                                                                       no expiry)
 *   206  persist               key                                      integer: 1 or 0
 *   300  create_index          definition                               ok
 *   301  alter_index           name; n x field definition               ok
 *   302  drop_index            name; delete_docs: flag                  ok
 *   303  list_indexes          (nothing)                                list
 *   304  index_info            name                                     pairs
 *   305  add_alias             alias; index name                        ok
 *   306  update_alias          alias; index name                        ok
 *   307  delete_alias          alias                                    ok
 *   308  tag_values            index name; field                        list
 *   309  analyze               which analyzer; text: bytes              terms
 *   310  set_synonym_group     index name; group; n x word: string     ok
 *   311  delete_synonym_group  index name; group                        ok
 *   312  synonym_groups        index name                               pairs: (group, word) for
 *                                                                       each word, in order
 *   400  suggest_add           dictionary; string; score: f64;          integer: the size
 *                              flags: u8; opt payload: bytes
 *   401  suggest_get           dictionary; prefix; flags: u8;           nullable list
 *                              opt max: u32
 *   402  suggest_delete        dictionary; string                       integer: 1 or 0
 *   403  suggest_len           dictionary                               integer
 *   500  search               a SEARCH REQUEST                         search result
 *   501  aggregate            an AGGREGATE REQUEST                     aggregate result
 *   502  aggregate_cursor     an AGGREGATE REQUEST;                    cursor batch
 *                             opt rows in a batch: u32;
 *                             opt idle time in ms: u32
 *   503  cursor_read          index name; id: i64; opt rows: u32       cursor batch
 *   504  cursor_delete        index name; id: i64                      ok
 *   505  cursor_sweep         (nothing)                                integer: cursors freed
 *   600  free_unused_memory   (nothing)                                integer: 1 if it freed
 *                                                                      some (call again), or 0
 *
 * suggest_add flags: bit 0 adds the score to the string's score. suggest_get flags: bit 0 fuzzy,
 * bit 1 with scores, bit 2 trim, bit 3 with payloads. Its reply lists each string, then its score
 * (as text) when asked, then its payload (nil when it has none) when asked. Other bits are errors.
 *
 * A DEFINITION (create_index):
 *   name: string; n x prefix: string; filter: string (empty: none); opt default score: f64;
 *   language: string (empty: english), the analyzer of text fields that name none; n x storage option: u8 (0 max text fields,
 *   1 no offsets, 2 no highlight data, 3 no fields, 4 no frequencies); n x field definition;
 *   n x custom analyzer (name: string; analyzer definition), which text fields use by name;
 *   priority: i64 (0: none; one that does not fit in 32 bits is an error). Where several indexes can
 *   answer a call with a key prefix, the one with the highest priority does.
 *
 * A FIELD DEFINITION:
 *   name: string; alias: string (empty: none); type: u8 (0 text, 1 tag, 2 numeric); flags: u16;
 *   then a separator as a u32 character if bit 8 of the flags is set, then a weight as an f64
 *   if bit 9 is set, then the name of an analyzer as a string if bit 10 is set, then n x language
 *   (code: string; name of an analyzer: string) if bit 11 is set.
 *   Flags: bit 0 sortable, 1 unf, 2 no index, 3 case sensitive, 4 index empty, 5 index missing,
 *   6 no stem, 7 with suffix trie, 8 a separator follows, 9 a weight follows, 10 an analyzer
 *   follows, 11 languages follow. Other bits are errors.
 *   An analyzer is a built-in one (english, standard, keyword or another language, such as
 *   spanish or chinese) or a custom one of the index. Each language is a version of a text field: a text
 *   field of its own that reads the hash field "name.code". The hash field "name" is then not
 *   indexed. The engine refuses the combinations it refuses through its Rust API.
 *
 * An ANALYZER DEFINITION:
 *   tokenizer: u8 and what it needs; n x filter: u8, run in the order given.
 *   Tokenizers: 0 standard (words); 1 keyword (the whole text); 2 n-gram and 3 edge n-gram, each
 *   with min: u32; max: u32 (characters, 1 <= min <= max <= 15); 4 regex split with pattern: string
 *   (its matches separate the terms); 5 regex capture with pattern: string; group: u32 (each match
 *   of the group is a term, 0 is the whole match).
 *   Filters: 0 lowercase, 1 drop English stopwords, 2 add the English stem of each term, 3 fold Latin accents.
 *   A pattern is in the syntax of the Rust regex crate, has at most 1000 bytes and may not match
 *   the empty string. Finding all its matches takes at worst time that is quadratic in the length of
 *   the text ("a[^b]*b|a" on many "a"), and nothing limits it: keep patterns simple where values are
 *   long.
 *
 * WHICH ANALYZER a call uses is a kind: u8 and:
 *   0 name of a built-in one: string; 1 index name (or alias): string; name that its text fields
 *   use: string; 2 an ANALYZER DEFINITION, which no index needs to have.
 *
 * A TARGET, what a search or an aggregation runs on, is a kind: u8 and:
 *   0 index name (or alias): string; 1 key prefix: string (empty: all keys). With a key prefix the
 *   engine picks the index: one whose only prefix it is, without a filter, with every field that the
 *   call names. It is an error if there is none. The reply names the index that answered. The page
 *   after a page token comes from the index of the token.
 *
 * A SEARCH REQUEST, in this order:
 *   a TARGET; query: string; flags: u16; opt limit; opt sort;
 *   n x return field; scorer: string (empty: the default); n x in field: string;
 *   n x in key: string; n x numeric filter; n x param; opt dialect: u32; opt slop: u32;
 *   language: string (empty: the default); opt timeout in ms: u64; opt summarize; opt highlight;
 *   opt after: bytes; n x typed filter; opt text; opt should (as text).
 *   Flags: bit 0 no content, 1 with scores, 2 explain score (it implies the scores), 3 with sort
 *   keys, 4 verbatim, 5 in order, 6 with page token. Other bits are errors. An empty list (return
 *   fields, in fields, in keys, params, filters, load fields) means the option is absent: it is
 *   not sent on.
 *   limit: offset: u64; count: u64.   sort: field: string; order: u8 (0 ascending, 1 descending).
 *   return field: name: string; alias: string (empty: none). The engine takes a list of names
 *   with no alias, or one field with an alias; any other mix is an error.
 *   numeric filter: field: string; min: bound; max: bound. A bound is a u8: 0 none (unbounded),
 *   or 1 inclusive or 2 exclusive, then an f64 (not NaN).
 *   param: name: string; value: string. A dialect above 255 is an error.
 *   summarize: n x field: string; opt frags: u32; opt len: u32; opt separator: string.
 *   highlight: n x field: string; open tag: string; close tag: string (both empty: <b>, </b>).
 *   after: the page token of the page before, as its search result gave it. The reply is the page
 *   that follows, with the next token (flag 6 is not needed). The query and the options that choose
 *   or order the documents must be those of that page; the count of the limit, what is returned of
 *   each document and the timeout may change. A token that is empty, damaged, of another
 *   search or older than a change of the definition of the index is an error, and so is one with an
 *   offset above 0.
 *   typed filter: a kind: u8 and: 0 field: string; n x value: string (a tag or text field has one of
 *   the values); 1 field: string; min: bound; max: bound (a numeric field is in the range).
 *   text: words: string (at most 4 KiB); n x field: string (none: every text field); opt which
 *   analyzer reads the words (absent: that of each field); opt language: string (the code of a
 *   language of the fields: only that version is searched).
 *   should: words that only raise the score, each on its own. They never decide which documents are
 *   found: alone they find every one, also those without the language.
 *   Every typed filter must hold and every word of the text must be found, next to the query unless
 *   that is empty. Values and words are data, not query syntax: nothing in them needs an escape.
 *
 * An AGGREGATE REQUEST, in this order:
 *   a TARGET; query: string; flags: u8; opt dialect: u32; n x param (as
 *   above); opt timeout in ms: u64; n x field the words are looked for in: string (none: every
 *   text field); n x step, run in the order given.
 *   Flags: bit 0 verbatim, 1 add scores (each row starts with its document's score as __score).
 *   Other bits are errors.
 *   A step is a kind: u8 and:
 *     0 load        mode: u8; with mode 0: n x (name: string; alias: string, empty: none); mode 1
 *                   loads every field. Fields load in the order given.
 *     1 group by    n x field name: string; n x reducer
 *     2 apply       expression: string; alias: string
 *     3 filter      expression: string
 *     4 sort by     n x (field: string; order: u8, as above); opt max: u64
 *     5 limit       offset: u64; count: u64
 *   reducer: function: string; n x argument: string (as written, "@price"); alias: string
 *   (empty: none). Steps of one kind may repeat and come in any order the engine accepts.
 *
 * REPLIES (the first byte is the tag):
 *   0 ok: nothing more.            1 integer: i64.            2 bytes: u32 length and data.
 *   3 nil: nothing more.           4 pairs: u32 n, n x (name: bytes, value: bytes).
 *   7 list: u32 n, n x bytes.      8 nullable list: u32 n, n x (u8 1 and bytes, or u8 0 for nil).
 *   5 search result: total: u64; u32 n documents, each: key: bytes; score: opt f64; explanation:
 *     opt (text: bytes; u32 n parts, each part again text, n and parts); sort key: u8 0 none,
 *     1 missing, 2 and an f64, or 3 and bytes; u32 n fields, each (name: bytes, value: bytes);
 *     after the documents page token: opt bytes. There is one if the search asked for it (flag 6
 *     or after) and the page is full; without one nothing follows. It is opaque and not encrypted;
 *     then the name of the index that answered: bytes.
 *   6 aggregate result: total: u64; u32 n rows, each: u32 n columns, each: name: bytes and a
 *     value: u8 0 nil, 1 and an f64, 2 and bytes, or 3 and u32 n items, each bytes; after
 *     the rows the name of the index that answered: bytes. A cursor is read through that index.
 *     Then u32 n warnings, each bytes: why the rows ended early (an apply or filter step read a
 *     field that a document lacks). n is 0 when nothing did; at most 1 today.
 *   9 cursor batch: id: i64 (0: the last batch, the cursor is gone), then as an aggregate
 *     result without its tag. Only the last batch (id 0) has warnings, also when it has no row.
 *  10 report: written: u64; new fields: u64; u32 n entries that were not written, each (key: bytes,
 *     reason: bytes).
 *  11 terms: u32 n, each: term: bytes; position: u32 (which of the words that are kept it comes from,
 *     from 0); start: u64 and end: u64 of its word in the text, in bytes. A text over 64 KiB is an
 *     error of analyze.
 * index_info is pairs: index_name, key_type, prefixes (comma-joined), default_score, priority,
 * filter (only if the index has one), attributes (comma-joined aliases) and num_docs.
 */
int32_t rations_call(const RationsEngine *engine, uint32_t op, RationsBytes request,
                     RationsBuf *out, char **err);

void rations_buf_free(RationsBuf buf);
void rations_string_free(char *text);

/* Engines, replies and error texts handed out and not freed yet. */
size_t rations_live_objects(void);

#ifdef __cplusplus
}
#endif

#endif
