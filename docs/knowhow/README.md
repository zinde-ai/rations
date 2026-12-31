# How Rations works, in motion

Nineteen short animations, one for each part of the product: hashes, indexes, queries, ranking, aggregation,
expiry, snapshots, the cluster and its limits, and how an app connects.
To pause, scrub and step through them, clone the repository and open [`animation.html`](animation.html)
in a browser. For structures and algorithms in depth, open [`index.html`](index.html). What the product
guarantees is in [`docs/SPEC.md`](../SPEC.md), and what is supported in [`docs/FEATURES.md`](../FEATURES.md).

## Storing data

Shards, dictionaries and record sets, updates, snapshots.

![A record is hashed to a shard and split into dictionary values; an update frees the old value; snapshots go to disk](storing.gif)

## Hashes and keys

Writes that merge, counters, set if absent, many hashes in one call, deleting, listing keys.

![hash_set merges fields, hash_increment counts, hash_set_many reports a refused entry, the last field removed deletes the hash, list_keys takes a glob](hashes.gif)

## Indexes and fields

Prefixes, field types, filters, several indexes, aliases, altering and dropping.

![An index picks hashes by key prefix; text, tag and numeric fields are held differently; a filter keeps hashes out; alter_index rebuilds; drop_index leaves the hashes](indexes.gif)

## Searching

Conditions, bitmaps, sorting, merging the shards.

![A query runs on every shard: value sets are joined and intersected, sorted by the dictionary, then merged](searching.gif)

## The query language

Words, tags, ranges, AND, OR, NOT, fuzzy, prefix, phrase, should parts.

![Each part of a query string gives a set of records, and the sets are combined](queries.gif)

## Words and ranking

Analyzers, stems, terms and their records, BM25, highlighting.

![A text is cut into lower-case words, stopwords go and stems are added; a query word goes through the same analyzer; matches are ranked by BM25 and their words are marked](words.gif)

## Analyzers

The built-in analyzers, custom ones, Chinese, Japanese and Korean.

![english, standard and keyword make different terms of one text; a custom analyzer is a tokenizer and filters; CJK texts are cut with a dictionary](analyzers.gif)

## Synonyms and languages

Groups of words that find each other, one field in several languages.

![A synonym group widens plain words; a text field has a version for each language, read with its own analyzer](synonyms.gif)

## Pages and cursors

limit and offset, page tokens, aggregation cursors.

![A write shifts offset pages; a page token reads on after a key; a cursor hands out rows in batches](paging.gif)

## Search by key prefix

How Rations picks the index when a call names a prefix.

![The index with the needed fields, then the highest priority, then the fewest fields; no index is an error](prefix.gif)

## Suggestions

Strings with scores, prefixes, fuzzy, incr, delete.

![suggest_get finds strings by prefix, best score first; fuzzy allows one edit; incr raises a score](suggest.gif)

## Aggregating

Groups per shard, an exact merge, sorting and limits.

![Each shard keeps a count and a sum for each group; the groups are merged, so an average is the whole sum over the whole count; the rows are sorted and cut](aggregating.gif)

## Expiry

Time to live, exact expiry, removal, clearing, replicas.

![A record past its expiry is gone for every read at once; the normal delete path removes it; a plain write clears the TTL; replicas go by the master's clock](expiry.gif)

## Snapshots

Saving, checksums, crashes, restarts, losing every pod.

![Shards are saved one at a time to a file that is renamed into place; a restart loads it and catches up from the master; with every pod lost, the first one with a snapshot leads](snapshots.gif)

## The cluster

Partitions, replicas, slots, writes, searches, failover.

![Keys map to slots and partitions; a write goes to the master and its replicas; a search asks every partition; a replica takes over from a dead master](cluster.gif)

## Log and replicas

LSNs, acks, catching up, full sync, who is in sync.

![Every change is a log entry; acks NONE, LEADER and ALL answer at different moments; a replica far behind gets a full sync; only an in-sync replica may lead](replication.gif)

## Scaling

More replicas, a full partition, splitting a partition while the cluster serves.

![Replicas add copies; a full partition refuses new data; a new partition takes half of the fullest one](scaling.gif)

## Memory guard and limits

The warning, refusing new data, freeing memory, call and reply limits.

![A partition warns, then refuses data that adds memory, frees memory by itself and takes data again; maxCalls, maxReplyBytes and maxCursorBytes limit calls](guard.gif)

## Connecting an app

One name for the pods, any pod answers, retries.

![The client spreads calls over the ready pods; a pod routes a key to its master and gathers a search; safe calls are retried, counting calls are not](clients.gif)

## Changing them

Edit `animation.html`, then film the GIFs again with `node docs/knowhow/render-gifs.mjs`, or one part with
`node docs/knowhow/render-gifs.mjs expiry`. The names of the parts are the ids in the list `CHAPTERS`.
