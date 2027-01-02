# The playground

A developer aid for trying Rations by hand. It has two modes: a **local** one (no Kubernetes) that
serves the web UI over one real in-memory server, and a **Kubernetes** one that builds a whole cluster on
your machine and lets you break it.

> **No authentication, no TLS.** The Kubernetes playground can delete every pod of its cluster, and
> anyone who can reach its port can do it. Run it only on a local cluster (minikube, kind). The scripts
> create such a cluster for you; never point them at a shared one.

## Search locally

```sh
make playground-local
```

Open <http://127.0.0.1:8787> and first create a dataset on the [Datasets page](#datasets-page): type fields of your
own or start from a ready schema, and let the page write sample rows, or bring your own CSV or JSON. Then open the
[Search page](#search-page) to ask in the query language, or to filter, sort and group with a form.
The command starts a real in-memory Rations server, prints its gRPC address for
other clients, and stops (discarding the data) on Ctrl-C.

Local mode has every page except [Overview](#overview-page): datasets, documents, search, aggregation, suggestions,
the analyzer and generated rows. It is one server and no cluster, so there are no pods, leaders, failover, S3 or timeline to see, and
the routes under `/api/cluster`, `/api/events` and `/api/actions` answer 404. To try failover, use
[`make playground`](#kubernetes-playground): it runs real pods and lets you kill them.

- To use an existing server: `RATIONS_PLAYGROUND_RATIONS_ADDR=http://127.0.0.1:50051 make playground-local`.
  Writes from the data pages then change that server.
- To try the analyzers `japanese` and `korean`, which are refused without their dictionaries:
  `RATIONS_DICTIONARY_DIR="$(make -s dictionaries)" make playground-local`. It downloads them once.
- To change the UI port: `PLAYGROUND_LOCAL_LISTEN=127.0.0.1:8788 make playground-local`.

## Kubernetes playground

See which pod leads each partition, how many shards, replicas, lag and what is in S3; kill pods, a master,
a partition or everything, or stop MinIO; watch the recovery on a timeline; keep an index busy with
generated rows meanwhile.

```
 browser ──► playground (one pod: web UI + JSON API) ──gRPC──► rations pods (P partitions x R pods)
                 │                                              │
                 └── Kubernetes API (list/delete pods, read Leases, scale MinIO) ── MinIO (S3)
```

### Requirements

- Docker (running), and **minikube** (the default) or **kind** (`CLUSTER_TOOL=kind`).
- `kubectl` (minikube can supply one: the scripts fall back to `minikube kubectl --`).
- `helm`, or nothing: without it the chart is rendered by the `alpine/helm` image through Docker.
- About 6 GB of memory and 20 GB of disk for the default setup (2 partitions x 3 pods, 8 shards, MinIO,
  the playground). The first start builds the images (about ten minutes); later starts reuse Docker's cache.

### Start, look, stop

```sh
make playground          # cluster, images, MinIO, rations chart, playground; prints the URL
make playground-status   # pods and the URL
make playground-down     # delete the namespace (DELETE_CLUSTER=1 also deletes the cluster)
make playground-test     # up, then API checks (seed, query, kill a master), then down
```

`up.sh` starts a minikube profile named `rations`, builds `rations-server` and `rations-playground` with
`deploy/playground/Dockerfile`, loads them into the node (nothing is pulled from a registry), installs
MinIO (`deploy/playground/minio.yaml`), the chart (`deploy/helm/rations`, rendered and applied) and the
playground (`deploy/playground/playground.yaml`), waits until all is ready, and prints the URL. Running it
again updates the platform in place. Everything lives in the namespace `rations-playground`.

The chart is set to release `rations`, P = 2, R = 3, 8 shards per collection, `acks=leader`, S3 segments
every second and snapshots every minute (so the "S3 LSN" moves and a restore has something recent), bucket
`rations-playground` on the platform's MinIO. The playground pod's ServiceAccount may only get, list and
delete pods; get and list StatefulSets, Deployments and Leases; and patch `deployments/scale` (to stop and
start MinIO).

### Options

Pass options on the Make command line, for example `make playground PARTITIONS=1 POD_MEMORY=2Gi`. All
options are environment variables of the scripts (a test keeps this table in line with them).

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `CLUSTER_TOOL` | `minikube` | all | `minikube` or `kind`. The `kind` path follows the end-to-end script `deploy/e2e/run.sh`; its URL is the node's Docker-network address, which only a Linux host can reach (on Docker Desktop use `kubectl port-forward`). |
| `PROFILE` | `rations` | all | minikube profile, or kind cluster name |
| `NAMESPACE` | `rations-playground` | all | Namespace of MinIO, the chart and the playground |
| `PARTITIONS` | `2` | up, test | Number of partitions, P |
| `REPLICAS` | `3` | up, test | Pods per partition, R |
| `SHARDS` | `8` | up, test | Shards per collection (`RATIONS_SHARDS`) |
| `DEFAULT_ACKS` | `leader` | up | Default write acks of the cluster: `none`, `leader` or `all` |
| `POD_MEMORY` | `1Gi` | up | Memory limit of each rations pod |
| `CPUS` | `4` | up | minikube: CPUs of the node |
| `MEMORY_MB` | `6144` | up | minikube: memory of the node, MB |
| `DISK_SIZE` | `20g` | up | minikube: disk of the node |
| `K8S_VERSION` | (empty) | up | Kubernetes version; empty keeps the tool's default |
| `MINIKUBE_ARGS` | (empty) | up | Extra arguments for `minikube start` |
| `NODE_IMAGE` | `kindest/node:v1.32.2` | up | kind: node image |
| `RESTRICTED_SANDBOX` | `0` | up | `1` when Docker itself runs in a restricted sandbox: uses containerd in the node with `restrict_oom_score_adj` (see Troubleshooting) |
| `SERVER_IMAGE` | `rations-server:playground` | up | Name of the server image |
| `PLAYGROUND_IMAGE` | `rations-playground:playground` | up | Name of the playground image |
| `MINIO_IMAGE` | `bitnamilegacy/minio:2025.4.22` | up | MinIO image (frozen, unmaintained copy; set a maintained one when you can reach it) |
| `HELM_IMAGE_TAG` | `3.16.3` | up | Tag of the `alpine/helm` image used when `helm` is not installed |
| `EXTRA_IMAGES` | (empty) | up | Space-separated images the node cannot pull itself (a restricted network), pulled by the host's Docker and loaded into the node; pods in `kube-system` that waited for them are restarted |
| `SKIP_BUILD` | `0` | up | `1` uses the images that already exist in Docker |
| `BUILD_CA_FILE` | (empty) | up | PEM bundle to trust while building (a TLS-intercepting proxy) |
| `PLAYGROUND_PORT` | `30080` | up | NodePort of the playground Service |
| `TIMEOUT_READY` | `420` | up | Seconds to wait for each rollout |
| `DELETE_CLUSTER` | `0` | down | `1` also deletes the minikube profile (or kind cluster) |
| `TEST_RECORDS` | `1000` | test | Records the test seeds |
| `KEEP_PLATFORM` | `0` | test | `1` leaves the platform running after the test |

## The UI

Open the URL `up.sh` printed. A sidebar switches between the pages; each has an address of its own:

| Page | Address | For |
|---|---|---|
| Overview | `#cluster` | the pods, failures, the timeline and a write load (only with a cluster; in local mode the address opens Datasets) |
| Datasets | `#datasets` | make, fill, choose and drop datasets; define indexes (`#data` and `#record` open it too) |
| Documents | `#documents` | list, add, open and delete the documents of a dataset |
| Search | `#search` | the query language and a form, on any index (`#lab` and `#records-search` open it too) |
| Aggregate | `#aggregate` | pipelines and cursors on any index |
| Suggestions | `#suggestions` | fill a suggestion dictionary and try it as a type-ahead box |
| Analyzer | `#analyzer` | see the terms an analyzer makes of a text |

### The dataset picker

A **dataset** is a set of key prefixes with the indexes over it; the playground derives the list from the
indexes that exist, so an index of an application shows up too. Every page except Overview has the picker at the
top. It shows a dataset by its prefixes, or as "all keys" when its indexes have none. When a dataset has several
indexes, a second picker chooses the index. **Refresh** reads the list again; opening a page does too.

Datasets, Documents, Search and Aggregate work on the chosen dataset and index; Suggestions offers a dictionary named
after the dataset, and Analyzer the analyzers of the index.

The choice is part of the address (`#search?index=movies`), so a copied address opens the same index, and Back
and Forward work. The browser remembers it for a visit without one. When the chosen index is gone, the page takes
the first index of the same dataset, or the first of all.

On Search and Aggregate the index picker of a dataset with one prefix, and of "all keys", has the entry **Choose
automatically**, also with one index. The call then names the key prefix (the empty one for all keys), Rations picks an index that has the fields the call needs
(`SPEC.md` §3), and the result says "answered by" and its name. The lists of fields offer the fields of all indexes of
the dataset; when no single index can answer, the server's text says why. The entry stays chosen when you choose another
dataset, open another page or reload (`&auto=1` in the address), until you choose an index. The other pages work on the
index that was chosen before it.

While there is no dataset, Documents, Search, Aggregate and Suggestions show only a button that leads to the form for a new one.

### Overview page

Only the Kubernetes playground has this page.

One card per partition. Its header shows the leader, the **term**, the **generation** (it goes up when
writes may have been lost, `SPEC.md` §8.1) and why it last changed (`failover`, `restore`). Under it: the S3
position (last LSN uploaded against the master's newest) and upload errors. A box per pod:

| Colour | Role | Meaning |
|---|---|---|
| violet, **LEADER** badge | Master | takes the partition's writes |
| green | Replica, in sync | applied what the master has (lag in entries and ms) |
| amber | Replica, syncing | catching up, or not in sync |
| blue | Restoring | a master loading its partition |
| red, hatched | Down | missing, not running or not answering |

A red banner appears when a partition has no leader. The page refreshes every second. The **Failure lab**
holds the cluster-wide controls: the **Crash (grace 0)** switch (deletes pods with a grace period of 0: a fast kill, **not** a lease expiry,
because the kubelet still sends SIGTERM first and the server hands the lease over); MinIO **Stop** and
**Start** (an S3 outage); **Delete every pod** (asks to confirm). Each partition card has its own **Kill master**, **Kill
all pods** and **Simulate an isolated master**, and each pod **Delete pod**. The **timeline** lists what the
playground observed (leader changed, no leader, generation changed, pod lost, pod back, your actions),
newest first.

The **Write load** card writes generated rows while you break things, as **Sample rows** of the Datasets page does.
Choose the index (the one the other pages work on comes first), the number of rows and the seed. **Add** writes
new rows, **Change** gives a share of the rows new values, and **Delete** removes rows; a bar shows the progress, and an
error of the cluster is shown as it is. Hash calls have no `acks`, so these writes take the default of the
cluster, which `DEFAULT_ACKS` sets ([Options](#options)). Without an index the card leads to the Datasets page.
When the list of indexes cannot be read, **Try again** reads it once more.

### Datasets page

This page, Documents, Search and Aggregate try the engine itself. They work the same in the local and the Kubernetes mode.
When the server refuses a call, its error text is shown as it is and what you typed stays.

- **Datasets:** every dataset with its prefixes, indexes and document counts, and about how much memory it takes:
  **data** is the records, **index** is what only searches use. The two numbers are estimates and can be far off for a
  small dataset. Every index keeps its own copy of the records, so a dataset with several indexes shows the sum, and each
  index its own numbers. Documents that no index holds and the copies on replicas are not counted. "–" means unknown,
  for example while a pod runs an older version; a dataset that never had records shows it too. **Work on this** chooses the dataset, as the
  picker does. **Drop dataset** first shows the indexes and the number of keys that go, and the other datasets that can
  hold the same keys. It deletes every key under the prefixes, also those that no index holds. The dataset "all keys"
  cannot be dropped as a whole. While a drop runs, the page creates no dataset and writes no documents;
  while a job of the open page writes, changes or deletes documents, that page drops no dataset and no index. It does
  not know of jobs started in another tab or before a reload, so a drop there is not held back.
- **New dataset, Your fields:** the one form that makes an index. **Start from** no fields, or from a ready schema
  (`articles`, `logs`, `people`), which only fills in the name, the prefix and the fields: change what you want. A name
  or prefix you typed stays, and fields you changed are replaced only after a question. The prefix follows the name
  until you type one; several go one per line, and none means every hash. A filter is optional. So is the **Priority**, a whole number: of several indexes that can answer
  a call by key prefix, the one with the highest does (blank is 0, and it cannot be changed later). **Language** is the analyzer of every text field that names none
  (`english` unless you choose another), also of one added later. **Rows** is the number
  of sample rows (0 to 5,000,000) and **Seed** picks them; the first five show as you type. With several prefixes you
  choose the one the rows go to, and for an index over every key you type one.
  **Create dataset** makes the index, writes the rows with a progress bar, and chooses the dataset; before that nothing
  is written. A name that is taken is refused and nothing is written. When the prefix is in use the page warns: the
  index holds the documents that are there too.
- **New dataset, Your data:** paste CSV, JSON (an array of objects) or JSON lines, or choose or drop a UTF-8 file, and
  press **Preview** (a file is previewed at once; of several dropped files only the first is taken). One call takes at
  most 20 MiB. White space around a column name is not part of the name. The preview shows the format, the number
  of rows, the rows with an error and their lines, and the first 20 rows. It suggests an index field for each column,
  with the reason; change the types and options, and remove or add fields. The key of a row is the prefix and the value of
  the id column, or the row number without one. **Create dataset** makes the index, writes the rows with a progress bar, and
  lists the first 100 skipped rows with line and reason. A row is skipped when it cannot be read, has no value, has no id
  or the id of an earlier row, is larger than 4 MiB, or is refused by the server (a value that does not fit an
  index, or a key that is a suggestion dictionary);
  the other rows are written. When the load fails, the index stays and your rows go to
  **Add rows** with their format, id column and prefix, so sending them again gives the same keys. They stay in **Your
  data** when **Add rows** holds other rows or the new dataset cannot be shown; the id column and the prefix are kept
  until you put other rows there. Rows you put into **Your data** while the load runs stay.
- **Add another index** on a dataset opens "Your fields" with the prefix fixed, no sample rows, and a button for each
  field name found in the first 200 documents of each prefix.
- **Add rows** on a dataset takes the same text or file and writes under the prefix of the dataset, without a new index.
  With several prefixes you choose one; for an index over every key you type one. The preview names the columns that no
  index of the dataset has, and the rows that will change a document that exists: it gets the values of the row and keeps
  its other fields.
- **Request JSON** of both previews shows the load with its text shortened, and a `curl` line that sends the same load
  from a file (it needs `jq`).
- **Sample rows:** writes 1 to 5,000,000 rows with exactly the fields of the chosen index, and shows those fields and
  the first five rows of the seed before. A value follows the name of its field (`city`, `unit_price`, `email`), as
  far as the type can hold it; any other name gets a value of the type. A title, a description or a text with any
  other name is Spanish or Japanese in a field with the analyzer `spanish` or `japanese`, else English. The keys are
  the prefix and a number, after the highest one there is, so no row is overwritten. With several prefixes you choose
  one; for an index over every key you type one. With a filter, the rows it leaves out are stored but not found in
  this index. **Create an index with other fields** goes to the form "New dataset", and an index made without rows
  brings you back to this card.
  **Change** gives a share of the rows new values, and **Delete** removes a number of them. Both pick random keys made
  of the prefix and a number, whoever wrote them, so your own rows with such keys change too. A changed row gets a
  value for every field of the index; its other fields stay.
- **Analyzer of a text field:** in "New dataset" and "Add fields" a text field takes a built-in analyzer or one of the
  index's own. **+ language** gives it language versions instead, each with a code and an analyzer; a record then holds
  the text in `description.en`, and so do the sample rows. **Your own analyzers** of "New dataset" defines them: a name, how the text is cut (the
  tokenizer, with its sizes or its pattern) and what happens to the terms (the filters, which run in the order shown).
- **Definition:** prefixes, filter, priority, own analyzers, fields with their options, and the document count. **Drop index** asks
  first; the documents stay stored unless you tick **Also delete its documents**.
- **Tag values:** the different values of a tag field.
- **Add fields:** more fields for the index; the ones it has stay as they are. A field that has languages gets another one when you
  type its name again with only the new languages and its other options as they are.
- **Aliases:** add an alias, move it to the chosen index, delete it. The list holds only the aliases this page
  added or moved since it was opened, because the server has no call that lists aliases. Dropping an index
  deletes its aliases.
- **Synonyms:** the synonym groups of the index. **Save** sets the whole group of that name to the words, one per line;
  **Delete** removes it; **Edit** in the list fills the form with a group. Plain words of a search use the groups;
  phrases, patterns, tags and `verbatim` searches do not. **Try it on Search** opens Search on the index.

An index, an alias or a synonym group cannot be named `.` or `..`: a browser drops those from a URL, so the page could not reach
it.

### Documents page

- **The list:** the keys of the dataset with their fields, 10 to 100 on a page, one list for each prefix. A prefix that
  starts with another prefix of the dataset has no list of its own: its keys are in the list of the other. **Refresh**
  next to the picker reads the list again; a document that expired is gone then. A list has at most 40 columns. A
  suggestion dictionary under the prefix is listed too, but it can be neither opened nor ticked.
- **A key** opens the record panel (see [One record](#one-record)).
- **New document:** the key, with the prefix filled in, and the fields of the chosen index; an empty field is not
  written. A key that is taken, or that is outside the dataset, is refused. Add other fields in the panel afterwards.
- **Several documents:** tick them, also on more than one page. **Check they exist** counts the ones that are still
  there; **Delete** asks first and names them.

### Search page

The switch at the top chooses how to ask the index: **Query language** or **Form**. Each keeps its input and its
answer while the other is open.

**Query language:** type a query, or press one of the examples; Ctrl+Enter runs it. The examples name fields of
the chosen index; one that needs a type of field the index lacks is not there. **Request JSON** shows the call. All of
the query language works here: `arrival ~alien` finds what `arrival` finds and puts the documents with `alien` too
higher. The options:

- **Words in fields, and filters by value** (below the query): words that must all be found in the fields you tick (none:
  every text field), in one language of these fields or in all, read by the analyzer of each field or by the one you
  choose. **Should words** are looked for in the same way, but only raise the score of the records that have them. A
  filter keeps the records whose field has the value: a tag (several, separated as in the field, find any of them), a word of a text field, or a number. All of it stands besides the query, so keep `*` there to search by this
  alone. The values are not query syntax. A ticked field without the chosen language is the server's error.
- **Page, Sort, Show:** the limit and offset, the sort field, keys only, scores and their explanation, and the value
  each document was sorted by.
- **Fields to return, Where to look, Word matching:** the fields and the names they get, the text fields and keys to
  look in, slop and word order.
- **Time limit:** the milliseconds the server may take. Past it the page shows the server's error. Blank means no limit.
- **Names of fields:** the lists to sort by, look in, mark and summarize offer the indexed fields under their query
  names (`alias`), as do the steps of the Aggregate page. **Fields to return** lists every field under the name of its
  hash field, also one that is not indexed.
- **Number filters:** ranges of numeric fields, besides what the query asks. A blank end does not limit;
  **exclusive** leaves the number itself out.
- **How the query is read:** exact words (no other forms of a word), the dialect (1 to 4), and a value for each `$name`
  that stands for a tag or a bound of a range in the query (dialect 2 or later).

- **Pages:** a search returns 10 documents unless you set a limit, and at most 1,000; a limit of 0 gives only
  the count. **Previous** and **Next** move the offset by one page. When the query or an option that decides which
  documents are found, or their order, changed since the last search, they start from the first page.
- **By offset, By token:** the switch above the limit. By token goes through all matches with page tokens: **Next
  page** continues after the last row until nothing follows, and the pager counts the rows seen. Documents written on
  the way do not shift the pages. There is no jump to a page; **Start again** and **Search** go to the first one, and so
  does the next page after a change of the index, the query, a filter or the sort. The limit and the returned fields
  may change between pages.
- **Highlights:** **Mark matched words** draws each matched word highlighted. The page asks the server to put
  the private characters U+E000 and U+E001 around a match and turns them into marks, so HTML in a document is
  shown as text and never runs. Text that itself holds those characters is marked too. **Show summaries** cuts
  a text field down to short pieces around the matches.

**Form:** a filter builder (all/any groups, NOT, equals, one of, range, exists, missing), sort keys, group-by with
reducers and group sort, limit and offset, and, only with a cluster, **Read from** master or replica. **Request JSON** shows the call.

- **Fields:** the indexed fields of the chosen index, under their query names. The request carries the name of the
  hash field, because that is what `POST /api/data/query` takes; the index is its `collection`.
- **Equals** on a text field looks for one word. On a tag field, several values (separated as the field separates
  its tags) match documents with any of them: `smart,organic` finds both.
- **Result:** the total, the time taken and, with a cluster, where it was read from and the partition generations reported.
- Choosing another index empties the form and the result.
- The form needs a named index: with **Choose automatically** it says so and does not run.

### Analyzer page

Shows the terms an analyzer makes of a text, with the position of each, the word it is made of and the place of that word
in bytes. A `+` marks a stem. Choose a built-in analyzer, one of the chosen index, or **your own** to try a definition
before you make an index with it. A wrong pattern, or `japanese` or `korean` without its dictionary, shows the error of
the server. The page needs no dataset, and it
writes nothing.

### One record

Press the key of a search result or of a row on the Documents page, or type a key on the Search page and press **Open a
record**. The record opens in a panel beside the page (over it in a narrow window); the query, its options and the page
stay.

- It shows every field of the hash with its type in the index, or "not in this index", the time to live that is
  left, and whether the record is in the index. The index is the one that answered the search, else the chosen one. When it is not, the panel gives the likely reason: the key has none of
  the prefixes, the filter leaves it out, or a numeric field holds something else.
- Change values, or add a field with **+ field**, and press **Save changes**. Only the changed fields are sent
  (**Request JSON** shows them), so a change that someone else made to another field stays. A value that is not text is
  read only and never written. So is one with mixed line ends or a carriage return alone: a text box would change them.
- **Replace** sends every field the panel shows and removes all others: the ones you marked with **Leave out**, and any
  that someone else added meanwhile. It cannot send a value that is not text. **Delete** asks first.
- **Time to live:** set it in seconds or at a time (of the browser's time zone), or clear it.
- **Read from** master or replica, only with a cluster, shows the record as that index has it, with the partition's
  generation.
- **Field operations:** a menu of the calls on single fields: read, count, list, measure, pick at random, find by name,
  set when absent, remove, and add to a whole or a decimal number. **Request JSON** shows the call. Whole numbers keep
  all 64 bits. An operation that writes reads the record again; what you typed and did not save stays.
- After a write the panel reads the record again and the page asks its search again. When the record left the results,
  the panel says so and stays open.
- **Close** or Escape closes the panel. Closing it, or opening another record, asks first when changes are not saved.
  Choosing another index or page keeps the panel and what you typed.
- A save, a replace or a field operation does not write a record that was deleted or expired after you opened it. A key that is exactly `.` or `..`
  cannot be opened: a browser drops it from a URL.

### Aggregate page

A query, then a pipeline of up to 12 steps that run from top to bottom: load, apply, filter, group, sort and
limit. The examples are made of fields of the chosen index. **Query options** has exact words, the dialect and the
values of `$name`s as on the Search page, the text fields to look in, the score of each document as `__score`, and a time limit in milliseconds.
The page runs the pipeline up to each step in turn, and each run has that time. Cursor mode has no time limit.
**Read the answer as** has two modes:

- **All rows:** every step shows the rows it produced: 10 at first, more on request. The route returns 100
  rows for a step unless the request sets `row_limit` (at most 1,000); the page asks for 1,000. When a step is
  refused, the steps before it still show their rows. A sort with no maximum and no later limit keeps 10 rows.
- **Cursor:** the server runs the pipeline once and hands out the rows in batches. Set the rows in a batch (1 to
  1,000) and the longest idle time (up to 300,000 ms), then press **Read next batch** or **Delete cursor**.
  Opening another cursor or leaving the mode deletes the open one.

When a step's field is missing from a document, the rows end there and the page shows a warning next to the rows,
with a hint to guard the field with `exists()`. In cursor mode the warning comes with the last batch, and the
cursor counts as ended, not as failed. A sort or group step after that step is still refused, and the error names the field.

The cursor panel names the state of the cursor:

| State | Meaning |
|---|---|
| Open | there may be more rows; the server drops the cursor when nobody reads it for the idle time |
| Perhaps open | a read or a delete failed, so the page cannot tell; press a button again to find out |
| Finished | the last batch was read, and the cursor is gone |
| Deleted | you deleted it; the rows not read yet are gone with it |
| Gone | the server no longer has it (idle for too long, or its index was dropped); open a new one |

With **Choose automatically** the panel names the index that answered, and every batch is read through it.

A batch is handed out only once. If a read fails, the panel warns that rows can be missing after that batch.

### Suggestions page

- **Dictionary:** the name and the number of strings. The name offered first is made of the prefixes of the chosen
  dataset (`suggestions:movies:`), so two datasets do not share a dictionary; type another one if you like. The server
  has no call that lists dictionaries, so **Used before** offers the last 30 names that this browser saw with strings in
  them. **Drop dataset** deletes a dictionary only when its name starts with a prefix of the dataset.
- **Type ahead:** asks the server at each key press, from two letters on, and shows the best score first. **At most**
  limits the number (5 when blank), **Fuzzy** also finds strings one typing error away, **Trim** leaves out those that
  score far below the best, **Scores** and **Payloads** show what belongs to each string. The score depends on what is
  typed. **Delete** next to a string removes it.
- **Add a string:** with a score and an optional payload. A string that is there gets the new score, or with **Add to
  its score** the sum. A string has 1 to 255 characters.
- **Fill from a tag field:** adds each different value of a tag field of the chosen index with score 1, up to 5,000
  values. A string that is there already gets score 1 too.

**Request JSON** in each card shows the call.

### Calling the API with curl

The JSON API has no authentication, but a state-changing request (`POST`, `PUT`, `PATCH`, `DELETE` under
`/api/`) must carry `Content-Type: application/json` or the header `x-playground: 1` (the UI sends it), and
an `Origin` header, if present, must name the same host as `Host`. A web page on another site can do
neither, so it cannot delete your pods behind your back; anything else gets 403. Behind a proxy that
rewrites `Host` the UI's own calls are refused, so reach the playground by NodePort or `port-forward`. It
does not defend against DNS rebinding: use loopback or a trusted network. From a terminal:

```sh
curl -X POST -H 'x-playground: 1' "$URL/api/actions/delete-all"
curl -X POST -H 'x-playground: 1' -H 'content-type: application/json' -d '{"pod":"rations-p0-1"}' "$URL/api/actions/delete-pod"
```

The routes under `/api/data` can choose `acks` (`none`, `leader` or `all`) for each write, so the
platform test and some of the [scenarios](#scenarios) use them. They write a collection of their own, `load`, that no
page shows. Its name is taken: no index can be called `load` while it exists.

| Route | Does |
|---|---|
| `POST /api/data/seed` | creates `load` and writes `count` records `p-0`, `p-1`, ... |
| `POST /api/data/churn` | changes a share of these records, adds and deletes some |
| `POST /api/data/query` | a filter, sort and group query on `load`, or on the index or collection that `collection` names |
| `GET`, `PUT`, `DELETE /api/data/records/{*key}` | one record of `load`, or of `?collection=` |
| `GET /api/data/jobs/{id}` | the progress of a job |

```sh
curl -X POST -H 'content-type: application/json' -d '{"count":50000,"acks":"all"}' "$URL/api/data/seed"
curl -X POST -H 'content-type: application/json' -d '{"add":1000,"update_share":0.1,"delete":0,"acks":"all"}' "$URL/api/data/churn"
```

### The dataset and lab API

The pages Datasets, Documents, Search, Aggregate and Suggestions call these routes. They follow the header rules above. Bodies and answers are JSON; an error is
`{"error": "<Code>: <text>"}`. The body and answer of each route are in the docs of the `lab` module
(`crates/rations-playground/src/lab/`), those of `/api/datasets` in the `dataset` module next to it.

| Route | Does (typed call) |
|---|---|
| `GET /api/lab/indexes` | the index names (`ListIndexes`) |
| `GET /api/lab/indexes/{name}` | one definition and its document count (`GetIndex`) |
| `POST /api/lab/indexes` | creates an index (`CreateIndex`) |
| `POST /api/lab/indexes/{name}/fields` | adds fields (`AlterIndex`) |
| `DELETE /api/lab/indexes/{name}` | drops an index (`DropIndex`) |
| `GET /api/lab/indexes/{name}/synonyms` | the synonym groups of an index (`SynonymGroups`) |
| `PUT /api/lab/indexes/{name}/synonyms/{group}` | sets a whole group to `words` (`SetSynonymGroup`) |
| `DELETE /api/lab/indexes/{name}/synonyms/{group}` | deletes a group (`DeleteSynonymGroup`) |
| `POST /api/lab/aliases/{alias}` | adds an alias, or moves it with `replace` (`AddAlias`, `UpdateAlias`) |
| `DELETE /api/lab/aliases/{alias}` | deletes an alias (`DeleteAlias`) |
| `GET /api/lab/indexes/{name}/tags/{field}` | the distinct values of a tag field (`TagValues`) |
| `GET /api/datasets` | every dataset with its prefixes and indexes; `data_bytes` and `index_bytes` estimate the memory of each index and, summed, of the dataset (`null`: unknown) (`ListIndexes`, `GetIndex`) |
| `POST /api/datasets/preview-drop` | what a drop would remove, and the other datasets it touches; nothing written (`ListKeys`) |
| `POST /api/datasets/drop` | drops the indexes of a dataset and deletes its keys (`DropIndex`, `ListKeys`, `DeleteKeys`) |
| `GET /api/datasets/examples` | the ready schemas, each as a body for `POST /api/lab/indexes` |
| `POST /api/datasets/generate/preview` | the first five sample rows for an index (`index`), or for the `fields` and the `language` of one that is not made yet; nothing written (`GetIndex`) |
| `POST /api/datasets/generate/load` | writes sample rows after those there are (`GetIndex`, `ListKeys`, `HashSetMany`) |
| `POST /api/datasets/generate/churn` | changes, adds and deletes rows with numbered keys (`GetIndex`, `ListKeys`, `HashSetMany`, `DeleteKeys`) |
| `POST /api/datasets/import/preview` | reads a CSV or JSON text: its first rows, its errors and suggested fields; nothing written (no call) |
| `POST /api/datasets/import/check` | which rows of a load would change a document that exists; nothing written (`KeyExists`) |
| `POST /api/datasets/import/load` | writes the rows of such a text, many per call (`HashSetMany`) |
| `POST /api/lab/analyze` | the terms an analyzer makes of a text (`Analyze`) |
| `POST /api/lab/search` | a full-text search with its options, on an `index` or by `key_prefix` (`Search`) |
| `POST /api/lab/aggregate` | an aggregation pipeline, by `index` or `key_prefix` too, with the rows after each step on request (`Aggregate`) |
| `POST /api/lab/cursors` | opens an aggregation cursor and answers its first batch (`AggregateCursor`) |
| `POST /api/lab/cursors/read` | the next batch of a cursor (`CursorRead`) |
| `DELETE /api/lab/cursors/{index}/{id}` | frees a cursor (`CursorDelete`) |
| `GET /api/lab/keys` | a page of the keys under a prefix, with their fields (`ListKeys`, `HashGetAll`) |
| `POST /api/lab/keys/exists` | counts the keys that exist (`KeyExists`) |
| `POST /api/lab/keys/delete` | deletes keys (`DeleteKeys`) |
| `GET /api/lab/documents/{*key}` | the fields of one hash (`HashGetAll`) |
| `PATCH /api/lab/documents/{*key}` | sets fields, the others stay (`HashSet`) |
| `PUT /api/lab/documents/{*key}` | replaces the fields (`HashSet`, `HashFieldNames`, `HashRemove`) |
| `DELETE /api/lab/documents/{*key}` | deletes one key (`DeleteKeys`) |
| `GET /api/lab/ttl/{*key}` | what is left of a key's time to live (`KeyTtl`) |
| `PUT /api/lab/ttl/{*key}` | lets a key expire (`ExpireKey`, `ExpireKeyAt`) |
| `DELETE /api/lab/ttl/{*key}` | removes the expiry of a key (`PersistKey`) |
| `POST /api/lab/fields/get` | one value (`HashGet`) |
| `POST /api/lab/fields/get-many` | the values of several fields (`HashGetMany`) |
| `POST /api/lab/fields/has` | whether a field exists (`HashHas`) |
| `POST /api/lab/fields/count` | the number of fields (`HashLen`) |
| `POST /api/lab/fields/names` | the field names (`HashFieldNames`) |
| `POST /api/lab/fields/values` | the field values (`HashFieldValues`) |
| `POST /api/lab/fields/length` | the bytes of a value (`HashFieldLen`) |
| `POST /api/lab/fields/random` | random fields (`HashRandomFields`) |
| `POST /api/lab/fields/matching` | the fields whose name matches a glob (`HashFieldsMatching`) |
| `POST /api/lab/fields/set-if-absent` | sets a field that is not there yet (`HashSetIfAbsent`) |
| `POST /api/lab/fields/remove` | removes fields (`HashRemove`) |
| `POST /api/lab/fields/increment` | adds to an integer field (`HashIncrement`) |
| `POST /api/lab/fields/increment-float` | adds to a float field (`HashIncrementFloat`) |
| `POST /api/lab/suggestions/add` | adds a string to a suggestion dictionary (`SuggestAdd`) |
| `POST /api/lab/suggestions/get` | the strings that start with a prefix (`SuggestGet`) |
| `POST /api/lab/suggestions/delete` | deletes a string (`SuggestDelete`) |
| `POST /api/lab/suggestions/len` | how many strings a dictionary has (`SuggestLen`) |
| `POST /api/lab/suggestions/fill` | adds the values of a tag field (`TagValues`, `SuggestAdd`) |

For example, create an index, import a CSV into it and search it. `URL` is the address of the playground
(`URL=http://127.0.0.1:8787` in local mode):

```sh
curl -X POST -H 'content-type: application/json' "$URL/api/lab/indexes" -d '{
  "name": "movies", "prefixes": ["movies:"],
  "fields": [
    {"name": "title", "type": "text"},
    {"name": "genre", "type": "tag"},
    {"name": "year", "type": "numeric", "sortable": true}
  ]}'
curl -X POST -H 'content-type: application/json' "$URL/api/datasets/import/load" -d '{
  "format": "csv", "prefix": "movies:", "id_column": "id",
  "text": "id,title,genre,year\n1,Alien,horror,1979\n2,Arrival,drama,2016\n"}'
curl -X POST -H 'content-type: application/json' "$URL/api/lab/search" -d '{"index": "movies", "query": "arrival"}'
```

To send a file, copy the line under **Request JSON** of an import preview.

## Scenarios

Hands-on failure experiments. Times are seconds after the button press, as read from the timeline (it
refreshes about every second), with chart defaults (lease 2 s, renew 0.5 s) on a laptop; yours will differ,
the shapes should not. First make a dataset with some rows on the Datasets page; "keep writing" below means
the **Write load** card on the same page as the buttons. `p0-0` means the pod `rations-p0-0`.

1. **Kill a replica.** **Delete pod** on a green box of partition 0. The box goes red, then amber, then green
   (about 2 s). Master, term and generation do not change; reads and writes continue. The replacement
   full-syncs.
2. **Kill the master (failover).** **Kill master** on partition 0. A brief red banner, then a replica that was
   in sync takes over: new LEADER badge, term + 1, generation + 1 with reason `failover`; the old pod returns
   as a replica. New master in about 2 s because a deleted pod hands the lease over on SIGTERM; a real crash
   (SIGKILL, out of memory, a lost node) would wait for the lease to run out, just under 3 s
   (`OPERATIONS.md`, "Failover"). **Crash (grace 0)** is just as fast: the kubelet still sends SIGTERM first.
   The playground cannot show a lease expiry.
3. **Kill the master while `acks=all` writes run.** The Write load card cannot choose `acks`, so
   seed `load` with `curl` ([above](#calling-the-api-with-curl)), save records in a loop, and press **Kill master**:

   ```sh
   for i in $(seq 1000); do curl -sS -X PUT -H 'content-type: application/json' \
     -d '{"fields":{"stock":'$i'},"acks":"all"}' "$URL/api/data/records/k-$i"; echo; done
   ```

   Writes to that partition fail with `UNAVAILABLE` or
   `NOT_ENOUGH_REPLICAS` for about the failover time and can be retried; every acknowledged write is still
   there afterwards. The other partition is unaffected.
4. **Kill all pods of one partition (restore).** **Kill all pods**. The partition goes dark; the pods come back
   empty; one takes the lease after the old one expired, restores (blue) from S3 and leads with generation + 1,
   reason `restore` (about 12 s with 65,000 records, measured with a lease of 10 s); the others full-sync. The last second of writes may be
   gone. The master's LSN is lower afterwards: a restored master numbers its log anew.
5. **Kill every pod.** **Delete every pod...** and confirm. As scenario 4 for every partition at once.
6. **Stop MinIO during writes, start it again.** Keep writing, **Stop** MinIO, wait, **Start**. Writes are not
   affected; each partition's S3 LSN freezes while the master's grows and the upload error counter rises; after
   the start the uploads catch up within seconds. Anything not yet uploaded is at risk until then.
7. **A partition with no eligible pod.** Add rows, stop writing, and wait until MinIO is ready, the S3 LSN matches
   the master's and all replicas are in sync. On a partition card click **Simulate an isolated master**: the
   playground pauses replication on the replicas while the master keeps renewing, and once every replica is
   ineligible stops the master renewing. Watch the card count down with *Recovers from S3 by itself in about
   40s*; after `orphanRestoreMs` (60 s) a replica restores, the generation rises by one with reason
   `restore`, and the Datasets page (**Refresh**) shows as many documents as before. The control exists only on
   servers the playground
   deployment starts with `RATIONS_PLAYGROUND_ISOLATION=1`; each pause ends on a term change or after three
   minutes. Preparing the replicas takes about 10 s and the request fails if it takes over 40 s.
8. **Read from a replica right after a write.** Seed `load` as in scenario 3, save a key with acks
   `leader`, and read it at once from a replica:

   ```sh
   curl -sS -X PUT -H 'content-type: application/json' -d '{"fields":{"stock":1},"acks":"leader"}' "$URL/api/data/records/new-1"
   curl -sS "$URL/api/data/records/new-1?read_preference=replica_ok"
   ```

   Replicas apply the log a moment after the master, so now and then
   (a few in 300 in one run) the read misses it and succeeds a few milliseconds later. With acks `all` it
   never does.
9. **The loss window.** Keep adding rows (acks `leader`, the default), then **Delete every pod** with **Crash (grace
   0)** ticked (with every pod gone at once no lease can be handed over, so this case is a true loss). After
   the restore, open the last keys written with **Open a record** on the Search page: the last second or so of
   acknowledged writes can be missing;
   everything older is back. The cluster is a cache, not a database.

### Sizing

Pods keep everything in memory. With `POD_MEMORY=1Gi` seeds up to 200,000 records (100,000 per partition)
restore and re-sync fine. For more than about 250,000 records per partition set `POD_MEMORY=2Gi` and
`MEMORY_MB` for the node; `OPERATIONS.md` ("Sizing") has the rule. The forms do not enforce a limit,
and the six 1 GiB pod limits add up to the default node's 6 GB on purpose: pods rarely use their limit.

## Troubleshooting

- **A page that does not load or says "no connection":** `deploy/playground/status.sh` for the pods and the
  URL. On macOS and Windows with the docker driver `minikube service --url` keeps a tunnel open in the
  terminal; use the printed address while it runs, or
  `kubectl -n rations-playground port-forward svc/playground 8080:8080`.
- **Pods stay `Pending`:** the node is out of memory or CPU: raise `MEMORY_MB` and `CPUS`, or lower
  `PARTITIONS`, `REPLICAS` or `POD_MEMORY`, then `DELETE_CLUSTER=1 deploy/playground/down.sh` and start again.
- **`ErrImageNeverPull` or `ImagePullBackOff`:** the images were not loaded into the node. Run `up.sh` again
  (without `SKIP_BUILD=1` the first time).
- **The image build fails to download crates behind a TLS-intercepting proxy:** set `BUILD_CA_FILE` to the
  proxy's CA bundle.
- **No pod starts and the node logs show `can't get final child's PID from pipe`:** Docker runs inside a
  restricted sandbox and runc cannot lower `oom_score_adj`. Start with `RESTRICTED_SANDBOX=1` (and, as root,
  `MINIKUBE_ARGS=--force`).
- **`429 Too Many Requests` while pulling images:** Docker Hub's rate limit; wait and run `up.sh` again.
- **`/api/data/churn` says there is no data yet:** call `/api/data/seed` first, also after a restart of the
  playground. **A query finds nothing:** load documents first
  (Datasets page).
- **A partition has no leader for a long time:** see "Failover" in `OPERATIONS.md`; a partition with no
  eligible pod restores after `orphanRestoreMs` (60 s).
- **Start over:** `DELETE_CLUSTER=1 deploy/playground/down.sh`.
