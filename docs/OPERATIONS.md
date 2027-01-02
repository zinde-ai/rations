# Operating a Rations cluster

How to deploy, configure, watch and recover `rations-server` on Kubernetes. What the cluster
guarantees is in [`SPEC.md`](SPEC.md) section 8; this is the practical side. Measured numbers are in
[`BENCHMARKS.md`](BENCHMARKS.md). Apps call the cluster through the clients in
[`CLIENTS.md`](CLIENTS.md).

- [What you are running](#what-you-are-running)
- [Install with Helm](#install-with-helm)
- [Scaling](#scaling)
- [Dictionaries for Japanese and Korean](#dictionaries-for-japanese-and-korean)
- [Helm values](#helm-values)
- [Server flags](#server-flags)
- [Controller flags](#controller-flags)
- [Acks and data loss](#acks-and-data-loss)
- [A cache, not a database: generations](#a-cache-not-a-database-generations)
- [Failover](#failover)
- [Local snapshots (persistent volumes)](#local-snapshots-persistent-volumes)
- [S3 sink (deprecated)](#s3-sink-deprecated)
- [ClusterStatus and what to watch](#clusterstatus-and-what-to-watch)
- [Metrics](#metrics)
- [Known limits](#known-limits)

## What you are running

An in-memory search cache served over gRPC. It is not a system of record: after a failure the client
checks what it needs and reloads it from its own source of truth. The server never returns a
half-applied record and tells the client that a failure happened (the generation number, below).

- **`P` partitions**, at most 5040. A key belongs to one of 5040 slots, `crc32(key) mod 5040`, and at
  first slot `s` lives in partition `s mod P`. `P` can grow while the cluster serves, by hand or by itself, but
  never shrink: a new partition gets about half of the slots of the fullest one (see [Scaling](#scaling)).
- **The slot table** (which partition holds each slot, and the addresses of every partition's pods) is
  the ConfigMap `<release>-slots`. The first pod writes it and all pods follow it; a pod starts to serve
  only once it has read it, and keeps the last one it read while the Kubernetes API is away.
- **`R` pods per partition** (a StatefulSet each): one master and `R - 1` replicas, each holding the
  partition's whole data in memory.
- **Any pod answers any request.** A pod forwards a write to the owning partition's master and fans a
  query out to every partition.
- **Reads go to the master** of a partition unless the call allows a replica (`REPLICA_OK`). More
  replicas spread search load only for such calls; they always add failover safety. While no master leads,
  a replica answers every read, which may then miss the last writes (see [Failover](#failover)).
- **The master of each partition is elected with a Kubernetes `Lease`** named `<release>-p<n>-leader`.
- **Recovery** comes from replicas, and, with `persistence.enabled`, from local snapshots on a volume
  per pod. The S3 sink is deprecated.

The images of the server and of the playground hold the license notices of what is compiled into them, in
`/usr/share/doc/rations/THIRD-PARTY-NOTICES.txt`, and the license texts of Rations itself beside it, in
`LICENSE-MIT` and `LICENSE-APACHE`.

The API is gRPC on port 50051, plain text (no TLS, no authentication: restrict access with network
policies). The service definition is
[`crates/rations-proto/proto/rations/v1/rations.proto`](../crates/rations-proto/proto/rations/v1/rations.proto);
the status code of each error is listed at its top. The message size limit is gRPC's default 4 MiB
for clients. Pods accept replies of up to 1 GiB and requests of up to 9 MiB from each other.

## Install with Helm

### Requirements

- Kubernetes 1.24 or later (the probes are native gRPC probes) and Helm 3.
- An image of the server in a registry your cluster can pull from. None is published; build one
  from the repository root and push it:

  ```sh
  docker build -t registry.example.com/rations-server:0.1.0 .
  docker push registry.example.com/rations-server:0.1.0
  ```

  It is a multi-stage build ending in `gcr.io/distroless/cc-debian12:nonroot` (no shell, uid 65532).
- For the deprecated S3 sink only: a bucket and credentials (see [S3 sink](#s3-sink-deprecated)).

### Install

```sh
kubectl create namespace rations
helm install rations deploy/helm/rations --namespace rations \
  --set image.repository=registry.example.com/rations-server --set image.tag=0.1.0 \
  --set partitions=4 --set replicas=3 \
  --set persistence.enabled=true --set persistence.size=20Gi \
  --set resources.requests.memory=8Gi --set resources.limits.memory=8Gi
```

The release name matters: objects are named from it (`<release>-p<n>` for a partition's StatefulSet
and headless Service, `<release>` for the client Service, `<release>-headless` for the headless
client Service). Choose it once. `fullnameOverride` replaces the release name in all of these.

Per release the chart creates `P` StatefulSets with headless Services, a client Service (ClusterIP), a
headless client Service (ready pods only), a ConfigMap with the partitions and their pods
(`<release>-layout`), a ServiceAccount, and a namespaced Role and RoleBinding (see
[Rights of the pods](#rights-of-the-pods)). With `autoGrow.enabled` there is a controller as well (see
[Let the cluster grow by itself](#let-the-cluster-grow-by-itself)). Pods start in parallel and are **ready** when
they can take traffic: a master once it has restored, a replica once it is in sync.

**Node drains.** With two or more replicas the chart also creates a PodDisruptionBudget per partition, `<release>-p<n>`.
A node drain then evicts one pod of a partition at a time, and the next one only when the replacement is in sync, so
the partition keeps its data even if all its pods sit on the drained node. Note:

- The drain waits for the replacements, so it takes longer with large partitions. If a replacement finds no node, the
  drain waits until it does.
- The drain also waits while any pod of the partition stays not ready for another reason, such as a crash loop or a
  replica that never gets in sync. A node with a healthy pod of that partition then cannot be drained until the
  pod that is not ready is fixed.
- **With `replicas: 1` there is no budget**, because it would block every drain. A drain then takes the partition down,
  and its data is gone too without `persistence.enabled` or the S3 sink.
- A budget does not help when a node fails without a drain. Spread the pods over nodes for that (`affinity`,
  `topologySpreadConstraints`).
- Kubernetes refuses to evict a pod that two budgets match, so do not add one of your own for these pods.

**NetworkPolicy.** With `networkPolicy.enabled` only the pods of the release, the controller of the release (with
`autoGrow`) and the clients in `networkPolicy.allowFrom` may connect to the gRPC port of the data pods. While
the list is empty, no client outside the release can connect. The port of `metrics.scrapePort` is open only to the peers
in `networkPolicy.allowMetricsFrom`, who do not get the gRPC port by it; while that list is empty it is closed. Each
entry is a peer as in a Kubernetes NetworkPolicy:

```yaml
networkPolicy:
  enabled: true
  allowFrom:
    - podSelector: {matchLabels: {app: shop}}          # pods in the namespace of the release
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: jobs}}
    - ipBlock: {cidr: 192.0.2.0/28}                    # addresses outside the cluster
  allowMetricsFrom:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
      podSelector: {matchLabels: {app.kubernetes.io/name: prometheus}}
```

Keep the range of an `ipBlock` narrow. It must not cover the addresses of the pods, because that could let every pod
connect.

It works only with a network plugin that enforces such policies; with another one it is ignored without an error. It
does not limit what the pods call: the Kubernetes API, DNS, S3 and the receiver of the metrics.

### Check it

```sh
kubectl -n rations rollout status statefulset/rations-p0     # repeat for every partition
kubectl -n rations port-forward svc/rations 50051:50051 &
grpcurl -plaintext -import-path crates/rations-proto/proto -proto rations/v1/rations.proto \
  -d '{}' localhost:50051 rations.v1.Admin/ClusterStatus
```

Every partition should show a `master`, `replicas` with `inSync: true`, and `generation: 1`.
`make helm-test` renders and checks the chart; with `KUBE_CONTEXT` and `IMAGE` set it also adds partitions
on that cluster, by hand and by itself. `make grow-test`, with the same two, lets a cluster grow from 2 to 5 partitions
while it is written to and pods die, and prints the times. `make e2e` runs the whole story (load, kill a master, kill every pod, check the data) on
a local `kind` cluster. `make failover-test` measures, on a `kind` cluster of its own, how long writes and reads fail
when the master is killed, deleted, its node drained or its node frozen. `make drain-test` drains the nodes of another one in turn and
checks that no partition loses its data, and that the NetworkPolicy lets only the named clients in.

### Rights of the pods

The Role gives the pods, in the release's namespace only:

- `get`, `create`, `update` and `patch` on `leases`, to elect the masters;
- `get`, `watch` and `update` on one ConfigMap, `<release>-slots`, the slot table;
- `create` on `configmaps`. Kubernetes cannot limit `create` to the name of one object, so the pods may
  create **any** ConfigMap in the namespace. They cannot read or change one other than the slot table.

With `rbac.create: false`, give the ServiceAccount these rights before you install or upgrade: a pod that
may not read or create the slot table does not start to serve, and its log says why.

### Rights of the controller

With `autoGrow.enabled` the controller has an account and a Role of its own, in the release's namespace only:

- `create` on `statefulsets`, `services` and `configmaps`. Kubernetes cannot limit `create` to names, and **who may
  create a StatefulSet may run any pod in the namespace**, with any account and Secret of it. The data pods do not
  get this right;
- `get` and `patch` on the StatefulSets and Services `<release>-p<n>`, for `n` from `partitions` to
  `autoGrow.maxPartitions` - 1;
- `get` on the ConfigMaps `<release>-layout`, `<release>-slots`, `<release>-partition-template` and
  `<release>-layout-added`, and `update` on the last one.

It may delete nothing. Only the Job of the uninstall may, whose account and Role exist only while it runs:

- `get` on the ConfigMap `<release>-layout` and on the StatefulSet `<release>-p0`;
- `get` and `delete` on the ConfigMap `<release>-layout-added`;
- `get` and `delete` on the StatefulSets and Services `<release>-p<n>`, for `n` from 1 to `autoGrow.maxPartitions` - 1,
  or to the live number if that is higher.

With `rbac.create: false`, give these rights to the accounts `<release>-controller` (or `autoGrow.serviceAccountName`)
and `<release>-remove-added` yourself. With `serviceAccount.create: false` both use the account that
`autoGrow.serviceAccountName` names. If a right is missing, the log of the controller or the Job names it.

### Connect an app

An app uses a client library (`CLIENTS.md`). Give it the name of the **headless client Service**,
which resolves to every ready pod of every partition:

```text
dns:///rations-headless.rations.svc:50051      # Go: <release>-headless.<namespace>.svc:<port>
["rations-headless.rations.svc:50051"]          # Rust: the endpoints list
```

The client Service `<release>` is a ClusterIP: Kubernetes balances its connections, not calls, so a
client connected through it keeps talking to one pod. Use it for one connection such as `grpcurl`.
The headless client Service leaves out pods that are not ready. The per-partition headless Services
(`<release>-p<n>`) list every pod, because pods must reach a restoring master; clients should not use
them.

### Upgrade and uninstall

- `helm upgrade` rolls each StatefulSet one pod at a time and waits for readiness. A pod that
  starts is ready only when in sync, so an upgrade never takes a partition down while a replica catches up.
  Use a call that the new version adds only when the upgrade is done: a pod of the old version answers
  it with an error. Wait with new fields of a request too, such as the `field_filters` of a search: a
  pod of the old version does not see them and answers as if they were not there.
  Without `persistence.enabled` a restarted pod has no data and does a **full sync** from its master,
  which takes time in proportion to the partition's size. Restarting a master costs a failover; on
  SIGTERM the master hands the lease over, so writes to that partition pause for at most about 2 s of
  drain plus one renew interval.
- **Set the `priority` of an index only once every pod runs a version that knows it.** A pod of an older version
  cannot read a definition with a priority: it refuses the create, and a replica that receives one can read
  none of its indexes. The same goes for a rollback: drop the indexes with a priority first. Indexes without
  one are stored as before, and can be created during the upgrade.
- **Set synonym groups only once every pod runs a version that knows them.** The same holds as for a priority: a
  replica of an older version that receives one can read none of its indexes. Delete the groups before a rollback
  to such a version.
- **Create an index with a `language` other than `english` only once every pod runs a version that has the option.**
  A pod of an older version refuses its definition as damaged, so it cannot read that index. Drop such an index
  before a rollback to such a version.
- **Use `should` and `~` in a search only once every pod runs a version that knows them.** A pod of an older version
  ignores the field `should` without an error, so the order lacks its words, and `should` alone finds nothing. It
  refuses a `~` in a query string.
- **Create an index with the analyzer `chinese`, `japanese` or `korean`, or add such a field to one, only once
  every pod runs a version that has it.** A pod that says the analyzer "is not in this build" does not take
  the index: a replica is not ready, a pod with a local snapshot of it does not start, and a master that
  restores from S3 stays `restoring`. Each names the index and the analyzer in its log, the master also in
  `restoreNote`. A split to such a pod stays at copying the slots, and the partition that has them keeps them.
  Nothing is lost: run a version that has it. A version from before the analyzer existed only calls the data
  damaged, so drop such indexes before a rollback to one. The same holds for a pod that lacks the dictionary
  of `japanese` or `korean`: add [the dictionaries](#dictionaries-for-japanese-and-korean) to every pod first.
- **Do not alter an index during a rolling update from a version that does not undo an unfinished `AlterIndex`, or to
  one.** An alter that ends is right on the pods of both versions. If the master dies during it, records of the index
  can be lost, whether the master or the pod that takes over is of that version. No order of the pods avoids that.
- **During a rolling update the pods may cut a Chinese, Japanese or Korean text differently**, if the new
  version, or the volume it mounts, has another dictionary: the same search may then find other documents on
  another pod. It ends with the update, as each pod builds its indexes anew when it starts. Every pod logs
  what it has at the start: `kubectl -n <ns> logs <pod> | grep 'uses the dictionary'` shows
  `the analyzer chinese uses the dictionary of jieba-rs 0.12.1`.
- **During the rolling update from a version whose `english` and `standard` keep `?`, quotation marks, dashes and
  no-break spaces inside words**, the pods answer differently: `shoes` finds a text with `shoes?` or `“shoes”`
  on a new pod and not on an old one, and a query with such a mark (`“shoes”`) matches other records. The same
  holds for a field without a named analyzer and for custom analyzers with the tokenizer `standard`, `ngram` or
  `edge_ngram`. It ends with the last pod, as each pod builds its indexes anew when it starts; nothing has to be
  written again.
- **During a rolling update that adds accent folding**, `english` and `standard` searches can return
  partial matches. For example, a partition on the new version finds `café` for `cafe`, while a
  partition on the old version can miss it. Each pod rebuilds its indexes when it loads the data.
  Wait until every pod supports `fold_accents` before using it in a custom analyzer. Earlier
  versions reject snapshots and write log entries with that filter. Drop indexes that define it
  before rolling back and use snapshots and logs that the earlier version can read.
- **During the rolling update from a version that does not enforce the time limit of a query**, a pod of that version
  runs its part of a query to the end. The client still gets `DEADLINE_EXCEEDED` at the limit if it asked a new pod. An old pod
  that is asked enforces no `timeout_ms`.
- **During the rolling update from a version that cuts a whole word into grams**, the pods answer differently
  for words over 256 characters on `ngram` and `edge_ngram` fields: a new pod looks only at the first 256
  characters of such a word, in the records and in the search. It ends with the last pod, as each pod builds its
  indexes anew when it starts; nothing has to be written again.
- **From a version without slots, keep `partitions` as it is** in the first `helm upgrade`, and do not
  raise it before `kubectl -n <ns> get configmap <release>-slots` finds the slot table. The first pod of
  the new version places the slots by the `partitions` it finds; with another number than the one that
  placed the data, keys belong to other partitions than those that hold them. The pods then refuse the
  data and the rollout halts, as described next.
  **A number that divides the old one is not detected** (4 to 2, 6 to 3, any to 1): the partitions that
  remain hold only keys of their own, so the cluster starts healthy without the keys of the removed
  ones. Check `partitions` before the upgrade and compare record counts after it.
- **If `partitions` was raised in that first upgrade**, the way back is:
  1. Stop all writes. The added partition has no data to refuse, so its pods become ready, and the client
     Services send them calls, which they route by the new table. Records they keep themselves are lost
     with these pods. Others they send to an old master that does not own the key, which stores them.
  2. `helm rollback`, then, once every pod runs the old version,
     `kubectl -n <ns> delete configmap <release>-slots`.
  3. Write again what was written since the upgrade began, from its source, and resume writes.
  4. Upgrade with `partitions` unchanged.

  One key that an old master stored for another partition is enough for the new version to refuse all
  data of that partition in step 4. Its message names one such key and the partition that holds it. Roll
  back again and, while the old version runs, delete the key on the master of **that partition**
  (`ClusterStatus` names the pod). A normal call goes to the key's owner instead; the
  `x-rations-forwarded` header makes a pod of the old version delete its own copy (one of the new
  version refuses a key of another partition):

  ```sh
  kubectl -n <ns> port-forward pod/<master> 50051:50051 &
  grpcurl -plaintext -import-path crates/rations-proto/proto -proto rations/v1/rations.proto \
    -H 'x-rations-forwarded: 1' -d '{"collection": "<collection>", "key": "<key>"}' \
    localhost:50051 rations.v1.Data/Delete
  ```

  The message does not name the collection: try each one until the reply says `deleted`. Then upgrade
  again; the next message names the next key, if there is one. With many such keys, load the data into a
  new cluster from its source instead.
- **From a version without slots**, when `partitions` does not divide 5040 (11 or 13, for example; 1 to
  10, 12, 14, 15 and 16 do): keys have moved to other partitions, so a pod refuses the old data. With old
  local snapshots it stops at start, a replica takes no such keys from an old master and stays
  not ready, and a master that finds them in S3 stays `restoring`: it serves nothing and leaves the
  store as it is. Each says why in its log or in `restoreNote`. The rollout therefore halts at the first
  upgraded pod of each partition while the old pods keep serving (with one pod per partition there is
  none, so that partition is down until the rollback); `helm rollback` is the way back.
  To use the new version, install a new cluster and load the data from its source.
- **Delete PodDisruptionBudgets of your own for the data pods before you upgrade** from a version whose chart made none,
  or set `podDisruptionBudget.enabled=false`. The chart makes them by default, also with `--reuse-values`, and
  Kubernetes refuses to evict a pod that two budgets match, so a drain would not end.
- **Turning the budgets or the NetworkPolicy on or off** restarts no pod. Name the clients in `networkPolicy.allowFrom`
  in the same upgrade that turns the policy on, and with `metrics.scrapePort` the Prometheus in
  `networkPolicy.allowMetricsFrom`.
- **Changing `replicas`** restarts no running pod. New pods add themselves to the slot table when they
  start. After scaling down, the removed pods stay in it until some pod restarts: until then calls that
  try one skip it.
- **Raising `partitions`** adds partitions while the cluster serves: see [Add a partition](#add-a-partition).
- **After a split, do not go back to a version that knows no splits**, nor while one is under way: its pods
  would answer with records that have moved, and drop from the slot table that they have.
- **With `s3.bucket`, do not go back to a version that knows splits but does not save the slot table in the
  store while a split is unfinished, and add no partitions after going back**: a master of that version
  splits, or deletes the moved records, at once and leaves the older table in the store, and a restore from
  it misses the moved keys without a message or refuses the data. Go back only when all of this holds:
  - no partition waits for slots: each number from 0 to `partitions` - 1 is among the `slots` of the
    ConfigMap `<release>-slots`;
  - `split` is gone from `ClusterStatus` and from that ConfigMap;
  - if there is an object under `<prefix>/<cluster>/slots/`, the one with the highest number has the same
    `slots` line as the ConfigMap. (A first upgrade that is rolled back halfway may have none.)

  If you must go back earlier, or add partitions afterwards, delete the objects under
  `<prefix>/<cluster>/slots/` once no pod of the newer version runs. The store then counts as
  one [without a saved slot table](#s3-sink-deprecated) until all pods run a version that saves it again.
- **Never lower `partitions`**, also not by a `helm rollback` to a revision from before it was raised. The
  chart cannot refuse it; the notes that `helm upgrade` prints warn. The pods of the removed partition go,
  **with the keys it holds**, but it stays in the slot table. Calls that need it, searches and
  `ClusterStatus` among them, fail with `UNAVAILABLE` for the whole cluster and name the partition, and no
  split begins. The way back is to raise `partitions` to the earlier number again; without
  `persistence.enabled` the keys are lost all the same.
- **Without volumes, wait until all pods are ready before the next `helm upgrade`**, with `--wait` or `kubectl rollout
  status`. Kubernetes stops the highest pod of each StatefulSet at once for a new change. If the pods still restart for
  the change before, that may be the only pod that has the keys, and they are lost. The controller of `autoGrow` waits by itself for the partitions that it added (below); Helm does not for its own.
- **With `autoGrow` the controller brings an upgrade to the partitions that it added**: the image, the memory limit,
  `replicas` and all else, usually within seconds, also after `helm rollback` and `helm template | kubectl apply`. What was
  changed on them by hand in the same fields is overwritten at the next change of the template, not before. Pods
  restart one at a time per partition, as those of the chart do.
  - **`helm upgrade --wait` and its success do not cover these partitions.** Wait for them with the value that
    you changed, here the memory limit, and then for the pods:

    ```sh
    all=app.kubernetes.io/instance=<release>,app.kubernetes.io/name=rations
    kubectl -n <ns> wait statefulset -l $all --timeout=5m \
      --for=jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}'=2Gi
    kubectl -n <ns> rollout status statefulset -l $all --timeout=10m
    ```
  - **A change that Kubernetes refuses is only in the log of the controller**, once, as `cannot change the StatefulSet
    <release>-p<n>: ...`. The controller goes on with the other partitions and tries this one again at every look.
  - **A change waits while it could stop the only pod that has the keys**: with two or more replicas the controller
    changes a StatefulSet only when a pod that stays is up to date by `ClusterStatus`, or when no pod of it has been
    ready for 60 s. The log says so once (`cannot change the StatefulSet <release>-p<n> yet: ...`), and it is tried again at every
    look. If the other pods never get ready, it waits for good: help them to start, or, if the keys may go, delete the
    StatefulSet, and the controller makes it again. With `replicas: 1`, before or after the change, the keys do not
    outlast a restart. So never go down to one replica and change something else in the same upgrade.
  - **Raising `partitions` to a number that the controller has reached hands these partitions to Helm.** Their pods restart
    once, one at a time, because they then read the layout of the chart; the notes of `helm upgrade` name the
    partitions. **With `replicas: 1` and neither `persistence.enabled` nor `s3.bucket` their keys are then gone.** You
    need not do this while `autoGrow` is on. Wait until all pods are ready first.
  - **Remove settings in an upgrade of their own, before the handover**, and wait until it has reached the added
    partitions. What the upgrade that raises `partitions` removes from the values (`extraEnv`, `nodeSelector`,
    `podAnnotations`) stays in the partitions that it hands over: Helm does not know that it was there.
  - **If the upgrade with the handover fails** and the next one has the old `partitions` again, the controller looks after
    these partitions again. Fields that only the failed upgrade added may stay, because they are Helm's.
  - **A `helm rollback` to a revision from before such a handover removes these partitions with their keys**, as
    lowering `partitions` does.
  - **When you turn `autoGrow` off, raise `partitions` to the live number in the same upgrade.** Otherwise the added
    partitions run on, but no upgrade reaches them; the notes of `helm upgrade` say so. They keep their number of pods
    too, whatever `replicas` says.
- **If you render the chart and apply it yourself, use `helm template --no-hooks`.** Without it the
  [Job of the uninstall](#what-the-uninstall-removes) is applied too. It deletes nothing while the cluster runs, but it
  does not belong there: its account may delete the added partitions, and stays.
- **Without the ConfigMap `<release>-layout`** (deleted by hand, for example) no partition is deleted, but the
  controller adds nothing, and a pod that restarts, also one of an added partition, does not start until `helm upgrade`, or
  a sync, has made the ConfigMap again.
- `helm uninstall` removes pods and Services, those of [added partitions](#what-the-uninstall-removes) too, not what the pods create (the `Lease` objects and the
  ConfigMap with the slot table) and not the volumes. To start cold under the same release name, or with
  another number of `partitions`, delete them once the pods are gone:
  `kubectl -n <ns> delete configmap <release>-slots` and
  `kubectl -n <ns> delete lease <release>-p0-leader <release>-p1-leader ...`.
  With `s3.bucket` the new cluster starts from the slot table and the data in the store: with another number
  of `partitions` it refuses to start. To start cold, or with another number, also use another `s3.prefix`
  or `s3.clusterName`.
  **After a split, never delete `<release>-slots` if only the volumes are to be used again**, or a store
  without a saved slot table (see "Restore into a new cluster" in [the S3 section](#s3-sink-deprecated)):
  it is then the only record of where the keys are, and no number of `partitions` replaces it.
  To use the volumes again, install under the same name with every partition that this table lists: set
  `partitions` to [their number](#s3-sink-deprecated), or turn `autoGrow` on with a maximum that is not below it,
  and the controller makes the missing ones again. Until they are back, calls that need them fail.
  Never delete or edit `<release>-slots` while the cluster runs: a pod that starts would write a first
  table again, and the pods that run would not take it.

### What the uninstall removes

Helm does not know the partitions that the controller added. With `autoGrow.enabled`, or if there are any at the last
upgrade, `helm uninstall` ends with a Job, `<release>-remove-<hash>`, that deletes their StatefulSets and Services and
the ConfigMap `<release>-layout-added`. It takes at least 10 s, because it waits for a last write of the controller. **The
volumes stay**, as those of the chart's partitions do, and so do the `Lease` objects and the slot table.

The Job deletes nothing while `<release>-layout` or the StatefulSet `<release>-p0` exists, so it does no harm if
`helm template | kubectl apply` starts it on a running cluster. It also leaves an object whose labels
`app.kubernetes.io/instance` and `rations.io/partition` do not name this release and the partition, and its log says so.

**The added partitions run on, with their keys, when the Job did not run or failed**: after `helm uninstall --no-hooks`, if
its image cannot be pulled, if the release was rolled back to a revision from before `autoGrow`, or if `autoGrow` was
turned off by a tool that renders the chart without access to the cluster, as Argo CD does. Then:

```sh
kubectl -n <ns> get configmap <release>-layout-added -o jsonpath='{.data.partitions}'   # N, the live number
kubectl -n <ns> delete statefulset,service <release>-p1 <release>-p2 ...                # up to N - 1
kubectl -n <ns> delete configmap <release>-layout-added
# What a failed Job left; its log says why it failed. Kubernetes deletes the Job itself after a day.
job=app.kubernetes.io/instance=<release>,app.kubernetes.io/component=remove-added
kubectl -n <ns> logs -l $job
kubectl -n <ns> delete job,role,rolebinding,serviceaccount -l $job
```

Delete these before you install under the same name again: a new controller makes every partition again that
`<release>-layout-added` counts or `<release>-slots` lists.

## Scaling

More `partitions` make room for more data; more `replicas` make a partition safer, and spread searches only
for calls that allow a replica.

| You want to | Read |
|---|---|
| Choose the memory and the number of partitions | [Sizing](#sizing) |
| Know when a partition fills up, and what to do then | [When a partition is full](#when-a-partition-is-full), [Alerts](#alerts) |
| Add a partition by hand | [Add a partition](#add-a-partition) |
| Let the cluster add partitions | [Let the cluster grow by itself](#let-the-cluster-grow-by-itself) |
| Upgrade or uninstall a cluster that has grown | [Upgrade and uninstall](#upgrade-and-uninstall), [What the uninstall removes](#what-the-uninstall-removes) |

### Add a partition

Raise `partitions` while the cluster serves. No running pod is restarted and clients need no change. The
fullest partition is split: the new one gets half of its keys. With `autoGrow.enabled` leave `partitions` as it is:
[the controller adds them](#let-the-cluster-grow-by-itself).

```sh
helm upgrade rations deploy/helm/rations --namespace rations --reuse-values --set partitions=5   # was 4
```

1. **Do it early**: the numbers below say how long it takes. Until a split is over the old partition is as
   full as before, and a full one refuses new data meanwhile.
2. **Have room on the nodes** for `replicas` more pods with the same memory request. No split begins before
   all pods of the new partition are ready.
3. **Never edit `<release>-slots`, and never lower `partitions` again** (see
   [Upgrade and uninstall](#upgrade-and-uninstall)).
4. **Watch it.** `ClusterStatus` shows the `split` of the partition that gives keys away. It is over when
   that is gone and `kubectl -n <ns> get configmap <release>-slots -o yaml` shows no `split` and the new
   partition's number among the `slots`.

What happens meanwhile:

- **Reads go on**, and answers are the same as without a split. Writes to the keys that move, and changes of
  collections and indexes, wait for at most `--handover-pause-max-ms` (2 s). If the copy is not complete by
  then they go on, and the old partition tries again after 0.2 s, then after waits that grow to 30 s.
- **Several new partitions are filled one after the other**, each from the partition that is the fullest then.
  Partitions whose data differ by at most a tenth of the guard's threshold (19 MiB with a limit of 1 GiB,
  see [Sizing](#sizing)) count as equally full; of these the one with the most slots is split.
- **A split begins only while every pod of the cluster answers** and runs a version that knows splits, and
  with `s3.bucket` one that saves the slot table in the store. If none begins, the log of a master says what
  it waits for (`a new partition waits for slots: ...`). The master asks again after 0.5 s, then after waits
  that grow to 10 s.
- **A split that has begun waits for its new partition.** If those pods are gone for good, the split stays in
  the slot table and no other one begins until they, or empty ones with the same names, are back; there is
  no way to cancel it. The old partition keeps the keys and serves them meanwhile.
- **Changing the version and `partitions` in one `helm upgrade`** is fine if `<release>-slots` exists: the
  split waits for the rollout. **Not with `s3.bucket`, from a version that knows splits but does not save
  the slot table in the store**: a master of that version may split before it is upgraded, and until the
  rollout is over and the table is saved a new cluster cannot load the store. Upgrade first, and raise
  `partitions` once `<prefix>/<cluster>/slots/` has an object.
  With or without S3, upgrade first too if the old version knows splits but does not keep expired records in
  a new partition: when its master replaces an expired record by a merge of fields, the copy may merge into
  the old record and take over its expiry, and the new record is lost after the split.
- **With `s3.bucket`** the keys change partition only once the store has them under the new one. While S3 is
  away or too slow for the pause, the split waits (`the copy is not in the S3 store yet` in the log of the
  old partition's master), and the old partition keeps the moved records until the store has the new slot
  table.
- **The new partition keeps records that expire during the copy** until the keys have moved, with `s3.bucket`
  until the store has the new slot table too. So with many short-lived keys it needs more memory than they
  take in the old one. Then the first write to one of its shards may remove all the expired records kept in
  that shard at once; with very many of them, that write and the reads of the shard take longer once.
- **`GetIndex` counts records that moved at both partitions** in `data_bytes` and `index_bytes` until the old
  one has deleted them and freed their memory, so an index looks larger during a split. `num_docs` counts each once.

**How long it takes and what it needs**, measured on 2026-12-25 with three pods per partition and
records of 8 short fields, 4 of them indexed. All six server processes shared one machine with 4 CPUs, so
take the times as a rough guide. A record took about 430 to 630 bytes of memory here (the data divided by the
records), and takes about 800 in the table under [Sizing](#sizing), so the same memory holds more of them here:

| Memory limit | Records before | The keys moved after | The split was over after | The memory was freed after | Data of the old partition | Data of the new one |
|---|---:|---:|---:|---:|---:|---:|
| 1 GiB | 265,000 | 3 s | 4 s | 7 s | 158 to 84 MiB | 93 MiB |
| 1 GiB, closed by the guard | 301,000 | 3 s | 5 s | 8 s | 179 to 92 MiB | 98 MiB |
| 4 GiB | 2,030,000 | 29 s | 45 s | 64 s | 829 to 465 MiB | 474 MiB |

- **Time** is counted from when the split begins, usually within about 10 s after the last new pod is ready.
  Add what your cluster takes to start the pods.
- **The old partition frees the memory of the records that moved** by itself, without a restart, once the split
  is over: its data came down to 51% to 56% above. The next split waits for that.
- **The process memory follows later.** `memoryProcessBytes` of the old partition's pods first rose, by up to a
  third of what it was before, because a part of the data is there twice while it is copied. About 45 s after the
  split it was 178 to 184 MiB with 265,000 records (235 to 297 before) and 835 to 898 MiB with 2,030,000
  (922 to 1,136 before). No pod came above 35% of its limit.
- **Writes** to the moving keys waited for at most 1.5 s. Sometimes the first try to move the keys failed, and a
  later one worked. While the memory was freed no write took longer than 18 ms. No call failed.

### Let the cluster grow by itself

With `autoGrow.enabled` a controller pod, `<release>-controller`, adds a partition when one is nearly full: when its data
stays above 70% (`autoGrow.thresholdPercent`) of the [guard's threshold](#sizing) for 60 s (`autoGrow.forSeconds`). The
split above then fills it. Partitions are added one at a time, up to `autoGrow.maxPartitions`.

```sh
helm upgrade rations deploy/helm/rations --namespace rations --reuse-values \
  --set autoGrow.enabled=true --set autoGrow.maxPartitions=8
```

Before you turn it on:

- **Have room on the nodes for the maximum**: `autoGrow.maxPartitions x replicas` pods, each with the memory of its
  limit. Without it a new partition waits, see below.
- **Compare your write rate with [the times below](#how-long-growing-takes).** The room between 70% and 100% has to
  last until the split is over. If it does not, the partition refuses new data until then. Size the cluster for a big load
  before it, or lower `autoGrow.thresholdPercent`.

What it does:

- **One at a time.** The next partition is added when the one before has its keys and the memory of what moved is free.
  A partition that was full all that time then needs no new 60 s. The one that was split counts its 60 s anew if the split
  made room, also when freed memory that its threads keep (`memoryCachedBytes`) still holds it above 70% for some seconds.
- **At the maximum it adds nothing more.** Its log says `partition 1 is nearly full, but there are 5 partitions and the
  maximum is 5`. The cluster goes on, and a full partition [refuses new data](#when-a-partition-is-full). Raise
  `autoGrow.maxPartitions`.
- **When the new pods find no node** they stay `Pending`, the log says `waits for partition 2`, and no other partition is
  added. The cluster goes on as before, so a full partition refuses new data. Once there is room on a node the split
  begins by itself.
- **When they stay `Pending` because of a wrong value**, such as a request larger than any node, correct it with `helm
  upgrade`. The controller changes the StatefulSet once none of its pods has been ready for a minute; until then its log
  says `cannot change the StatefulSet <release>-p2 yet`. If Kubernetes keeps the old pods after that, delete the `Pending` ones.
- **When a split does not help**, because most of the data is one key or suggestion dictionary, growth stops for that
  partition and the log says so. More under [Known limits](#known-limits).
- **When a pod or the controller dies** it goes on: the controller starts again from `<release>-layout-added`, but
  counts the 60 s anew. It also does that when it could not read how full the partition is for more than half of them.

How to watch it:

```sh
kubectl -n <ns> logs -f deployment/<release>-controller                     # what it does, or why it waits
kubectl -n <ns> get configmap <release>-layout-added -o yaml                # partitions: how many there are to be
kubectl -n <ns> get pods -l app.kubernetes.io/name=rations -L rations.io/partition
```

- [`ClusterStatus`](#clusterstatus-and-what-to-watch) shows the `split`, the `slots` and `cleaning` of each partition.
- Of the [metrics](#metrics), `rations.partition.data.usage` against `rations.partition.data.limit` shows how full a
  partition is, `rations.partition.slots` each new partition, and `rations.split.active` a split under way.
- The log has one line for each new reason to wait, one for each object that the controller makes, changes or cannot
  change, and mostly one with what a new partition holds without any records. That one is missing if the split began
  before the controller had looked. Then, with a very small memory limit, data that is mostly one key can cost one
  partition more before growth stops.
- The [alert](#alerts) `RationsPartitionNearlyFull` also fires when the cluster grows by itself. If it stays for more than a few
  minutes, read the log of the controller. `RationsWritesRefused` means that the room was not enough.

What else to know:

- **Leave `partitions` as it is.** The live number is in the ConfigMap `<release>-layout-added`, which the controller
  keeps. Partitions below `partitions` are Helm's, and the controller never touches them.
- **Upgrades reach the added partitions too**, by the controller. What that means for `--wait`, for raising `partitions`
  and for a rollback is in [Upgrade and uninstall](#upgrade-and-uninstall).
- **Lowering `partitions` still loses keys**: Helm removes these partitions with the keys they hold. The controller makes them
  again, but empty, with only what their volumes have. `helm upgrade` prints a warning.
- **Never set `autoGrow.maxPartitions` below the live number**: the controller then has no right to look after the
  partitions above it, and adds nothing.
- **Before you turn `autoGrow` off** read [what happens to the added partitions](#upgrade-and-uninstall): they need a higher
  `partitions` in the same upgrade.
- **Two names can stand in the way.** A release called `<release>-p<n>` in the same namespace has a Service with the
  name of a partition: the controller does not touch it, cannot add that partition, and says so in its log. And
  Kubernetes starts no pods for a StatefulSet whose name has more than 52 characters, so the chart refuses a maximum
  whose last partition would have such a name.
- **A NetworkPolicy of yours must admit the controller** (`app.kubernetes.io/name: rations-controller`) to port 50051 of
  the data pods, and let it reach the Kubernetes API. The one of the chart (`networkPolicy.enabled`) admits it.
- **Added partitions have a PodDisruptionBudget too.** The chart makes those of all partitions up to
  `autoGrow.maxPartitions` in advance; one without pods does no harm. If you turn `autoGrow` off, only the partitions
  below `partitions` keep theirs.

#### How long growing takes

Measured on 2026-12-26 with `make grow-test`: a `kind` cluster of one node on a machine with 4 CPUs (Intel Xeon, 2.1 GHz)
and 15 GiB that also ran the client, two pods per partition, the image already on the node, and records without an
index, of 500 bytes, or 1,000 with a limit of 1 GiB. Two partitions filled together, so the second one had to wait for the
split of the first. The runs were `LIMIT_MI=256 RATE=100`, `LIMIT_MI=512 RATE=400` and `LIMIT_MI=1024 RATE=500 BYTES=1000`.

| Memory limit | | Partition added after | Pods ready after | Keys moved after | Memory free after | Data of the split partition |
|---|---|---:|---:|---:|---:|---:|
| 256 MiB | first | 62 s | 65 s | 65 s | 66 s | 37 to 31 MiB |
| 256 MiB | second | 64 s | 67 s | 67 s | 68 s | 38 to 33 MiB |
| 512 MiB | first | 55 s | 58 s | 57 s | 58 s | 77 to 58 MiB |
| 512 MiB | second | 69 s | 72 s | 73 s | 75 s | 82 to 70 MiB |
| 1 GiB | first | 60 s | 63 s | 66 s | 69 s | 156 to 97 MiB |
| 1 GiB | second | 72 s | 75 s | 76 s | 78 s | 159 to 104 MiB |

The time counts from when that partition was above 70%. Most of it is the 60 s of `autoGrow.forSeconds`. It can be a few
seconds less, because the controller looks every 5 s and does not see a short dip below 70% in between. Kubernetes asks a
pod only every 2 s whether it is ready, so the keys can move just before it says so. The second partition was added 5 to
10 s after the first one, and each further one that fills at the same time waits for the split before it. More data takes longer: see
the table under [Add a partition](#add-a-partition). Add what your cluster takes to pull the image and to start a node.

**The write rate that follows**: the room between 70% and 100% of the guard's threshold, divided by the longest wait. That is
the time from when the first of the two was above 70% until the memory of both is free, as if both had been above 70% at
that moment.

| Memory limit | Room | Longest wait | New data for each partition, at most | Records a second, about |
|---|---:|---:|---:|---:|
| 256 MiB | 14.4 MiB | 71 s | 207 KiB a second | 190 of 500 bytes |
| 512 MiB | 28.8 MiB | 75 s | 393 KiB a second | 430 of 500 bytes |
| 1 GiB | 57.6 MiB | 78 s | 755 KiB a second | 590 of 1,000 bytes |

- For the whole cluster multiply by the number of partitions, if the keys spread evenly. The more partitions fill together, the
  longer the last one waits.
- **Above that rate** the partitions refuse new data before the split is over. In the last step of each run all four
  partitions were filled as fast as the client could: 150,031 writes (256 MiB), 24,687 (512 MiB) and 670 (1 GiB) were refused
  before the new partition had its keys. The cluster still grew to its maximum.
- **While pods died** in that step (the controller, the master of the partition that was split and a pod of the new one) the keys had
  moved 6 to 15 s after the new partition was added, and the memory was free after 10 to 18 s. A write waited for up to 3.9 s
  for its answer. No acknowledged write (`acks: ALL`) was lost, and no other pod restarted.

### Sizing

The data is in memory, so memory is the limit that matters. A pod needs more than its data while it
restarts, sends a full sync or loads one, so **a master stops taking new data long before its memory
limit**: once its data takes more than 25% (`server.memoryGuardPercent`) of what the limit leaves beside
the log buffer.

`threshold = 25% x (memory limit - log buffer size)`, compared with `memoryUsedBytes - memoryLogBytes`

The memory limit is `resources.limits.memory`, which the server reads from its container. The log buffer
is `server.logBufferBytes`: by default 256 MiB, but at most a quarter of the limit. So size a pod from
the most data its partition will ever hold:

`resources.limits.memory = 4 x data + log buffer`

| Memory limit | Log buffer (default) | Takes new data up to | Records of 8 short fields, about |
|---|---|---|---|
| 1 GiB | 256 MiB | 192 MiB | 250,000 |
| 4 GiB | 256 MiB | 960 MiB | 1,250,000 |
| 8 GiB | 256 MiB | 1,984 MiB | 2,580,000 |

1. **Measure your own records**, because longer values and more indexes take more: load a sample into a
   one-partition cluster and divide `memoryUsedBytes - memoryLogBytes` of
   [`ClusterStatus`](#clusterstatus-and-what-to-watch) by the number of records.
2. **Divide the data over the partitions.** Keys spread by their hash, so partitions fill about evenly.
   A partition added later takes half of the keys of only one other: to keep all of them equal, double
   `partitions`. With [`autoGrow`](#let-the-cluster-grow-by-itself) the nodes need room for the maximum, and the
   partitions room for what is written while the cluster grows.
3. **Set `resources.requests.memory` to the limit**, so that the node really has that memory.

`AlterIndex` keeps the old and the new copy of the index in memory, on every pod of the partition, until it is
done. The rule above leaves room for that: with an index as large as the default threshold allows, a full log and a
limit of 256 MiB, the process memory of the master came to 75% of the limit. With a higher
`server.memoryGuardPercent` make sure that the largest index fits twice. The second copy counts as data, so
meanwhile the master may refuse new data and warn that it is nearly full. That ends by itself. An alter that takes longer
than the controller waits before it adds a partition can make `autoGrow` add one: alter a large index before the
partition is half full, or with `autoGrow` off.

The log counts on neither side of the comparison, because it fills with every write, deletes too, and is
not given back when records are deleted. So a full log never closes a partition, and deleting records
always opens it again. A log buffer as large as the limit leaves nothing, and turns the guard off with a
warning at start; so does a pod without a memory limit.

The log buffer size limits the memory the log takes, not the encoded bytes of its entries: each entry
counts with what the allocator and the list of entries add to it. Short entries, such as expiry changes
and deletes, take about 3 times their encoded bytes, so a buffer holds fewer of them than their size suggests.

A full sync goes one shard at a time: for each replica the master holds one encoded shard of one
collection, and a replica holds one that is still arriving beside what it has loaded. With 16 shards the
live bytes stay below the data plus 25% on both sides, with two full syncs at once. Fewer shards are
larger ones, and `server.shards` is twice the CPUs unless set: **set it to 8 or more for pods with a
CPU limit or a node below 4 CPUs**.

The default was measured with a full log, a restart and two full syncs at once. Apart from the long values
below, what decides it is long indexed text with 2 shards, which is what a server picks on 1 CPU, and a
limit of 256 MiB: the process memory came to 84% of the limit at most in 60 runs with a threshold of 25%,
passed it in 1 of 60 with 30% (102%), and came to 112% with 35%. With 8 shards, at limits of 256 MiB and
1 GiB, it stayed below 90% even with 35%, for records of 8 short fields, for hashes with an index and for
long indexed text.

**Long values without an index need more room in small pods.** With values of 100 kB and 8 shards the same
measurement came to 83% at 1 GiB, but at 256 MiB to 97% with a threshold of 25% and to the limit with 40%.
For such data and such a limit set `server.memoryGuardPercent` to 20 or less (80% at most, with 8 shards
too). The limit is then `5 x data + log buffer`.

**The log must hold what is written while one shard of a full sync is sent and loaded.** If it rolls over
meanwhile, the full sync starts again. A replica that never gets in sync under steady writes needs a larger
`server.logBufferBytes` or more shards, which are smaller. Neither helps a replica that applies writes more
slowly than its master takes them: it never catches up. The same holds for the copy that fills a
[new partition](#add-a-partition). While a replica or a new partition of an older version syncs, or a new partition
copies from an older version, the log must hold what is written during the whole full sync.

### When a partition is full

**Before it is full its master warns**, once its data takes more than 70% (`server.memoryWarnPercent`) of the
threshold above, that is 134 MiB with a limit of 1 GiB. Its log then has one line `partition 0 is nearly full: ...`
with the numbers and what to do, the [metric](#metrics) `rations.partition.nearly_full` is 1, and the
[alert](#alerts) `RationsPartitionNearlyFull` fires a minute later. Then
[raise `partitions`](#add-a-partition), or use one of the other ways below.

**With [`autoGrow.enabled`](#let-the-cluster-grow-by-itself) do not raise `partitions`**, though the log and the alert
say so: wait, the controller adds a partition. If its log says that it waits for a partition, look whether the pods of
that one find a node. If its log says that the maximum is reached, raise `autoGrow.maxPartitions`; if it says that the last split
did not help, one key or suggestion dictionary is too large to be split, and only more memory or less data helps.

- **It begins** when the data was above the level for 10 s, because a full sync takes up to 25% more memory for a short
  time, or at once when the partition refuses new data. **It ends** 5 points below the level (65%),
  but not while the partition refuses new data.
- **While memory is being freed**, as after a split or many deletes, the line says to wait for that. If the partition is
  still nearly full afterwards, one more line says what to do.
- **At full load speed it can come too late.** With 1 GiB and 24,000 records a second it takes about 3 s from 70% to
  100%, but the alert needs the 10 s, the next send of the metrics (15 s) and its minute. The warning is for data that
  grows over many minutes. Before a big load, [size the cluster](#sizing) first.

**When it is full**, calls that add data to the partition, an overwrite included, fail with `RESOURCE_EXHAUSTED` and a message
that names it, and `ClusterStatus` shows `writesRefused: true` for it. No index or collection can be
created or changed in the cluster meanwhile. Reads, deletes and expiry changes keep working, and the
other partitions take data as before. The partition takes data again by itself once its data is 5 points
below the threshold (20% with the default). To get there:

- **Delete data**, or let it expire. This needs no restart: the pods free the memory by themselves, within
  seconds for a small partition and in about 20 s for 1 GiB of data, once a fifth of the room is unused. Under a
  heavy load of batches it took up to 50 s.
  `memoryProcessBytes` falls later; only `memoryUsedBytes` counts.
- **Raise the memory limit**: `helm upgrade` with a higher `resources.limits.memory`, and the request
  with it. It applies to every partition and restarts the pods of each one at a time, all partitions at
  once (see [Upgrade and uninstall](#upgrade-and-uninstall)). With `replicas: 1` and neither
  `persistence.enabled` nor `s3.bucket` a restart loses the partition's data.
- **Add partitions** (with `autoGrow.enabled`: wait, or raise `autoGrow.maxPartitions`): `helm upgrade` with a higher
  `partitions` moves half of the fullest partition's keys
  to a new one while the cluster serves (see [Add a partition](#add-a-partition)). The full partition
  takes data again once it has deleted what moved and freed the memory, without a restart.
- **Load the data into a larger cluster**: install a second release with more `partitions`, load it from
  your source of truth, point the clients at it and uninstall the old one.

Do not raise `server.memoryGuardPercent` to get out of it: a pod with more data than the default allows
may be killed for lack of memory when it restarts, and again each time it tries.

### When a pod has too many calls or cursors

A pod refuses work that would take too much of its memory, with `RESOURCE_EXHAUSTED` and one of these messages. The
clients give the error to the app and do not try again. With [metrics](#metrics) the refusals are in
`rpc.server.call.duration` with the status `RESOURCE_EXHAUSTED`, as are those of a [full partition](#when-a-partition-is-full).

- **`too many calls at once on this pod (at most N)`**: clients had N calls running on it. Nothing of the refused call was
  done.
  - A client that stops reading a large reply holds its place, and the server sets no time limit on that.
  - A call that its client gave up, or whose deadline passed, counts until the work that it began on the pod has ended. So
    short deadlines on slow calls, followed by new tries, can fill the limit. Work that the call passed on to another pod
    is not counted there and runs on. A search, an aggregation or the opening of a cursor ends on every pod at the
    deadline or at its `timeout_ms`, so a slow query does not go on for long after its client has the error. A write of several steps that was given up is run to its end, so it may still
    change data after its client saw the error.
  - Let the app make fewer calls at once, and wait before it sends one again.
  - If one pod refuses and others do not, look whether the clients spread their calls (see [Connect an app](#connect-an-app)).
  - If all do, add partitions, or replicas for reads that may go to a replica, or more CPU: calls pile up when they are slow.
  - Raise `server.maxCalls` only for a pod with memory to spare. Each call takes memory for its request and its reply.
- **`too many open cursors on this pod`**: the rows that open cursors keep there take `server.maxCursorBytes`.
  - Read each cursor to its end or delete it, and give those that may be left behind a short idle time.
  - Ask for fewer rows or fields; a cursor larger than the limit is always refused.
  - Then raise the limit, and the memory limit with it. This memory counts as data for the
    [memory guard](#sizing).
- **`the reply is larger than N bytes`**: a search or a key listing is above `server.maxReplyBytes`, on one partition or
  merged. The app reads it in pages, returns fewer fields or lists a narrower pattern. Raise the limit only for pods
  with memory to spare: a pod holds the parts of all partitions, each up to the limit, while it merges them.

`ClusterStatus`, health checks, replication and calls between pods are never refused, so a busy pod stays in the cluster.
A pod also closes a connection whose client does not answer a ping: one is sent after 30 s, and has 20 s.

## Dictionaries for Japanese and Korean

The analyzers `japanese` and `korean` read their dictionaries from files, which the server image does not
have. Without them the server runs as ever, and an index with one of these analyzers is refused with an
error that names what is missing.

| Analyzer | Folder | Size of the files | Resident memory added | License |
|---|---|---|---|---|
| `japanese` | `lindera-ipadic` | 48 MB | about 43 MB | IPADIC's own: free to use and pass on with its notice |
| `korean` | `lindera-ko-dic` | 86 MB | about 57 MB | Apache-2.0 |

`chinese` needs no file: its dictionary is about 3 MB of the server, and adds about 21 MB of resident memory.
The other languages have no dictionary.

The memory figures are the growth of the resident memory (`VmRSS`) of a release build of a small program that
embeds the library on Linux, from before to after it first cut a short text with the analyzer (measured
2026-12-27). Of the 43 MB, 57 MB and 21 MB, the program's own memory, as opposed to pages of files that the
kernel can drop and read again, is less than 1 MB for `japanese`, about 2 MB for `korean` and about 17 MB for
`chinese`.

Each folder has its notice in `NOTICE.txt`. Keep that file with the dictionary, also in an image or a volume
that you give to others.

1. Make a volume that every pod can mount at once, such as a claim with the access mode `ReadOnlyMany` or
   `ReadWriteMany`. A ConfigMap is too small: it holds 1 MiB.
2. Fill it. The zip files are in the
   [releases of `lindera`](https://github.com/lindera/lindera/releases); take the version that `Cargo.lock` of
   your server version names. `make dictionaries` in the repository downloads just these, checks their
   SHA-256 and prints the directory with both folders, to be copied to the root of the volume. By hand:

   ```sh
   version=7.4.2
   for name in ipadic ko-dic; do
     curl -fLO "https://github.com/lindera/lindera/releases/download/v$version/lindera-$name-$version.zip"
     unzip "lindera-$name-$version.zip"
   done
   ```

3. Name the volume in the chart, which mounts it read-only at `/dictionaries` in every pod and gives the server
   that directory (`--dictionary-dir`). It needs no `persistence.enabled`:

   ```yaml
   dictionaries:
     volume:
       persistentVolumeClaim: {claimName: dictionaries, readOnly: true}
   ```

Or put the folders in an image of your own and set `RATIONS_DICTIONARY_DIR` in `extraEnv`.

Every pod says at the start what it found: `kubectl -n <ns> logs <pod> | grep 'the analyzer'` shows
`the analyzer japanese uses the dictionary of lindera 7.4.2 in /dictionaries/lindera-ipadic`, or why it cannot
be used. A pod opens all the dictionaries it is given then, in well under a second. The files are mapped: what is
read of them counts as page cache, which the system can take back, and not as data of the server.

- **Replace the files only while no server uses them.** They are mapped: a file that is cut short under a
  running server kills it, and one that is overwritten makes it cut wrong words. To change a
  dictionary, fill another volume and name that one in the chart.
- **The pods then restart one by one, and until all have the new dictionary they may cut a text
  differently**, so a search may find other documents on another pod. Each pod builds its indexes anew when it
  starts, so nothing else is to be done.

## Helm values

Every value of `deploy/helm/rations/values.yaml`, with its default. A value reaches the pod as the
environment variable of the flag it sets (see [Server flags](#server-flags)). A test
(`crates/rations-server/tests/ops_docs.rs`) fails when a value or flag is missing from the two
tables, when a default there is wrong, or when a flag named in the `Sets` column does not exist.
Numbers in the prose of other sections are not checked: when you change a default, search this guide
for it.

| Value | Default | Sets | Meaning |
|---|---|---|---|
| `image.repository` | `rations-server` | image | Image repository; no registry is assumed. |
| `image.tag` | `""` | image | Image tag; empty means the chart's `appVersion` (`0.1.0`). |
| `image.pullPolicy` | `IfNotPresent` | image | Kubernetes pull policy. |
| `imagePullSecrets` | `[]` | pod | Secrets for pulling from a private registry. |
| `fullnameOverride` | `""` | names | Replaces the release name in every object name and in the Lease names; also the default `s3.clusterName`. |
| `partitions` | `1` | `--partitions`, `--partition`, `--layout-peers` | `P`, the number of partitions (one StatefulSet each); with `autoGrow.enabled` the number to start with. Raising it splits the fullest partition for each new one while the cluster serves; never lower it (see [Add a partition](#add-a-partition)). Must be at least 1. |
| `replicas` | `3` | StatefulSet, `--layout-peers` | `R`, pods per partition: one master and `R - 1` replicas. Must be at least 1. With `1` there is no replica, so `ALL` writes need `minInsyncReplicas: 0`. |
| `clusterDomain` | `cluster.local` | `--advertise-addr`, `--layout-peers` | DNS domain of the cluster, used in the pods' names. |
| `port` | `50051` | `--listen` | Port of the gRPC API; clients, replication and routing share it. |
| `dictionaries.volume` | `{}` | `--dictionary-dir` | The source of a volume with the dictionaries of the analyzers `japanese` and `korean`, mounted read-only at `/dictionaries`. Empty: both are refused. See [Dictionaries for Japanese and Korean](#dictionaries-for-japanese-and-korean). |
| `persistence.enabled` | `false` | `--snapshot-dir` | A volume per pod and local snapshots on it (`/data/snapshots`), so a restarted pod resumes from its snapshot and a partition that lost every pod comes back from them. Needs the StatefulSets to be created again. See [Local snapshots](#local-snapshots-persistent-volumes). |
| `persistence.size` | `10Gi` | none | Size of each pod's volume: the snapshots (about the size of the partition's data, two kept) with headroom. |
| `persistence.snapshotIntervalSecs` | `300` | `--snapshot-interval-secs` | Seconds between local snapshots; what was written after the newest one is lost if every pod of the partition is. |
| `persistence.storageClass` | `""` | none | Storage class of the volumes; empty uses the cluster's default. |
| `defaultAcks` | `leader` | `--default-acks` | Acks of a write that names none: `none`, `leader` or `all`. See [Acks and data loss](#acks-and-data-loss). |
| `minInsyncReplicas` | `1` | `--min-insync-replicas` | Fewest in-sync replicas (master not counted) an `ALL` write needs; with fewer it fails with `NOT_ENOUGH_REPLICAS` and is not applied. |
| `replicaLagMaxMs` | `10000` | `--replica-lag-max-ms` | How far behind (ms) a replica may be and still count as in sync. A value below `leaseDurationMs` counts as `leaseDurationMs`. |
| `ackTimeoutMs` | `30000` | `--ack-timeout-ms` | How long an `ALL` write waits for its acks before `DEADLINE_EXCEEDED`. Keep it below 35000: a call a pod forwards to another partition's master is cut off after 35 s (not configurable). |
| `leaseDurationMs` | `2000` | `--lease-duration-ms` | Lifetime of a leader lease after its last renewal. Written to the `Lease` in whole seconds, rounded up. How to choose it: [Failover](#failover), "The times of the lease". |
| `leaseRenewMs` | `500` | `--lease-renew-ms` | Interval between renewals; must be above 0 and below `leaseDurationMs`. Keep it at most half of that, or one call to the Kubernetes API that hangs can cost a master its lease. |
| `orphanRestoreMs` | `60000` | `--orphan-restore-ms` | How long a partition may have no pod that may take its lease before a pod takes it over: with `persistence.enabled`, a pod that restarted from a local snapshot leads with its data; with `s3.bucket` (**deprecated**, SPEC §8.3), a pod holding data restores the partition from S3, discarding its own data. Never below `leaseDurationMs`. |
| `s3.bucket` | `""` | `--s3-bucket` | **Deprecated** (S3 sink). Bucket for log segments and snapshots. Empty turns the sink and the restore off, and the other `s3.*` values, `existingSecret` included, are then ignored (set the credentials through `serviceAccount.annotations` or `extraEnv` if you need them anyway). |
| `s3.prefix` | `""` | `--s3-prefix` | **Deprecated** (S3 sink). Path prefix inside the bucket. |
| `s3.region` | `""` | `--s3-region` | **Deprecated** (S3 sink). AWS region; empty leaves it to `AWS_REGION` or the environment. |
| `s3.endpoint` | `""` | `--s3-endpoint` | **Deprecated** (S3 sink). Endpoint of an S3-compatible store such as MinIO (`http://minio:9000`; path-style, plain `http` allowed); empty means AWS. |
| `s3.clusterName` | `""` | `--cluster-name` | **Deprecated** (S3 sink). Second path level in the bucket; empty means the release name. |
| `s3.existingSecret` | `""` | `envFrom` | **Deprecated** (S3 sink). Name of a Secret whose keys become environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optionally `AWS_SESSION_TOKEN`, `AWS_REGION`). The chart never holds a secret value. |
| `s3.segmentIntervalMs` | `1000` | `--segment-interval-ms` | **Deprecated** (S3 sink). Longest a log entry waits before it is uploaded in a segment. Must be above 0. |
| `s3.segmentBytes` | `8388608` | `--segment-bytes` | **Deprecated** (S3 sink). A segment is uploaded as soon as this many bytes of entries wait. Must be above 0. |
| `s3.snapshotIntervalSecs` | `300` | `--s3-snapshot-interval-secs` | **Deprecated** (S3 sink). Seconds between snapshots uploaded to S3 (only when something was written since the last). Must be above 0. |
| `s3.snapshotsKept` | `3` | `--snapshots-kept` | **Deprecated** (S3 sink). Snapshots kept in S3; older objects are deleted. Must be above 0. |
| `server.shards` | `""` | `--shards` | Shards per collection; empty keeps the library default (twice the CPUs). Keep it the same when restoring into a new cluster. |
| `server.maxFieldNames` | `""` | `--max-field-names` | The most distinct field names the database holds; empty keeps the library default. |
| `server.logBufferBytes` | `""` | `--log-buffer-bytes` | Bytes of memory for the recent write log, which replicas stream from; a replica further behind does a full sync. Empty keeps the server's default: 256 MiB, but at most a quarter of the memory limit. |
| `server.memoryGuardPercent` | `25` | `--memory-guard-percent` | Percent of the memory limit, less the log buffer, that a partition's data may take before its master refuses new data. `0` turns the guard off; empty keeps the server's default. The chart refuses a value that is not a whole number, such as `25%`, `2.5` or `off`. See [Sizing](#sizing) and [When a partition is full](#when-a-partition-is-full). |
| `server.memoryWarnPercent` | `70` | `--memory-warn-percent` | Percent of the threshold of `server.memoryGuardPercent` above which a partition warns that it is nearly full, in its log and as a [metric](#metrics). `0` turns the warning off; empty keeps the server's default. The chart refuses a value that is not a whole number, such as `70%`. See [When a partition is full](#when-a-partition-is-full). |
| `server.maxCalls` | `""` | `--max-calls` | The most calls of clients at once on one pod; more are refused with `RESOURCE_EXHAUSTED`. Empty keeps the server's default (2048), and `0` turns the limit off. The chart refuses a value that is not a whole number or is above 4294967295. See [When a pod has too many calls or cursors](#when-a-pod-has-too-many-calls-or-cursors). |
| `server.maxCursorBytes` | `""` | `--max-cursor-bytes` | Bytes of memory that the open aggregation cursors of one pod may take; a cursor that does not fit is refused with `RESOURCE_EXHAUSTED`. Empty keeps the server's default: 256 MiB, but at most a quarter of the memory limit. `0` turns the limit off. The chart refuses a value that is not a whole number, such as `256Mi`. |
| `server.maxReplyBytes` | `""` | `--max-reply-bytes` | Bytes that the reply to a search or a key listing may take; above that the call fails with `RESOURCE_EXHAUSTED`. Empty keeps the server's default (64 MiB), and `0` turns the limit off. The chart refuses a value that is not a whole number, such as `64Mi`. See [When a pod has too many calls or cursors](#when-a-pod-has-too-many-calls-or-cursors). |
| `server.expiryTickMs` | `100` | `--expiry-tick-ms` | Milliseconds between expiry sweeps. |
| `server.forwardRetryMs` | `300` | `--forward-retry-ms` | Wait before the pods of a partition are tried a second time when none took a forwarded request. |
| `metrics.otlpEndpoint` | `""` | `--metrics-otlp-endpoint` | Where every pod sends its OpenTelemetry metrics: a full URL such as `http://otel-collector:4318/v1/metrics`. Empty: nothing is sent. Changing it restarts the pods. See [Metrics](#metrics). |
| `metrics.intervalSecs` | `15` | `--metrics-interval-secs` | Seconds between two sends; must be above 0. |
| `metrics.scrapePort` | `0` | `--metrics-listen` | The port on which every pod answers `GET /metrics` for a Prometheus that scrapes it, such as `9464`. `0` or empty: none. Changing it restarts the pods. No Service names the port, and it has no login. The chart refuses a value that is not a whole number from 1 to 65535 or that is the one of `port`. See [Metrics](#metrics). |
| `autoGrow.enabled` | `false` | controller | A controller pod adds partitions by itself (see [Let the cluster grow by itself](#let-the-cluster-grow-by-itself)). Raising `partitions` to a number that it has reached restarts the pods of those partitions once: **with `replicas: 1` and neither `persistence.enabled` nor `s3.bucket` their keys are then gone**. The chart refuses it without `autoGrow.maxPartitions` and with `server.memoryGuardPercent: 0`. |
| `autoGrow.maxPartitions` | `""` | `--max-partitions` | The most partitions there may be; must be set with `autoGrow.enabled`, from 1 to 5040, and not below `partitions`. Never set it below the live number. |
| `autoGrow.thresholdPercent` | `70` | `--threshold-percent` | Percent of the threshold of `server.memoryGuardPercent` above which a partition is nearly full, from 1 to 100. |
| `autoGrow.forSeconds` | `60` | `--for-seconds` | Seconds for which a partition has to be nearly full before one is added; above 0. |
| `autoGrow.serviceAccountName` | `""` | ServiceAccount | Account of the controller; empty means `<release>-controller`. With `serviceAccount.create: false` it must name an account that exists, which the Job of the uninstall uses too, and never that of the data pods (see [Rights of the controller](#rights-of-the-controller)). |
| `autoGrow.resources.requests.cpu` | `10m` | controller | CPU request of the controller and of the Job of the uninstall. |
| `autoGrow.resources.requests.memory` | `32Mi` | controller | Their memory request. |
| `autoGrow.resources.limits.memory` | `128Mi` | controller | Their memory limit. |
| `serviceAccount.create` | `true` | ServiceAccount | Create the ServiceAccount. |
| `serviceAccount.name` | `""` | ServiceAccount | Account name; empty means the full name (release name or `fullnameOverride`, cut to 50 characters); when `create` is false an empty name means the namespace's `default` account. |
| `serviceAccount.annotations` | `{}` | ServiceAccount | Annotations of the account, for example `eks.amazonaws.com/role-arn` for an IAM role for service accounts. |
| `rbac.create` | `true` | Role, RoleBinding | Create the Role and its binding: the leases, and the ConfigMap with the slot table (see [Rights of the pods](#rights-of-the-pods)). With `autoGrow.enabled` also those of the controller and of the Job of the uninstall. |
| `resources.requests.cpu` | `500m` | pod | CPU request. |
| `resources.requests.memory` | `1Gi` | pod | Memory request. |
| `resources.limits.memory` | `1Gi` | pod | Memory limit; there is no CPU limit. The server reads it from its container; it decides how much data a partition takes (see [Sizing](#sizing)). |
| `service.type` | `ClusterIP` | client Service | Type of the client Service. |
| `service.annotations` | `{}` | client Services | Annotations of the client Service and of the headless client Service. |
| `podDisruptionBudget.enabled` | `true` | PodDisruptionBudget | A budget per partition, so that a node drain evicts one pod of it at a time. With `replicas: 1` there is none. See [Install](#install). |
| `networkPolicy.enabled` | `false` | NetworkPolicy | Only the pods of the release and the clients in `networkPolicy.allowFrom` may connect to the data pods, and those in `networkPolicy.allowMetricsFrom` to the metrics. Needs a network plugin that enforces such policies. See [Install](#install). |
| `networkPolicy.allowFrom` | `[]` | NetworkPolicy | The clients that may connect: a list of Kubernetes `NetworkPolicyPeer` (`podSelector`, `namespaceSelector`, `ipBlock`). Empty: no app can connect. |
| `networkPolicy.allowMetricsFrom` | `[]` | NetworkPolicy | Who may connect to the port of `metrics.scrapePort`, and by this to no other: a list of the same kind. Empty: that port is closed. Changing it restarts no pod. |
| `terminationGracePeriodSeconds` | `30` | pod | Grace period of a pod. How to choose it: [Failover](#failover), "Choosing". |
| `podAnnotations` | `{}` | pod | Extra pod annotations. |
| `podLabels` | `{}` | pod | Extra pod labels. |
| `nodeSelector` | `{}` | pod | Node selector. |
| `tolerations` | `[]` | pod | Tolerations. |
| `affinity` | `{}` | pod | Affinity. Spread the pods of a partition over nodes and zones, or one node loss takes the whole partition. |
| `topologySpreadConstraints` | `[]` | pod | Topology spread constraints. |
| `extraEnv` | `[]` | container | Extra environment variables (Kubernetes `EnvVar` list), applied after the chart's own, so it wins over one with the same name; use it for flags the chart has no value for. |

## Server flags

`rations-server` takes these flags; each has an environment variable and a flag wins over its
variable. The chart sets the variables for you: use this table to understand a value or to pass a flag
the chart has no value for (through `extraEnv`). The chart sets `--election kubernetes`,
`--lease-name`, `--lease-namespace`, `--node-name`, `--advertise-addr`, `--partition`,
`--partitions`, `--layout-peers`, `--chart-peers`, `--slot-table-name` and `--listen` itself from the release, the namespace and the pod's name.

| Flag | Environment variable | Default | Meaning |
|---|---|---|---|
| `--listen` | `RATIONS_LISTEN` | `0.0.0.0:50051` | Address for gRPC. |
| `--node-name` | `RATIONS_NODE_NAME` | `node-0` | Name this node reports in `ClusterStatus` (the pod name in the chart). |
| `--shards` | `RATIONS_SHARDS` | none | Shards per collection; the library default if not set. A restart from a local snapshot written under writes keeps the snapshot's number. |
| `--max-field-names` | `RATIONS_MAX_FIELD_NAMES` | none | The most distinct field names the database holds. |
| `--dictionary-dir` | `RATIONS_DICTIONARY_DIR` | none | Directory with the folders `lindera-ipadic` and `lindera-ko-dic`, the dictionaries of the analyzers `japanese` and `korean`; without it both are refused. The chart sets it (to `/dictionaries`) only with `dictionaries.volume`; see [Dictionaries for Japanese and Korean](#dictionaries-for-japanese-and-korean). |
| `--snapshot-dir` | `RATIONS_SNAPSHOT_DIR` | none | Directory for local snapshots; without it the database is purely in memory. The chart sets it (to `/data/snapshots`, on a volume per pod) only with `persistence.enabled`; see [Local snapshots](#local-snapshots-persistent-volumes). |
| `--snapshot-interval-secs` | `RATIONS_SNAPSHOT_INTERVAL_SECS` | `300` | Seconds between local snapshots; 0 turns the timer off. Only used with `--snapshot-dir`. |
| `--expiry-tick-ms` | `RATIONS_EXPIRY_TICK_MS` | `100` | Milliseconds between expiry sweeps. |
| `--replica-of` | `RATIONS_REPLICA_OF` | none | Run as a fixed replica of the master at this `host:port`. Excludes `--election`. Not used in a cluster, where the lease decides the role. |
| `--election` | `RATIONS_ELECTION` | `none` | `none` (a master unless `--replica-of`) or `kubernetes` (a `Lease` elects the master among the pods). |
| `--lease-name` | `RATIONS_LEASE_NAME` | `rations-p0-leader` | Name of this partition's `Lease` (`<release>-p<n>-leader`). |
| `--lease-namespace` | `RATIONS_LEASE_NAMESPACE` | none | Namespace of the `Lease` and of the slot table; the pod's own if not set. |
| `--lease-duration-ms` | `RATIONS_LEASE_DURATION_MS` | `2000` | Lease lifetime after the last renewal: a master that cannot renew in that time stops writing and a replica takes over. |
| `--lease-renew-ms` | `RATIONS_LEASE_RENEW_MS` | `500` | Interval between renewals (and between a replica's looks at the lease, which it also looks at when it runs out). |
| `--orphan-restore-ms` | `RATIONS_ORPHAN_RESTORE_MS` | `60000` | **Deprecated** (S3 sink). How long the lease may stay expired with no pod allowed to take it before a pod that holds data restores the partition from S3 and discards its data (at least the lease duration; needs `--s3-bucket`). |
| `--s3-bucket` | `RATIONS_S3_BUCKET` | none | **Deprecated** (S3 sink). Bucket for segments and snapshots; without it nothing is uploaded and nothing restores. Credentials come from the usual `AWS_*` variables or the pod's IAM role. |
| `--s3-prefix` | `RATIONS_S3_PREFIX` | none | **Deprecated** (S3 sink). Path prefix inside the bucket (empty by default). |
| `--s3-region` | `RATIONS_S3_REGION` | none | **Deprecated** (S3 sink). AWS region of the bucket. |
| `--s3-endpoint` | `RATIONS_S3_ENDPOINT` | none | **Deprecated** (S3 sink). Endpoint of an S3-compatible store such as MinIO. |
| `--cluster-name` | `RATIONS_CLUSTER_NAME` | `rations` | **Deprecated** (S3 sink). The cluster's name, the second path level in the bucket. |
| `--partition` | `RATIONS_PARTITION` | `0` | The partition this node serves (`p<n>` in the bucket and its place in `--partition-peers`). |
| `--partitions` | `RATIONS_PARTITIONS` | `1` | `P`, at most 5040; at first a key belongs to partition `(crc32(key) mod 5040) mod P`. Only used with `--partition-peers` and `--layout-peers`. |
| `--partition-peers` | `RATIONS_PARTITION_PEERS` | none | The pods of partition 0, then `;`, then those of partition 1, and so on; pods separated by `,`, each `host:port`. There must be `--partitions` groups. Without it the node answers only for its own database (no routing). |
| `--slot-table-name` | `RATIONS_SLOT_TABLE_NAME` | none | Name of the ConfigMap with the cluster's slot table (`<release>-slots`), which replaces `--partition-peers` in Kubernetes. The pod reads it before it serves and follows its changes. Needs `--layout-peers`. |
| `--layout-peers` | `RATIONS_LAYOUT_PEERS` | none | The pods of every partition, written as for `--partition-peers`: the first slot table is made of them, and a starting pod writes addresses that changed into the table. The chart keeps them, with `--partitions`, in the ConfigMap `<release>-layout`. Needs `--slot-table-name`. |
| `--chart-peers` | `RATIONS_CHART_PEERS` | none | The pods of the first partitions, written the same way: for these it counts instead of `--layout-peers`. The chart sets it to the pods of its own partitions, for the pods of a partition that `autoGrow` added: their `--layout-peers` is out of date once `autoGrow` is off. Needs `--layout-peers`. |
| `--forward-retry-ms` | `RATIONS_FORWARD_RETRY_MS` | `300` | Wait before the pods of a partition are tried a second time when none took a forwarded request. |
| `--handover-pause-max-ms` | `RATIONS_HANDOVER_PAUSE_MAX_MS` | `2000` | Longest that writes to slots on their way to a new partition wait. If the new partition does not have everything by then, they go on where they were and the hand-over is tried again later. |
| `--segment-interval-ms` | `RATIONS_SEGMENT_INTERVAL_MS` | `1000` | **Deprecated** (S3 sink). Longest a log entry waits before it is uploaded. |
| `--segment-bytes` | `RATIONS_SEGMENT_BYTES` | `8388608` | **Deprecated** (S3 sink). Upload a segment as soon as this many bytes of entries wait. |
| `--s3-snapshot-interval-secs` | `RATIONS_S3_SNAPSHOT_INTERVAL_SECS` | `300` | **Deprecated** (S3 sink). Seconds between snapshots uploaded to S3; must be above 0. |
| `--snapshots-kept` | `RATIONS_SNAPSHOTS_KEPT` | `3` | **Deprecated** (S3 sink). Snapshots kept in S3 (at least 1); older objects are deleted. |
| `--advertise-addr` | `RATIONS_ADVERTISE_ADDR` | none | The `host:port` other pods reach this pod on (replicas follow the master at it); `<node-name>:<listen port>` if not set. |
| `--log-buffer-bytes` | `RATIONS_LOG_BUFFER_BYTES` | none | Bytes of memory the recent write log may take; replicas stream from it, and the oldest entries go first. If not set, 256 MiB, but at most a quarter of the memory limit when that is known. A value that is set is taken as it is. |
| `--max-calls` | `RATIONS_MAX_CALLS` | `2048` | The most calls of clients (services `Data` and `Rations`) that the pod runs at once; more are refused with `RESOURCE_EXHAUSTED` before anything is done. Calls passed on by other pods, replication, health and `Admin` do not count. `0` turns the limit off. See [When a pod has too many calls or cursors](#when-a-pod-has-too-many-calls-or-cursors). |
| `--max-cursor-bytes` | `RATIONS_MAX_CURSOR_BYTES` | none | Bytes of memory that the rows of the pod's open aggregation cursors may take together; a new cursor that does not fit is refused with `RESOURCE_EXHAUSTED`, and the open ones go on. If not set, 256 MiB, but at most a quarter of the memory limit when that is known. A value that is set is taken as it is, and `0` turns the limit off. |
| `--max-reply-bytes` | `RATIONS_MAX_REPLY_BYTES` | `67108864` | Bytes that the reply to a search or a key listing may take, for the part of each partition and for the merged reply; above that the call fails with `RESOURCE_EXHAUSTED` and nothing is cut short. `0` turns the limit off. |
| `--memory-limit-bytes` | `RATIONS_MEMORY_LIMIT_BYTES` | none | Bytes of memory the process may use, as `ClusterStatus` reports it. If not set, the container's memory limit (cgroup v2, then v1), read once at start. `0` means unknown. |
| `--memory-guard-percent` | `RATIONS_MEMORY_GUARD_PERCENT` | `25` | Percent of the memory limit above which a master refuses calls that add data (`RESOURCE_EXHAUSTED`), so that it is not killed for lack of memory. The write log counts on neither side: the data in use (`memoryUsedBytes` less `memoryLogBytes`) is compared with this share of the limit less `--log-buffer-bytes`. It takes data again 5 points lower. Reads, deletes and expiry changes always work. `0` turns it off; an unknown limit or a log buffer as large as the limit does too, with a warning at start. See [Sizing](#sizing). |
| `--memory-warn-percent` | `RATIONS_MEMORY_WARN_PERCENT` | `70` | Percent of the threshold of `--memory-guard-percent` above which a master warns that it is nearly full, in its log and as a metric: once its data was above it for 10 s, or at once when it refuses new data. The warning ends 5 points lower. `0` turns it off, and there is none without a guard. See [When a partition is full](#when-a-partition-is-full). |
| `--default-acks` | `RATIONS_DEFAULT_ACKS` | `leader` | Acks of a write that names none: `none`, `leader` or `all`. |
| `--min-insync-replicas` | `RATIONS_MIN_INSYNC_REPLICAS` | `1` | Fewest in-sync replicas an `ALL` write needs. |
| `--replica-lag-max-ms` | `RATIONS_REPLICA_LAG_MAX_MS` | `10000` | How far behind a replica may be and still count as in sync. A value below `--lease-duration-ms` counts as that duration. |
| `--ack-timeout-ms` | `RATIONS_ACK_TIMEOUT_MS` | `30000` | How long an `ALL` write waits for its acks before `DEADLINE_EXCEEDED` (a shorter client deadline wins). Keep it below 35000: a forwarded call is cut off after 35 s and the client's own `grpc-timeout` is not passed on to it. |
| `--metrics-otlp-endpoint` | `RATIONS_METRICS_OTLP_ENDPOINT` | none | Where the server sends its OpenTelemetry metrics, by OTLP over HTTP: the full URL, path included. Without it, or if it is empty, nothing is sent. See [Metrics](#metrics). |
| `--metrics-interval-secs` | `RATIONS_METRICS_INTERVAL_SECS` | `15` | Seconds between two sends of the metrics; above 0. Only used with `--metrics-otlp-endpoint`. |
| `--metrics-listen` | `RATIONS_METRICS_LISTEN` | none | Address (`ip:port`) where the server answers `GET /metrics` for a Prometheus that scrapes it. Without it, or if it is empty, there is no such port. It has no login and no TLS. See [Metrics](#metrics). |

The server refuses to start when `--partition-peers` or `--layout-peers` lists a number of partitions
other than `--partitions` or more than 5040, when only one of `--slot-table-name` and `--layout-peers`
is set or `--partition-peers` is set too, when neither the slot table nor `--layout-peers` has its
partition, when a local snapshot holds keys of other partitions (see
[Upgrade and uninstall](#upgrade-and-uninstall)), when `--election kubernetes` is set and `--lease-renew-ms` is not above 0 and below
`--lease-duration-ms`, when `--s3-bucket` is set and a sink setting that must be above 0 is 0, when
`--memory-guard-percent` or `--memory-warn-percent` is above 100, when `--metrics-interval-secs` is 0, when
`--metrics-otlp-endpoint` is not an `http` or `https` URL, or when `--metrics-listen` is not an address with a port, is
in use, or has the port of `--listen`.

## Controller flags

`rations-controller` is in the same image. The chart starts it with `autoGrow.enabled` and sets all of its flags; they
have no environment variables.

| Flag | Default | Meaning |
|---|---|---|
| `--name` | `rations` | What the names of the release's objects begin with, as in `<name>-p0`. |
| `--release` | none | The Helm release, which an added partition names so that Helm can take it over; `--name` if not set. |
| `--namespace` | none | Namespace of the release; the pod's own if not set. |
| `--endpoint` | none | Where it asks for the status of the cluster; `http://<name>:50051`, the client Service, if not set. |
| `--max-partitions` | none | The most partitions there may be, from 1 to 5040. Needed, except for `remove-added`. |
| `--threshold-percent` | `70` | Percent of the memory guard's threshold above which a partition is nearly full, from 1 to 100. |
| `--for-seconds` | `60` | Seconds for which a partition has to be nearly full before one is added; above 0. |
| `remove-added` | none | A command, not a flag: deletes the added partitions after `helm uninstall` and ends (see [What the uninstall removes](#what-the-uninstall-removes)). Takes `--name`, `--release` and `--namespace`. |

## Acks and data loss

Every write names `acks` (or takes `defaultAcks`). What a write costs and what it can lose:

| `acks` | The call returns when | Errors reported | Master dies, an in-sync replica takes over | Every pod of the partition dies |
|---|---|---|---|---|
| `NONE` | the master has received the request, before it is applied | no (fire and forget) | may lose the write even if it was never applied, plus what `LEADER` can lose | loses everything since the last snapshot |
| `LEADER` | the master has applied it | yes | loses writes not yet streamed to a replica (milliseconds' worth) | loses everything since the last snapshot |
| `ALL` | the master and every in-sync replica have applied it | yes | loses nothing that was acknowledged: only an in-sync replica may become master | loses everything since the last snapshot, even acknowledged writes, unless a pod with the data survives |

"Since the last snapshot" is up to `persistence.snapshotIntervalSecs` (5 minutes by default) with local
snapshots, and everything if there are none. With the deprecated S3 sink it is about one segment
interval (1 s) plus upload time.

Outcomes a client must handle:

| Status | Meaning | What to do |
|---|---|---|
| `UNAVAILABLE` | no master took the call (failover in progress, master restoring, master cannot renew its lease). A write to one partition was **not** applied, unless the connection between two pods broke during it: then it **may have been applied**. A call that writes to several (an index or alias change, `HashSetMany`, a delete of many keys) may have been applied on the others. | Retry with backoff for at least a lease duration plus a few seconds. For an index or alias change read the paragraph below first. |
| `UNAVAILABLE`, message starts `NOT_ENOUGH_REPLICAS` | `ALL` with fewer than `minInsyncReplicas` in sync. Not applied. | Retry. After a failover a lagging replica does a full sync first, so this can last a short while. |
| `DEADLINE_EXCEEDED` | the acks did not arrive in time (`ackTimeoutMs`, the client's deadline, or the 35 s limit on forwarded calls), or the master stepped down while it waited for them. The write **may have been applied**. | Check or re-send. |
| `UNAVAILABLE`, `UNKNOWN`, `CANCELLED` | the connection broke mid-call: `UNAVAILABLE` between two pods, `UNKNOWN` or `CANCELLED` mostly between the client and its pod. Outcome unknown; a retry may apply a write twice. | Check or re-send. |
| `FAILED_PRECONDITION` | a write or a `MASTER` read reached a replica. Normally invisible: pods forward. | Retry. |

Re-sending is safe when the write is idempotent (setting a field to a value, replacing a hash,
deleting a key). A batch is atomic per record, not as a whole. The clients (`CLIENTS.md`) apply this
rule themselves: counting writes such as `hash_increment` are never retried once the request may have left.

**Index, synonym and alias changes** go to every partition. Creating or altering an index, the synonym
calls and the alias calls first check every partition, and `DropIndex` first asks every partition for the
index, so one that is away at that time changes nothing. A change that fails after that (`UNAVAILABLE`,
`DEADLINE_EXCEEDED`, a broken connection) may have been applied on some partitions. Sending the same call
again finishes some of these changes; others are then refused by the partitions that have the change:

| Call that failed | Sent again | What to do |
|---|---|---|
| `CreateIndex` | works, unless a partition that made the index could not be reached to undo it, or its acks timed out: `ALREADY_EXISTS` | `DropIndex`, then create it again. |
| `AlterIndex` | works: it changes the partitions that lack the fields. `INVALID_ARGUMENT`, a duplicate field, if every partition has them; `NOT_FOUND` if one does not have the index | Send it again, before any other `AlterIndex` of this index. On `NOT_FOUND`, drop the index and create it with all its fields. |
| `DropIndex` | works: it drops the index where it is left. `NOT_FOUND` if every partition has done it | Send it again. |
| `AddAlias`, `DeleteAlias` | `ALREADY_EXISTS`, `NOT_FOUND` | `UpdateAlias` sets the alias on every partition; delete it after that if it should go. |
| `UpdateAlias` | works | Send it again. |
| `SetSynonymGroup`, `DeleteSynonymGroup` | works; `DeleteSynonymGroup` is `INVALID_ARGUMENT` if every partition has done it | Send it again. |

A resent `AlterIndex` writes nothing on a partition that already has the fields, so it does not wait for that
partition's replicas, whatever acks it asks for: `OK` does not say that they have the fields. If that master
fails before they do, send the call again.

Change indexes when every partition has a master (`ClusterStatus`), one change at a time.

`ALL` costs about 20 to 25 % of write throughput against `LEADER` and about 1.3 ms per call on
loopback (`BENCHMARKS.md`).

## A cache, not a database: generations

Always guaranteed:

- A single-record write is atomic on every pod: a reader sees all of it or none of it.
- Per key, every pod applies writes in the master's order.
- There are no stale index entries on any pod.
- A batch is atomic per record, not as a whole.

Best effort, depending on `acks`: whether an acknowledged write survives a failover or a restore.

Each partition has a **generation** number that rises whenever its data may have lost writes: on every
failover (reason `failover`) and on every restore (reason `restore`). A partition's first election is
generation 1 with no reason. The generation and the reason of the last change are in `ClusterStatus`
(`generation`, `lastChangeReason`, `lastChangeUnixMs`, `lastChangeLsn`). The `Data` service also
returns the generations of the partitions a call touched. **The typed `Rations` calls do not carry
generations**: an app that needs the signal polls `Admin/ClusterStatus` (or alerts on it, see below).

How to react to a change:

1. **Compare for inequality, not "greater than"**, and forget remembered numbers when you switch to
   another cluster: a cluster restored into a new one starts again at a low number.
2. **Assume recent writes may be missing** and check against your source of truth. How far back
   depends on the cause: after `failover` with `ALL` writes nothing acknowledged is lost (re-check
   writes that did not return and the last seconds of `LEADER` and `NONE` writes); after `restore`,
   everything since the newest snapshot the restoring pod had may be gone. If `restoreNote` is not
   empty the restore also skipped a snapshot or stopped at a gap in the log: reload the partition.
3. **Re-send writes whose outcome you do not know** (`DEADLINE_EXCEEDED`, `UNKNOWN`, `CANCELLED`).
4. **Do not treat a missing key as proof of deletion** after a change.
5. Reads allowed on replicas (`REPLICA_OK`) may lag the master; use `MASTER` (the default) to see
   your own write. While no master leads, a `MASTER` read may miss it too: a replica answers it.

A query over several partitions has no global snapshot: each partition answers consistently on its own.

## Failover

What happens when a master pod dies (chart defaults: lease 2 s, renewed every 0.5 s):

1. The master stops renewing. For each other pod its lease runs out `leaseDurationMs` after that pod first
   saw the last renewal, which is up to `leaseRenewMs` after the renewal itself; until a new master leads,
   writes and index changes of the partition fail with `UNAVAILABLE`. **Reads go on:** a replica that had caught up
   answers them, also those with `MASTER`, the default. Such an answer may miss the last writes, and nothing
   in it says so. The replica stays ready for this.
2. A replica whose last verdict "in sync" names the **last renewal** of the lease takes it at the moment it runs out.
   Only such a replica may, so no `ALL`-acknowledged write is lost. The verdict may be of any age, so it keeps
   this right while it waits for the lease of a dead master to run out. An `ALL` write that still waits for a
   silent replica when the master's lease ends is not acknowledged: it fails with `DEADLINE_EXCEEDED`. The new
   master starts a higher **term**; pods reject replication messages of a lower term, which fences an old master
   that comes back.
   - The master tells its replicas of each renewal over the replication stream, and a replica reports at once,
     also when it sees a new renewal in the lease. So the time without such a verdict is about one network round
     trip; longer for a replica that is behind, in a full sync or follows a master of an older version that names
     no renewal on the stream. **What is left of the gap:** if the master dies after a renewal and before a
     replica has the answer to its next report, or that report is lost, the replica does not take over. If no
     replica has such a verdict, see "Master dies while no replica is in sync" below. This moment comes with each
     renewal, so more often with a short `leaseRenewMs`.
   - A replica that follows a master of an **older version**, which names no renewal, never takes over
     automatically.
3. The generation rises with reason `failover`. The other pods follow the new master, and reads go to it as
   soon as it leads. A replica whose data ends at or before the new master's applied point **resumes from its
   log without a full sync**.
   A replica **ahead** of it (entries the new master never got, which were not `ALL`-acknowledged) or
   one from an older history does a **full sync** and is not ready until it ends; `REPLICA_OK` reads on
   it get `UNAVAILABLE` and `ALL` writes fail with `NOT_ENOUGH_REPLICAS` until `minInsyncReplicas`
   replicas are back.
   A pod that restarted from a snapshot written under writes, the usual case after a crash, resumes from the log
   if the new master took over every entry that the snapshot reflects, and its log still holds the entries the pod
   lacks. It does a full sync if the snapshot reflects even one entry more, if the new master belongs to another
   history or is of a later term than the one it took over from, or if the new master is of an older version.
   It drops its own data as soon as the full sync begins, so if the master dies meanwhile it cannot take
   over: that takes another pod that was in sync.
4. The replacement pod does a full sync (or resumes from its local snapshot).
5. Routing pods find the new master by trying the partition's pods and retry once after
   `forwardRetryMs`. The Rust and Go clients keep trying for at least 4 seconds by default, so writes that are safe
   to repeat, such as setting a hash, only take longer. Writes that would count twice, such as an increment, can
   still fail with `UNAVAILABLE`, because they are never sent again once they may have left.

Plan for `leaseDurationMs` plus `leaseRenewMs` (the time until the last renewal is seen) and a moment for the takeover:
under 3 s with the defaults, also if the master is frozen or its node is gone. This is for calls that reach a living pod.
An app whose own connection goes to the failed pod may need longer to notice. Measured times for a master that is
killed, deleted, drained or frozen: [Benchmarks](BENCHMARKS.md#failover).

If no master leads for longer, apps get the error of a write after up to 10 seconds, the time limit of a call. An app that
wants it sooner sets fewer tries ([Clients](CLIENTS.md#connecting-from-a-pod)).

**The times of the lease.** A short lease brings writes back sooner, and a long one bears a longer absence of the
Kubernetes API:

- With the defaults writes pause when the API is away for more than about 1.5 s, and come back once it answers. If
  your API is often slow, go back to a lease of 10 s renewed every 2 s. Writes are then away for up to about 12 s after a
  crash, longer than the clients try by default, so writes fail meanwhile. Do the same if you use the deprecated S3 sink and your API is often slow: an empty pod may restore from S3,
  without the last writes, twice `leaseDurationMs` after the last renewal.

  ```sh
  helm upgrade rations deploy/helm/rations --namespace rations --reuse-values \
    --set leaseDurationMs=10000 --set leaseRenewMs=2000
  ```

- **Always set both values together.** A release that sets both itself, or is upgraded with `--reuse-values`, keeps the
  times it has. To get those of the chart, set `leaseDurationMs=2000` and `leaseRenewMs=500` in the same way.
- If you set only one and upgrade without `--reuse-values`, the other one comes from the chart, and the two may not fit
  together. With only `leaseRenewMs` at 2000 or more, the lease lasts 2000 ms: the renew interval is not below it, and the
  server refuses to start with `--lease-renew-ms (2000) must be above 0 and below --lease-duration-ms (2000)`. With only
  `leaseDurationMs=10000` the server starts and renews every 500 ms, four times as often as with 2000.
- Pods with different times work side by side during the upgrade: a lease lasts as long as its holder wrote into it.

**The clocks of the nodes do not matter for the election:** each pod measures the time since it saw the last
renewal by itself, and never compares the `renewTime` in the `Lease` with its clock. They do matter for the expiry of
records (see [Known limits](#known-limits)), so keep them in sync (NTP) all the same.

Other cases:

- **A master that loses the Kubernetes API** cannot renew; `leaseDurationMs` after its last renewal began it stops
  writing and feeding replicas (it still answers `MASTER` reads). So an API outage of more than about `leaseDurationMs`
  less `leaseRenewMs` (1.5 s with the defaults) stops every partition's writes. They go on once the API answers. A single
  call that hangs does not: with the defaults the master gives it up after 0.75 s and tries again at once. Running pods
  keep the slot table they have; a pod that starts waits for the API before it serves. If the outage begins just as slots change owner, reads and writes of keys in those
  slots, index changes, and searches and other reads over all keys fail with `UNAVAILABLE` until the API
  answers again. Reads and writes of other keys go on, but if the master of the partition that gives the
  slots away changes meanwhile, the new one answers nothing for that partition until then.
- **A replica more than `replicaLagMaxMs` behind** (or disconnected) is out of sync: `ALL` stops
  waiting for it and it may not become master. A value below `leaseDurationMs` counts as `leaseDurationMs`. A
  replica that was out of sync is in sync again only once it has every write that was acknowledged with `ALL`.
- **Master dies while no replica is in sync:** no pod may take the lease and replicas report
  `waitingForEligibleReplica`. After `orphanRestoreMs` (60 s, never below `leaseDurationMs`) a pod that
  holds data leads: with local snapshots, the first pod that restarted from one; with the S3 sink, a pod
  that restores from S3 and discards its own data. Generation rises with reason `restore`. Without
  either, the partition takes no writes until pods are restarted. Replicas that were in sync when they lost the master
  answer reads until a pod leads or they must replace their data.
- **All pods of a partition are killed, or the only one with `replicas: 1` crashes:** a pod that starts cannot know when
  the last renewal was, so it waits a whole `leaseDurationMs` from its first look until the lease has run out for
  it. Only then `orphanRestoreMs` begins, or the `leaseDurationMs` before a restore from S3. Until a pod leads
  again it takes, after the pods have started, up to `leaseDurationMs` + `orphanRestoreMs` (62 s with the defaults)
  with local snapshots and twice `leaseDurationMs` (4 s) with the S3 sink, plus a few seconds and the load. After a
  clean shutdown the first wait is not needed.
- **Clean shutdown** (SIGTERM: rolling update, pod delete, node drain): the master stops taking writes,
  keeps feeding replicas for up to 2 s until each in-sync replica has its newest entry and a verdict that
  names the last renewal, releases the `Lease`, and stops. An in-sync replica with that verdict takes the lease
  at its next attempt (within `leaseRenewMs`); one without it does not. The release keeps the name of the
  renewal in the lease; after a release by an older version, a replica compares with the last renewal it saw.
  If the release fails, the pod is killed, or the waits before it outlast the lease, the lease runs out as in a
  crash. Every wait has a limit: the final
  snapshot begins at most 15 s after the signal, and calls that still run 5 s after the hand-over are cut off.
  A server without elections stops its writes in the same way. An acknowledged write (`LEADER` or `ALL`) is in the final snapshot.
  A pod that is still loading its snapshot stops at once and writes none.
- **Choosing `terminationGracePeriodSeconds`** (with `persistence.enabled`): a pod that is killed before its final
  snapshot is written restarts from an older one. Allow 15 s plus the time in the log line
  `rations-server: closing the database took <n> s` of a pod with as much data as you expect. If a periodic snapshot
  may be running when the pod is stopped, allow that time twice: the final one is written after it.
- **A background task of the server is lost** (the election, the replication follower, the slot table
  follower, the splits, the S3 sink or restore): the server logs ``the background task `election` failed: ...;
  stopping`` (or `ended`), stops as on SIGTERM and exits with code 1. Kubernetes restarts
  the pod; the reason is in the log of the container before (`kubectl logs --previous`).
- **A replica cannot reach its master or complete a full sync:** each failure logs `replication from <master>
  stopped: <reason>`. It tries again after a random wait of 50 to 100 ms that doubles with each failure, up to 2.5 to
  5 s, and starts over once it gets further (a complete full sync, applied entries, caught up) or the master changes.
- **The Kubernetes API is slow while a pod leads with its local snapshot:** marking the recovery in the
  `Lease` ends at the latest half of `leaseDurationMs - leaseRenewMs` (0.75 s with the defaults) after the pod
  asked for the lease. Then the pod logs
  `recovery from a local snapshot: marking it in the lease timed out` and stays master; the generation may not rise.
- **Network partition:** a master cut off from the API loses writes after the lease duration; a master
  cut off from its replicas keeps accepting `LEADER` writes (and `ALL` writes fail with
  `NOT_ENOUGH_REPLICAS` once they are out of sync). A replica cut off from a master that lives answers no reads and
  is not ready after about one lease duration (2 s with the defaults).
- **A pod is silent** (its node is gone, or the network drops its packets): the other pods ping it, notice it after about
  5 s and send reads elsewhere. A write that was on its way to it then fails and may have been applied. Later writes do
  not wait for that: a pod that gets no answer to a write for 0.5 s asks the target for a sign of life, and without one in
  another 0.5 s it sends later writes to the other pods of the partition first. They fail with `UNAVAILABLE` until one of
  those leads. The silent pod gets writes again once it gives a sign of life. A master that is only slow does, and keeps
  its writes.

## Local snapshots (persistent volumes)

With `persistence.enabled=true` every pod gets its own volume (`persistence.size`,
`persistence.storageClass`) at `/data`, and the server writes snapshots to `/data/snapshots` every
`persistence.snapshotIntervalSecs` (300) and on a clean shutdown. Changing this on an existing release
needs the StatefulSets to be created again.

- **While a pod loads its snapshot** it is alive but not ready, however long that takes: it answers its probes, and
  every other call fails with `UNAVAILABLE` and `this pod is loading its snapshot; retry`. It takes no lease
  and follows no master until then, and a [new partition](#add-a-partition) gets no slots. The log has a line when the
  load begins and `rations-server: loading the snapshot took <n> s` when it ends; `rations-server listening on` comes
  after it and means that the pod serves.
- **One pod restarts, the master is alive.** The pod loads its newest snapshot, which says which
  history it holds and how far it reaches, and asks the master only for what follows. If its data is
  not a prefix of the master's (a failover it missed, or a log that no longer reaches back), it does a
  full sync.
- **Every pod of a partition is lost, the volumes are not.** No pod is in sync, so none may take the
  lease. `orphanRestoreMs` after the lease has run out for it (see [Failover](#failover)), the first pod
  that restarted from a snapshot leads with its data;
  the generation rises with reason `restore`; the others follow it, resuming or syncing. A pod whose
  snapshot is empty and of no history, as a replica that refused its master's data leaves, never leads
  this way. Nor does one whose snapshot was written while a full sync was loading: it logs `drops the
  data of its snapshot`, starts empty and follows the pod that leads.
- **What is lost:** writes after the newest snapshot of the pod that leads. Lower
  `persistence.snapshotIntervalSecs` to shrink the window.
- **A snapshot that fails** (a full or read-only volume) is logged as `rations-server: snapshot failed:
  <error>`, each time; the pod serves on and tries again after the next interval. Until one succeeds, a
  restart goes back to the older snapshot. The one on shutdown fails without a line.
- **When the last one was written**, and why the newest try failed, is in
  [`ClusterStatus`](#clusterstatus-and-what-to-watch) for the master and every replica (`lastSnapshotUnixMs`,
  `lastSnapshotError`) and in the [metrics](#metrics) of each pod (`rations.snapshot.last.timestamp`,
  `rations.snapshot.failures`). The alert `RationsSnapshotFailing` tells of a failure.
- **Downgrading:** snapshots carry a history tag that older servers cannot read; delete the volume's
  snapshots before going back to an older server.
- With `s3.bucket` set, S3 restores as before and local snapshots only give a faster start.

## S3 sink (deprecated)

The S3 sink (`s3.*` values, `--s3-*` flags) is deprecated and will be removed once local snapshots
replace it; until then it works unchanged, a node started with `--s3-bucket` logs a warning, and the
chart annotates its StatefulSets. Without it and without `persistence.enabled`, a partition that loses
every pod starts empty.

Credentials: put them in a Secret (`s3.existingSecret`; every key becomes an environment variable, use
the standard `AWS_*` names), or use a role for service accounts through `serviceAccount.annotations`.
They need `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and
`s3:AbortMultipartUpload` on the prefix.

**Layout.** Each master uploads under `<prefix>/<cluster>/p<n>/e<epoch>/` (empty prefix or cluster
parts are left out; the cluster defaults to the release name, `s3.clusterName` overrides):

```
.../p0/e00000000000000000001/log/00000000000000000001-00000000000000004000.seg   log entries 1..=4000
.../p0/e00000000000000000001/snap/00000000000000007312.snap                       snapshot at LSN 7312
.../slots/00000000000000000002.table                                              slot table
```

- **Segments** hold consecutive log entries, named `<first LSN>-<last LSN>.seg` padded to 20 digits. One
  is cut when `s3.segmentBytes` (8 MiB) wait or an entry has waited `s3.segmentIntervalMs` (1 s). They
  are gapless; a failed upload is retried for the same range.
- **Snapshots** every `s3.snapshotIntervalSecs` (5 min) when something was written, in the library's
  snapshot format with a checksum per shard, plus a baseline when a master starts leading. They upload
  in 8 MiB parts (S3 allows 10,000 parts, about 78 GiB); add a lifecycle rule that aborts incomplete
  multipart uploads.
- **Epochs.** Each new master term writes a baseline under a fresh epoch (one above the highest stored),
  so a failed first upload leaves the previous epoch restorable. Restore uses the newest epoch with a
  loadable baseline.
- **Slot table** (`<prefix>/<cluster>/slots/<number>.table`): which partition holds each slot, how many
  partitions there are and whether slots have moved. Each change is a new object of about 10 KB and the
  highest number counts. They are never deleted; **do not expire them with a lifecycle rule.**
- **Retention.** After a snapshot upload, once the segments have reached that snapshot, the newest
  `s3.snapshotsKept` (3) snapshots stay; older ones and every segment ending at or before the oldest kept
  snapshot's LSN are deleted. Do not add a lifecycle rule that expires objects sooner than
  `snapshotsKept x snapshotIntervalSecs`.
- **Failures.** A failed upload is retried with backoff (100 ms doubling to 5 s) and never blocks writes;
  `ClusterStatus` counts `uploadErrors` and shows `lastUploadError`. **Alert on `uploadErrors`
  increasing and on `masterLsn - lastUploadedLsn` growing.** A write is safe against losing the whole
  partition once `lastUploadedLsn` has passed its LSN. (While a snapshot that covers a log rollover
  uploads, segments are in the store but `lastUploadedLsn` waits for the snapshot: expected, no loss.)

**Restore after every pod was lost.** Nothing to do. One pod with an empty database takes the lease after
seeing it expired for a whole `leaseDurationMs`, restores while taking no requests (`ClusterStatus` shows
`restoring: true`, the pod is not ready), loads the newest snapshot that loads (a corrupt one is skipped)
and replays segments **until the first gap** (a gap is not an error; `restoreNote` says where), raises the
generation with reason `restore`, and serves. Replicas full-sync from it. A store that cannot be read, or
that holds keys of other partitions (see "Upgrade and uninstall"), is retried with backoff and the pod
stays restoring. If no snapshot loads, segments alone are replayed when
they start at LSN 1, else the partition starts empty (with a note). Loading a snapshot runs at about
290,000 records per second on 4 CPUs (1,000,000 records in about 3.5 s, `BENCHMARKS.md`), plus the download.

**Restore into a new cluster** (to move, to rebuild after losing Kubernetes, or to change `R`,
resources or namespace). The new cluster starts from the slot table in the store, so this also works after
partitions were added. `P` **must equal** the old cluster's number of partitions; with another one no pod
serves, nothing is changed, and the log of each pod names the right one (``set `partitions` to 3``): correct
it with `helm upgrade`. **After the cluster has grown by itself that is the grown number, not the one in your values.**
While the old cluster is there, read it from its slot table:

```sh
kubectl -n <ns> get configmap <release>-slots -o jsonpath='{.data.pods}' | tr ';' '\n' | grep -c .
```

**A store without a saved slot table** (no `<prefix>/<cluster>/slots/`) was written only by versions that
did not save one. An upgraded cluster saves its table by itself, as soon as all its partitions serve and every
pod in its slot table answers and runs a version that saves it (until then the log of a master says what it
waits for: `the slot table is not saved in the S3 store yet: ...`); upgrade the old cluster first if it
still runs. Otherwise `P` **must equal** the number of its partitions that
**hold slots**: partition `p<n>` of the store loads into partition `n`, and the new cluster routes keys by
`(crc32(key) mod 5040) mod P`. Look at `kubectl -n <ns> get configmap <release>-slots -o yaml` of the old
cluster first:

- **With `moved: "true"` partitions were added, and no `P` is right without that slot table.** The number
  after the raise is refused. **The number from before it is not: the cluster starts healthy, and the keys
  that moved to the new partitions are missing without a message** (grown from 2 to 3 and restored with 2, about
  a quarter of all records). So a new cluster cannot load such a store: load the data from its source.
- Without `moved`, `P` is one more than the highest number in `slots`. It may be less than `partitions`,
  if one was added and has no slots yet.

If that slot table is gone and you do not know whether partitions were ever added, load the data from its
source. To change `P`, do so too, whatever the store has. With a wrong `P` and no saved slot table:

- **If it divides the right one** (2 for 4, 3 for 6, 1 for any), **nothing detects it**: the cluster
  starts healthy without the keys of partitions `P` and up. Check `P` before the install and compare
  record counts after it (step 6).
- With any other, the masters find keys of other partitions, stay `restoring` and leave the store as it
  is.

In both cases uninstall, delete the slot table that the wrong `P` made, the objects under
`<prefix>/<cluster>/slots/` if it saved one, and the leases, and install with the right `P`. If a
cluster with a wrong `P` took writes, its uploads hold keys in the wrong partitions: restore from the
copy of step 2.
`R` may differ; keep `server.shards` the same.

1. Let the old cluster finish uploading (every partition's `lastUploadedLsn` reaches its `masterLsn`;
   stop writing first for an exact copy), then stop it. Two clusters writing to one bucket path mix
   histories.
2. Optionally copy the objects to a new prefix and restore from the copy, so the original stays a backup.
3. Create the namespace and credentials.
4. Install with `partitions` set to that `P`, the same bucket and `s3.prefix`, and
   **`s3.clusterName` set to the old cluster's name** (the old release name unless it was set), in a
   namespace or release whose `Lease` objects and slot table do not exist yet, so the first pod of each
   partition restores at once.
5. Wait for readiness; a restoring master logs `restored: snapshot <lsn> + <n> entries, recovered up to
   LSN <lsn>`.
6. Check `ClusterStatus`: each partition `lastChangeReason: restore`, `generation` 2, `restoring` false,
   `restoreNote` empty. **Generation 1 with no reason means the pod found nothing in the store**: check
   `s3.bucket`, `s3.prefix` and `s3.clusterName` (a mistyped name gives an empty, healthy-looking
   cluster). Compare record counts with your source of truth.
7. Point clients at the new Service and have them drop remembered generations: the new cluster's numbers
   are unrelated to the old cluster's.

## ClusterStatus and what to watch

`Admin/ClusterStatus` returns one entry per partition, collected from each partition's master (a pod
falls back to its own view of its own partition if the master cannot be reached; the call fails if
another partition's master cannot be reached):

```sh
grpcurl -plaintext -import-path crates/rations-proto/proto -proto rations/v1/rations.proto \
  -d '{}' <host>:50051 rations.v1.Admin/ClusterStatus
```

| Field | Meaning |
|---|---|
| `partition` | Partition number, `0` to `P - 1`. |
| `generation` | The partition's generation (see [generations](#a-cache-not-a-database-generations)). |
| `master` | Name of the master pod (on a replica, the lease holder it follows). |
| `replicas` | Every replica that reported: `node`, `lsn` (last LSN it applied), `lagMs` (how long the master has had entries it has not applied; 0 if none), `inSync`, and the replica's own `memoryUsedBytes`, `memoryProcessBytes`, `memoryLimitBytes`, `lastSnapshotUnixMs` and `lastSnapshotError` as it last reported them. |
| `masterLsn` | The master's newest log entry. |
| `lastUploadedLsn` | Everything up to this LSN is in S3. 0 if nothing yet or no sink. On a partition that has just got slots it stands still until the store has the new slot table. |
| `lastChangeReason` | Why the generation last changed: `failover` or `restore`; empty if never. |
| `lastChangeUnixMs` | When it changed, in Unix milliseconds. |
| `lastChangeLsn` | For a `restore`, the last LSN of the stored history that was recovered; 0 otherwise. |
| `uploadErrors` | How many S3 uploads failed since this master started. |
| `lastUploadError` | The latest upload error; empty if none. |
| `restoring` | True while the master loads the partition: it takes no requests and is not ready. |
| `waitingForEligibleReplica` | In a replica's local view: it has seen an expired lease and may not take it. `master` is empty until a live holder is seen. |
| `restoreNote` | What the latest restore skipped or missed (a corrupt snapshot, a gap in the log) or why it is failing; empty if clean. |
| `memoryUsedBytes` | Bytes the master has allocated and not freed. Falls when records are deleted, and again when the pod frees the room they left. |
| `memoryProcessBytes` | Resident memory of the master's process, which the system counts against the limit. It falls some time after `memoryUsedBytes`, and by less. |
| `memoryLimitBytes` | The most memory the master's process may use: `--memory-limit-bytes`, or else the memory limit of its container, as it was when the process started. |
| `writesRefused` | True while the master is nearly full and refuses calls that add data (`--memory-guard-percent`). A replica's own view never says so. |
| `memoryLogBytes` | The part of `memoryUsedBytes` that the write log takes. The guard leaves it out, and it does not fall when records are deleted. |
| `split` | On a partition that gives slots away: `to` (the partition that gets them), `step` (`COPYING`, `SWITCHING`: writes to them wait, `CLEANING`: they have moved and the records are being deleted) and `copiedLsn` (how much of this partition's log the copy has; compare with `masterLsn`). `COPYING` with `copiedLsn` 0 also while the master has not begun or, as after a failover, first has to read the slot table. Left out otherwise. |
| `memoryGuardBytes` | The data (`memoryUsedBytes` less `memoryLogBytes`) above which the master refuses new data. Left out if the guard is off or the memory limit unknown, and in a replica's own view. |
| `slots` | How many of the 5040 slots the partition holds, by the slot table of the pod that was asked: those of all partitions add up to 5040. Left out (0) while a new partition waits for its split; 5040 on a server without a slot table. |
| `cleaning` | True while the master still deletes what the partition handed over in a split, or has unused memory to free: `memoryUsedBytes` is about to fall. Also true while the master cannot read a newer slot table that the asked pod has. A replica's own view never says so. |
| `memoryCachedBytes` | The part of `memoryUsedBytes` that is freed already, but that the master's threads keep for their next allocations. The guard and the warning count it, because the process still has it. It goes up and down with the load, also when no record is added or deleted. Left out if unknown, and in a replica's own view. |
| `lastSnapshotUnixMs` | When the master wrote its newest [local snapshot](#local-snapshots-persistent-volumes), in Unix milliseconds; after a restart, when the one it loaded was written. Left out if there is none or the pod has no snapshot directory. Not about the snapshots in S3. |
| `lastSnapshotError` | Why the master's newest try to write a local snapshot failed, at most 256 bytes; left out if it did not. |

On Unix the server's jemalloc thread caches accept allocations of up to 4 KiB each, at most 16 of each
size, by default. On Linux, `memoryCachedBytes` stayed below **2 MiB** in all 30 status samples, taken at
least 100 ms apart during continuous writes to one server with a 256 MiB memory limit and the default
48 MiB guard threshold. The server had four Tokio workers and eight shards. Its 128 concurrent writers
each sent batches overwriting the same 256 records, with four indexed fields. It was measured on an Intel
Core i5-14400F, on all cores and pinned to as few as one. Other workloads and thread counts can retain
more.

A pod of a version that does not know `memoryGuardBytes`, `slots` and `cleaning` leaves them out, so a partition with
neither `slots` nor `memoryGuardBytes` may be one that an older pod reports, not one that waits for a split. If only
the partition's master is older, the pod that was asked still fills in `slots`: a partition with `slots` but neither
`memoryGuardBytes` nor `cleaning` may have a master that does not know the two, not one without a guard and at rest.

In JSON the names are camelCase and zero or empty values are left out. Only the master measures lag;
a replica's own view reports `lagMs` 0. A memory number that is left out is unknown; a replica's own
view has only its own memory and its own last snapshot, in `replicas`. A pod of an older version leaves the last
snapshot out.

**Watch:** `generation` changes (alert, then check clients); a replica not `inSync` for more than a few
minutes; a `lastSnapshotError` on the master or a replica (an [alert](#alerts) too);
`writesRefused` true (alert, then see [When a partition is full](#when-a-partition-is-full)),
and before that the warning that a partition is nearly full, in the log of its master, as the metric
`rations.partition.nearly_full` and as an [alert](#alerts) (the same section says what to do then);
`masterLsn - lastUploadedLsn` growing or `uploadErrors` increasing (S3 sink); `restoring`
staying true; pods not ready. Most of these are [metrics](#metrics) too. The health service is the standard
`grpc.health.v1.Health`: the overall status is `SERVING` only when the node is not loading its snapshot, not
restoring, and is the master, an in-sync replica, or a replica that was in sync when it lost its master (the
readiness probe), while `rations.v1.Replication` is
`SERVING` whenever the process answers, also during a load or a restore (the liveness and startup probe).

## Metrics

Every pod can send its metrics, offer them to a Prometheus that scrapes it, or both. The names, labels and values in
Prometheus are the same, and so are the [alert rules](#alerts). Both are off by default. Use only one of them for
the same Prometheus: the series would be the same ones there, written from two sides.

### Send the metrics

The pods send OpenTelemetry metrics by OTLP over HTTP, to an OpenTelemetry collector or straight to a
Prometheus that takes OTLP. To turn it on, name the full URL of the receiver:

```sh
helm upgrade rations deploy/helm/rations --namespace rations --reuse-values \
  --set metrics.otlpEndpoint=http://otel-collector.monitoring:4318/v1/metrics
```

- **With a collector**: its `otlp` receiver with the `http` protocol, by default on port 4318 at `/v1/metrics`.
- **With Prometheus** 3: start it with `--web.enable-otlp-receiver`; the URL is
  `http://<prometheus>:9090/api/v1/otlp/v1/metrics`. Pods that only send are not scrape targets, so there is no `up` for them.
- **The pods restart once**, one at a time per partition, when the endpoint is set, changed or removed.
- **A NetworkPolicy** that limits what the pods may reach must let them out to the receiver.
- **A token or another header** goes into the variable `OTEL_EXPORTER_OTLP_HEADERS` (`name=value`, separated by commas),
  with `extraEnv` and a Secret.
- **A receiver that is away does no harm.** The pod starts, answers and stops as without it; what it could not send
  is not sent later, but the counters go on. Its log says once that metrics do not reach the receiver, and once when they do
  again. A stop waits for at most 2 s for the last metrics.
- **Who sends**: `service.name` is the full name of the release, `service.namespace` the namespace,
  `service.instance.id` the pod and `service.version` the version of the server. Prometheus makes the labels
  `job="<namespace>/<release>"` and `instance="<pod>"` of them. The variables `OTEL_SERVICE_NAME` and
  `OTEL_RESOURCE_ATTRIBUTES` of `extraEnv` replace what the chart sets. Without the chart the name is `rations-server`.

### Let Prometheus scrape the metrics

With a scrape port every pod of every partition answers `GET /metrics` in the text format of Prometheus:

```sh
helm upgrade rations deploy/helm/rations --namespace rations --reuse-values --set metrics.scrapePort=9464
```

Prometheus has to find the pods itself, because no Service names the port. This scrape config finds those of all
releases in all namespaces that it may list pods in:

```yaml
scrape_configs:
  - job_name: rations
    kubernetes_sd_configs:
      - role: pod
    relabel_configs:
      # The container port `metrics` of the data pods.
      - source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_name, __meta_kubernetes_pod_container_port_name]
        regex: rations;metrics
        action: keep
      # <namespace>/<release>, and the pod.
      - source_labels: [__meta_kubernetes_namespace, __meta_kubernetes_pod_label_app_kubernetes_io_instance]
        separator: /
        target_label: job
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: instance
```

With the Prometheus Operator a `PodMonitor` does the same. Give it the labels that the `podMonitorSelector` of your
Prometheus asks for:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: rations
  namespace: rations                # that of the release
  labels: {release: prometheus}
spec:
  selector:
    matchLabels: {app.kubernetes.io/name: rations}
  podMetricsEndpoints:
    - port: metrics
      relabelings:
        - sourceLabels: [__meta_kubernetes_namespace, __meta_kubernetes_pod_label_app_kubernetes_io_instance]
          separator: /
          targetLabel: job
        - sourceLabels: [__meta_kubernetes_pod_name]
          targetLabel: instance
```

- **Keep `job` and `instance` as they are here.** The alerts tell two clusters apart by `job`. They are also what the
  pods send, unless `fullnameOverride` is set: then `job` has the release here and the full name there.
- **The pods restart once**, one at a time per partition, when the port is set, changed or removed.
- **The port has no login and no TLS.** With `networkPolicy.enabled` it is closed until `networkPolicy.allowMetricsFrom`
  names the Prometheus (see [Install](#install)).
- **While a pod starts and loads its snapshot** it answers 503, so `up` is 0 for it. Another path gets 404 and another
  method 405.
- **A client that sends nothing or does not read** holds up no call, and no other scrape while fewer than 32 connections
  to the port are open. Each connection has one request and ends after at most 10 s.
- **A pod holds at most 32 connections to the port at once**, and no setting changes that. It closes each further one at
  once without an answer. While others hold all 32, the scrapes of Prometheus fail too and `up` is 0, but calls over gRPC
  go on. Let only Prometheus reach the port, with `networkPolicy.allowMetricsFrom`.
- **The controller** of `autoGrow` has no metrics.

### What is measured

All metrics named `rations.*` have the attribute `rations.partition` (in Prometheus `rations_partition`). "Master only" means
that the other pods of the partition do not report the metric. A number that is unknown, such as the limit of a pod
without a memory limit, is not reported. They are read when they are sent or scraped; the names in Prometheus are those of its
default translation.

| Metric | In Prometheus | Kind, unit | Meaning |
|---|---|---|---|
| `rations.partition.data.usage` | `rations_partition_data_usage_bytes` | up-down counter, `By` | The pod's data: live bytes less the write log. The memory guard judges by it. |
| `rations.partition.data.limit` | `rations_partition_data_limit_bytes` | up-down counter, `By` | The data above which the pod refuses new data as a master. |
| `rations.partition.nearly_full` | `rations_partition_nearly_full` | gauge | Master only. 1 while the partition is [nearly full](#when-a-partition-is-full), else 0. Not reported while the master restores, without a guard or a known memory limit, or with `server.memoryWarnPercent: 0`. |
| `rations.partition.cleaning` | `rations_partition_cleaning` | gauge | Master only. 1 while the partition has memory to free, as `cleaning` in `ClusterStatus`, else 0; at most about a second behind. Not reported where `rations.partition.nearly_full` is not. |
| `rations.log.usage` | `rations_log_usage_bytes` | up-down counter, `By` | Memory of the write log. |
| `process.memory.usage` | `process_memory_usage_bytes` | up-down counter, `By` | Resident memory of the process. |
| `rations.memory.limit` | `rations_memory_limit_bytes` | up-down counter, `By` | The most memory that the process may use. |
| `rations.write.refusals` | `rations_write_refusals_total` | counter, `{call}` | Calls that the pod refused because the partition is nearly full, 0 from the start. A call that several partitions refuse counts on each, and one that creates an index or a collection may count twice while the slot table changes. Writes with `NONE` acks count although their caller is not told; in a `WriteBatch` with `NONE`, each message does. |
| `rations.snapshot.last.timestamp` | `rations_snapshot_last_timestamp_seconds` | gauge, `s` | When the pod wrote its newest [local snapshot](#local-snapshots-persistent-volumes), in seconds since the Unix epoch; after a restart, when the one it loaded was written. Not reported while there is none or without a snapshot directory. |
| `rations.snapshot.failures` | `rations_snapshot_failures_total` | counter, `{snapshot}` | Local snapshots of the interval that failed since the pod started, 0 from the start. Not reported without a snapshot directory. |
| `rations.partition.leader` | `rations_partition_leader` | gauge | 1 on the pod that leads the partition, also while it restores; else 0. |
| `rations.partition.generation` | `rations_partition_generation` | gauge | Master only. The [generation](#a-cache-not-a-database-generations). |
| `rations.replication.lag` | `rations_replication_lag_seconds` | gauge, `s` | Master only. How long the master has had writes that a replica has not applied; `rations.replica` names the replica. |
| `rations.replication.in_sync` | `rations_replication_in_sync` | up-down counter, `{replica}` | Master only. Replicas in sync. |
| `rations.partition.slots` | `rations_partition_slots` | up-down counter, `{slot}` | Master only. Slots of the partition, by this pod's slot table. |
| `rations.split.active` | `rations_split_active` | gauge | Master only. 1 while the partition gives slots away; `rations.split.step` is `copying`, `switching` or `cleaning`. Not reported otherwise. |
| `rations.s3.upload.errors` | `rations_s3_upload_errors_total` | counter, `{error}` | Master only, with a bucket (deprecated). Failed uploads. |
| `rations.s3.upload.lag` | `rations_s3_upload_lag` | up-down counter, `{entry}` | Master only, with a bucket (deprecated). Log entries that are not in the store yet: `masterLsn` less `lastUploadedLsn`. |
| `rpc.server.call.duration` | `rpc_server_call_duration_seconds` | histogram, `s` | How long the calls of clients took, on the pod that they called, to the end of the reply. |

The histogram has the attributes of the OpenTelemetry conventions: `rpc.system.name` (`grpc`), `rpc.method` (such as
`rations.v1.Rations/HashSet`; `_OTHER` for one that the server does not have), `rpc.response.status_code` (such as `OK` or
`RESOURCE_EXHAUSTED`) and, for a failure, `error.type` with the same text. A call that its client gave up, or whose
deadline passed, counts as `CANCELLED`. Calls between pods and health probes are not in it.

### Alerts

[`deploy/alerts/rations.yaml`](../deploy/alerts/rations.yaml) has rules for Prometheus:

- `RationsPartitionNearlyFull` (warning): a partition was nearly full for 1 minute. The text says whether to raise
  `partitions` or to wait for memory that is being freed.
- `RationsWritesRefused` (critical): a partition refused calls that add data within the last 5 minutes.
- `RationsSnapshotFailing` (warning): a [local snapshot](#local-snapshots-persistent-volumes) of a pod failed within the
  last 15 minutes. With a snapshot interval above 15 minutes it ends between two failures.
- `RationsNoMetrics` (warning): there were no metrics of any pod of a partition for 5 minutes. It ends when there are
  again, or one day after the last metric.

To load them:

- **Prometheus**: copy the file next to its configuration and name it under `rule_files`.
- **Prometheus Operator**: put the `groups` of the file under `spec` of a `PrometheusRule`, with the labels that the
  `ruleSelector` of your Prometheus asks for:

  ```sh
  { printf '%s\n' 'apiVersion: monitoring.coreos.com/v1' 'kind: PrometheusRule' \
      'metadata: {name: rations, labels: {release: prometheus}}' 'spec:'
    sed 's/^/  /' deploy/alerts/rations.yaml; } | kubectl -n monitoring apply -f -
  ```

- **A Prometheus that scrapes a collector** needs `honor_labels: true` in the scrape config of the collector. Without it
  `job` is that of the collector for every cluster, and the alerts mix the clusters up.
- **After `helm uninstall`** `RationsNoMetrics` fires for a day, unless you silence it. A cluster that never had metrics
  fires nothing.

`make alerts-test` tests the rules, also with a real server that is filled until it refuses writes.

## Known limits

- **No TLS and no authentication.** Use network policies; the internal calls are trusted like every other.
- **Partitions are only added, never removed**, and a new one takes keys from one other only (see
  [Add a partition](#add-a-partition)).
- **[Growing by itself](#let-the-cluster-grow-by-itself) does not help a partition whose data is mostly one key or
  suggestion dictionary**, because that cannot be split:
  - Growth stops for that partition once a split did not help. It counts again after it was below the threshold once, or
    when it held more than a tenth of the guard's threshold above what it held then for 60 s.
  - Such data that swings around the threshold adds one partition per swing, up to the maximum.
  - If the partition was at 90% of the guard's threshold or more after the split, it never gets that far above it, because
    it refuses new data first. Another full partition still makes the cluster grow, if it is about as full (at most a tenth of
    the guard's threshold less). A less full one waits.
- **No global snapshots across partitions.**
- **Reads may miss the last writes while a partition has no master**, because a replica answers them. Nothing in the
  answer says so; the [generation](#a-cache-not-a-database-generations) rises when the new master leads.
- **A call that a client sent to a pod which then falls silent can end at the client's time limit.** The pods notice a
  silent pod among themselves, but the client's own connection to it only breaks later, and one deadline covers
  all tries of a call. A pod that dies or closes its connections is not affected: the client tries another one at once.
- **One region** per cluster.
- **The port for Prometheus has no TLS and no login**, and answers only in the text format, without compression (see
  [Let Prometheus scrape the metrics](#let-prometheus-scrape-the-metrics)).
- Collection and index creation and drop go to every partition and are idempotent; one that fails on some
  partitions leaves the others changed until the client retries.
- Returned fields of a record can come in different orders on different replicas; compare by name or
  ask for an explicit field list.
- Each pod hides due records by its own clock, so a replica whose clock is ahead, or that is behind, does not
  show a record whose expiry passed until the master's `Persist` or `Expire` arrives. It does not lose the
  record: a replica frees the memory of expired records only when its master's clock says that they are due,
  so one that is cut off from its master frees none. A partition that is still being filled by a split
  keeps them until the keys have moved, with `s3.bucket` until the store has the new slot table too.
- If the clock of a new master is behind that of the one before, a replica may have removed a record that the new
  master still has. When the master extends or changes it, the replica does a full sync, and its log says
  `the log changes a record that is missing here`. Keep the clocks of the nodes in sync (NTP) and this is rare.
- Under a master of a version that does not send its clock, as during an upgrade, a replica removes due
  records by its own clock, and may lack a record whose expiry was extended while it was behind until
  its next full sync. Log segments that such a version wrote to S3 do not tell a new record from a change
  of an expired one: a restore that replays them can lose a hash that was written again after it expired.
- A `NONE` write can be overtaken by a later `LEADER` or `ALL` write.
- A restore or full sync loads about 290,000 records per second, plus the time to download the snapshot
  (about 0.05 MiB per 1,000 records), so a partition of tens of millions of records takes minutes.
