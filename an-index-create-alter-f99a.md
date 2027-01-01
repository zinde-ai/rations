---
status: later
title: 5.1 Make index changes safe across partitions
group: 5-index-in-5713
groupTitle: 5. Index in the same partition
---
An index create, alter or drop that fails half-way is finished or undone by the cluster, not by the client sending it again.
