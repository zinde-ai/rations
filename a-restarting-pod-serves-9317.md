---
status: started
with: ahmetasik
group: 7-fast-recovery-afb1
groupTitle: 7. Fast recovery when pods go down
---
# Load snapshots in parallel and resume after a failover

> A restarting pod serves reads while it loads, or loads in parallel, and a replica that was behind resumes from its log instead of a full sync.
