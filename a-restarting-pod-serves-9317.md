---
status: started
with: ahmetasik
group: 7-fast-recovery-afb1
groupTitle: 7. Fast recovery when pods go down
---
# 7.5 Faster start from a snapshot

> A restarting pod serves reads while it loads, or loads in parallel, and a replica that was behind resumes from its log instead of a full sync.
