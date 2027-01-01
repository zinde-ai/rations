---
status: later
title: 7.3 Fast master handover
group: 7-fast-recovery-afb1
groupTitle: 7. Fast recovery when pods go down
after:
  - measure-failover-on-the-d8a5
---
Writes are back within a target time after a master goes away, through a shorter safe Lease or a handover that does not wait for the Lease to run out, and never with two masters.
