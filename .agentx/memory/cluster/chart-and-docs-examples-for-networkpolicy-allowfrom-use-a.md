---
title: Chart and docs examples for networkPolicy.allowFrom use a narrow address
  range outside the cluster, never a broad private range like 10.0.0.0/8
kind: decision
files:
  - docs/OPERATIONS.md
  - deploy/helm/rations/values.yaml
agents:
  - docs-writer
  - builder
  - reviewer
  - security-reviewer
date: 2027-01-01
---
The user asked for this because a range that covers pod addresses could let every pod connect past the policy. Examples must say the range must not cover pod addresses.
