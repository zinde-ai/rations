---
title: Rations servers listen only on a private address, except the metrics
  port, which the chart binds to 0.0.0.0 inside the pod
kind: decision
files:
  - deploy/helm/rations/templates/_partition.tpl
  - deploy/helm/rations/templates/network-policy.yaml
  - docs/OPERATIONS.md
agents:
  - planner
  - builder
  - reviewer
  - security-reviewer
date: 2027-01-02
---
Rations has no login or encryption, so its gRPC and other ports must stay on a private address. The metrics port is plain HTTP with no login either, but the chart sets RATIONS_METRICS_LISTEN to 0.0.0.0:<port> and no Service names it, so only NetworkPolicy peers can reach it. Keep that port out of every Service.
