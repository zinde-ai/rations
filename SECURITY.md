# Security policy

## Reporting a problem

Please report a vulnerability in private, so that a fix can be ready before the problem is public. Use
[GitHub's private vulnerability reporting](https://github.com/zinde-ai/rations/security/advisories/new)
on this repository. Do not open a public issue or pull request for it.

Say which version or commit you used, how to reproduce the problem, and what an attacker gains. You can expect an
answer within a week.

## What is covered

The latest commit of the default branch. Rations has no released versions yet.

## Know before you deploy

`rations-server` speaks gRPC without authentication or encryption of its own. Run it inside a network that you
trust, such as a Kubernetes cluster with network policies, and do not expose its ports to the internet. The
playground (`rations-playground`) is a developer tool and is not meant to be reachable by untrusted users.
