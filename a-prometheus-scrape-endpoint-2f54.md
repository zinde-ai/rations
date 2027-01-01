---
status: started
with: ahmetasik
group: 1-easy-install-26c7
groupTitle: 1. Easy install on Kubernetes
---
# Serve the metrics for Prometheus to scrape

> A Prometheus scrape endpoint stands next to the OTLP push, with the same metric names.

Today a pod can only send its metrics to a receiver (the OTLP push). After this change every pod can also offer them at `/metrics`, on a port of its own, so that an ordinary Prometheus can fetch them. The names, labels and values are the ones that Prometheus already shows for the push, so the alert rules work with both. It is off by default. You turn it on with one Helm value or one server flag, alone or together with the push. The chart test gets a step that runs a real Prometheus in the cluster, scrapes the pods and sees an alert of `deploy/alerts` fire.

## Done when

- [ ] With `--metrics-listen <ip:port>` (or `RATIONS_METRICS_LISTEN`) the server answers `GET /metrics` on that address with status 200, content type `text/plain; version=0.0.4` and valid Prometheus text. After one client call on a master with a snapshot directory and a known memory limit, the answer has the metrics that this pod can report, under exactly the names in the "In Prometheus" column of the Metrics table in `docs/OPERATIONS.md`. Every `rations_*` series has the label `rations_partition`. Counters have the type `counter`, up-down counters and gauges the type `gauge`. A metric that is unknown for this pod is left out. Test: `a_pod_serves_its_metrics_to_prometheus` in `crates/rations-server/tests/metrics.rs`.
- [ ] `rpc_server_call_duration_seconds` is a correct Prometheus histogram: the `_bucket` counts add up from one bound to the next, the `le="+Inf"` bucket equals `_count`, there is a `_sum`, and the labels are `rpc_system_name`, `rpc_method`, `rpc_response_status_code` and, for a failed call, `error_type`. Quotes, backslashes and line breaks in a label value are escaped. Test: `the_scraped_histogram_adds_up` in `crates/rations-server/tests/metrics.rs`, and a unit test for the escaping next to the code.
- [ ] Scrape and push work at the same time: with both `--metrics-listen` and `--metrics-otlp-endpoint`, a counter such as the write refusals has the same value in the scrape and at the collector, and two scrapes in a row both give the full totals, not only the change since the last one. Without `--metrics-listen`, or with an empty value, no further port is opened. Test: `scrape_and_push_give_the_same_numbers` in `crates/rations-server/tests/metrics.rs`.
- [ ] While the server still loads its snapshot, `GET /metrics` answers 503. Another path answers 404 and another method on `/metrics` answers 405. An address that is not valid or already in use stops the start with an error that names `--metrics-listen`. Tests: `metrics_are_unavailable_while_a_snapshot_loads`, `only_get_metrics_is_answered` and `a_metrics_address_that_cannot_be_used_stops_the_start` in `crates/rations-server/tests/metrics.rs`.
- [ ] A client that connects to the metrics port and sends nothing, or does not read its answer, holds up neither another scrape, nor a gRPC call, nor the stop of the server. Test: `a_silent_scraper_holds_up_nothing` in `crates/rations-server/tests/metrics.rs`.
- [ ] With the Helm value `metrics.scrapePort` set (default 0: off), the pods of every partition get a container port named `metrics` and `RATIONS_METRICS_LISTEN=0.0.0.0:<port>`, also in the template that the controller uses for added partitions. No Service gets the port. With 0, an empty value, or values of an older release that lack it, the StatefulSets are the same as before. A value that is not a whole number from 1 to 65535, or that equals `port`, is refused with a message that names `metrics.scrapePort`. Test: new render checks in `deploy/helm/test.sh` and `deploy/helm/check_render.py` (`make helm-test`).
- [ ] With `networkPolicy.enabled` and a scrape port, the metrics port is open only to the peers in the new list `networkPolicy.allowMetricsFrom`, and those peers do not get the gRPC port by it. If the list is empty, the port stays closed and the notes after the install say so. The rule for the gRPC port does not change. Test: new cases in `deploy/helm/network_policy_test.py` (run by `make helm-test`).
- [ ] In the cluster part of `deploy/helm/test.sh` (with `KUBE_CONTEXT` and `IMAGE`), a real Prometheus that finds the pods with the scrape config from `docs/OPERATIONS.md` and loads `deploy/alerts/rations.yaml` unchanged in its rules shows `up == 1` for every data pod, with `job` as `<namespace>/<release>` and `instance` as the pod. Every rule is evaluated without an error, and `RationsPartitionNearlyFull` fires for partition 0 after the pod is filled above a low `server.memoryWarnPercent`. Test: the new step "Prometheus scrapes the pods and the alerts run on it" in `deploy/helm/test.sh`.

## Not included

- A PodMonitor, ServiceMonitor or PrometheusRule object in the chart. The guide shows an example to copy instead.
- Metrics of the controller pod.
- New metrics, other names, or other alert thresholds.
- TLS or a login for the metrics port.
- The OpenMetrics format, compression, exemplars and the extra series `target_info`.
- A Grafana dashboard.
- Any change to the OTLP push or its settings.
- Tasks 1.3, 5.2 and 7.4 of the list that this task comes from.

## Assumed

- Decision: the scrape endpoint stands next to the push and replaces nothing. Reason: on 2025-style owner entries in `docs/DECISIONS.md` (owner, 2026-12-25) metrics leave a pod by push only; this task asks for the scrape as well. Keep that entry, and record the addition as asked for by the owner in this task.
- Decision: it is off by default. Reason: the push is off by default too, an upgrade then restarts no pod, and no port without a login opens unasked.
- Decision: the metrics have a port of their own and plain HTTP, and no Service names it. Reason: Prometheus scrapes each pod directly, a client Service that is open to the outside must not show the metrics, and a NetworkPolicy can treat the two ports differently.
- Decision: the Helm setting is one value, `metrics.scrapePort`, and the examples use 9464. Reason: one value turns it on, and 9464 is the usual port of OpenTelemetry's Prometheus exporters.
- Decision: `networkPolicy.allowMetricsFrom` is a list of its own. Reason: a Prometheus needs no right to read or write data. Examples use a namespace and pod selector, never a broad private address range.
- Decision: `job` and `instance` come from the scrape config in the guide (relabeling from the namespace, the release label and the pod name), not from the endpoint. Reason: Prometheus sets these two itself, and the alerts then tell two clusters apart as they do with the push. The guide shows it for a plain Prometheus and as a PodMonitor for the Prometheus Operator.
- Decision: during the load of a snapshot the endpoint answers 503. Reason: there are no numbers yet, and an empty answer with 200 would look healthy. The port is bound before the load, so a used port is found out at once.
- Decision: the text format is written in our own code from the numbers that the OpenTelemetry library collects, with one set of instruments for both ways. The HTTP side uses a library that is already in `Cargo.lock`, such as `axum`, which the playground uses. No crate that is new to `Cargo.lock` is added. Reason: the amount of code is small, and both ways cannot drift apart. The new direct dependency is explained in the pull request.
- The label for the OpenTelemetry scope is not added, because Prometheus does not add it to pushed metrics by default.
- The expressions of the alert rules stay as they are. Only the comments and texts in `deploy/alerts/rations.yaml` that say the pods are not scraped, or only send, are corrected.
- These docs change with the code: "Metrics", "Alerts", "Known limits", the NetworkPolicy part and both settings tables in `docs/OPERATIONS.md`, the Metrics entry in `docs/SPEC.md`, the metrics row in `docs/FEATURES.md`, and the picks in `docs/DECISIONS.md`.
- The cluster step of the chart test needs helm, kubectl and a kind cluster. `helm` is not on the PATH of this machine, although docker and kind are. If the builder cannot run that step, the report must say that C8 was not run.
