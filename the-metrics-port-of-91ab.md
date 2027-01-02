---
status: started
with: ahmetasik
---
# Limit open connections on the metrics port

> The metrics port of a pod holds only a small, fixed number of connections at once, so that whoever can reach it cannot use up the open files or memory that the server shares with its gRPC port.

Today the metrics port of a pod takes every connection and keeps each for up to 10 s, so very many clients could use up the open files or the memory that the pod shares with its gRPC port. After this change the port holds at most 32 connections at once. One more is closed at once without an answer, and as soon as a connection ends its place is free again. Calls of clients over gRPC go on working however many connect to the metrics port. A usual scrape, also by several Prometheus servers at once, works as before. The metrics, their names, the text format, the gRPC port and the OTLP push stay as they are.

## Done when

- [ ] When 100 clients connect to the metrics port and send nothing, at most 32 of the connections stay open. The server closes the others within 2 s, without an HTTP answer (the client sees the end of the connection or a reset). Test: `no_more_than_32_connections_stay_open` in crates/rations-server/tests/metrics_scrape_silent.rs. It fails without the change, because all 100 stay open for 10 s.
- [ ] With the server process limited to 256 open files and 400 silent clients connecting to the metrics port, a new gRPC connection made right after that is accepted and its `HashSet` call succeeds within 2 s. Test: `many_scrapers_leave_open_files_for_calls` in the same file. It fails without the change, because the process runs out of open files.
- [ ] Once the connections that filled the port have ended, `GET /metrics` answers 200 with the metrics again. This holds when the clients hang up (within 2 s), and when silent clients stay connected and the server ends them after its 10 s (within 15 s of the connects). Test: `the_metrics_are_back_when_the_others_have_ended` in the same file. It first checks that a further connection is closed while the port is full.
- [ ] Eight clients that ask for `GET /metrics` at the same time, several rounds in a row, each get 200 with the full metrics every time. Test: `several_prometheus_servers_scrape_at_once` in crates/rations-server/tests/metrics_scrape.rs. This one also passes before the change. The existing tests in metrics_scrape.rs, metrics_scrape_answers.rs, metrics_scrape_push.rs and metrics_scrape_silent.rs pass unchanged.

## Not included

- A flag, environment variable or Helm value for the limit.
- A limit on connections or open files for the gRPC port.
- A limit for each client address, or a login or TLS for the metrics port.
- A log line or a metric for connections that were closed because the port was full.
- Changing the 10 s that a connection may last, or how large a request may be.
- Sharing one copy of the metrics text between connections.
- Any change to the metrics, their names, the text format, the OTLP push or the Helm chart.

## Assumed

- Decision: the limit is 32 connections for each pod. A scrape is short and only a few Prometheus servers ask at once, so 32 leaves much room. It is also small next to the open files of a process, and it leaves room for the 23 silent or deaf clients that an existing test holds open while it scrapes.
- Decision: the limit is a fixed constant in the code, next to the 10 s limit, and not a setting. The idea asks for a fixed number, and nobody needs another one so far.
- Decision: a connection above the limit is accepted and closed at once, without an HTTP answer. If it waited instead, a queue of silent clients could block the port for minutes, because each batch of 32 may take 10 s. Closing at once frees the port after at most 10 s, unless new clients take the places again, and Prometheus sees the failed scrape right away. A 503 answer would need more work and time for each connection that is too many, which is what the limit should avoid.
- Decision: while others hold all 32 places, scrapes fail too. The limit protects the server and its gRPC calls, and does not promise a place to Prometheus. Who may reach the port is for the NetworkPolicy to say. docs/SPEC.md and docs/OPERATIONS.md now say that a silent client holds up no other scrape; the builder corrects this to hold only while fewer than 32 connections are open.
- A connection keeps its place until it is closed, also when it ends by the 10 s limit or the client goes away. The place is taken without waiting, so that the port goes on accepting and closing. A tokio semaphore does this, as in call_limit.rs; no new package is needed.
- The builder records the decisions in docs/DECISIONS.md next to the other ones about the scrape port, puts the rule in the metrics part of docs/SPEC.md and in docs/OPERATIONS.md, "Let Prometheus scrape the metrics", and adds the new tests to the metrics row of docs/FEATURES.md.
- The test for C2 sets the limit of open files only for the server it starts, such as with `ulimit -n 256` in a shell that then becomes the server. It changes nothing else on the machine.
- The test command is the one in agentx.config.json. It runs every test that the change can break. `make lint` and the whole `make test` must also pass before the merge.
