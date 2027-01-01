.PHONY: help build test test-changed lint fmt-check docs dictionaries notices soak soak-measure bench bench-grpc scaling-test go-build go-test go-client-tools go-client-proto go-client-proto-check go-client-test
.PHONY: playground-local playground playground-up playground-status playground-test playground-down
.PHONY: docker-smoke helm-test grow-test alerts-test e2e failover-test drain-test

# AgentX worktrees are short-lived; incremental caches there grow to tens of GB.
ifneq (,$(findstring /.agentx/worktrees/,$(CURDIR)))
export CARGO_INCREMENTAL := 0
endif

help: ## List local commands
	@awk 'BEGIN {FS = ":.*## "} /^[a-z][a-z0-9-]*:.*## / {printf "  %-20s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build the Rust workspace
	cargo build --locked --workspace

test: ## Run all tests of the workspace (faster with cargo-nextest: cargo install --locked cargo-nextest)
	@scripts/run-tests.sh

test-changed: ## Run only the tests that a change since they last passed can break; none without a change
	@scripts/run-tests.sh --changed

lint: ## Check formatting, Clippy and the API docs; warnings are errors
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
	RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps

fmt-check: ## Check Rust formatting only
	cargo fmt --all --check

docs: ## Generate workspace API documentation
	RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps

dictionaries: ## Download the Japanese and Korean dictionaries (once) and print their folder
	@scripts/dictionary.sh

notices: ## Write THIRD-PARTY-NOTICES.txt again, after a change of Cargo.lock (needs python3)
	python3 -I scripts/license-notices.py

RUNS ?= 100
SEED ?= 1

soak: ## Split partitions under load while pods die, one run per seed (RUNS=100, SEED=1 is the first seed)
	@scripts/split-soak.sh $(RUNS) $(SEED)

soak-measure: ## Measure what a split costs, for docs/BENCHMARKS.md (RATIONS_SOAK_RECORDS, RATIONS_SOAK_CALM_SECS)
	@scripts/split-soak.sh --measure

bench: ## Benchmark the library engine (hash_set, search, aggregation); criterion reports go to target/criterion
	cargo bench --locked -p rations --bench engine

bench-grpc: ## Benchmark the typed gRPC calls (HashSet, HashSetMany, Search, Aggregate, cursors) on one pod and a cluster (loopback; RATIONS_BENCH_SIZE, _SECS, _CLIENTS, _CONNECTIONS, _PARTITIONS)
	cargo bench --locked -p rations-server --bench grpc

scaling-test: ## Measure calls per second over cores and partitions, on a server and client machines over SSH (SERVER, CLIENTS, SERVER_ADDR; `local` is this PC)
	@deploy/scaling/run.sh

go-build: ## Build the native library the Go module links (target/release/librations_ffi.a)
	cargo build --locked --release -p rations-ffi

go-test: go-build ## Test the Go library (needs Go and a C compiler)
	cd go && go vet ./... && go test ./...

# The Go client (go/client) is its own module without cgo. Its protobuf code is generated from
# crates/rations-proto/proto with the protoc the proto crate builds with, and plugins pinned here.
GO_CLIENT_TOOLS := $(CURDIR)/go/client/.bin
PROTOC_GEN_GO_VERSION := v1.36.10
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2

go-client-tools: ## Install the pinned protoc plugins for the Go client into go/client/.bin (needs Go)
	GOBIN=$(GO_CLIENT_TOOLS) go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	GOBIN=$(GO_CLIENT_TOOLS) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

go-client-proto: go-client-tools ## Regenerate go/client/pb from the proto file
	protoc="$$(cargo run --locked -q -p rations-proto --example protoc_path)" && \
	PATH="$(GO_CLIENT_TOOLS):$$PATH" "$$protoc" -I crates/rations-proto/proto \
		--go_out=go/client --go_opt=module=github.com/zinde-ai/rations/go/client \
		--go-grpc_out=go/client --go-grpc_opt=module=github.com/zinde-ai/rations/go/client \
		crates/rations-proto/proto/rations/v1/rations.proto

go-client-proto-check: go-client-proto ## Fail if the checked-in go/client/pb is not what the proto file generates
	git diff --exit-code -- go/client/pb
	@test -z "$$(git ls-files --others --exclude-standard go/client/pb)" || { echo "go/client/pb has untracked files"; exit 1; }

go-client-test: ## Test the Go client against real rations-server pods (builds the server first; needs Go)
	cargo build --locked -p rations-server --bin rations-server
	cd go/client && RATIONS_SERVER_BIN="$(CURDIR)/target/debug/rations-server" go vet ./... && \
		RATIONS_SERVER_BIN="$(CURDIR)/target/debug/rations-server" go test -count=1 ./...

PLAYGROUND_LOCAL_LISTEN ?= 127.0.0.1:8787

playground-local: ## Launch the playground without Kubernetes (one real in-memory server) at http://127.0.0.1:8787
	cargo run --locked -p rations-playground --example local -- "$(PLAYGROUND_LOCAL_LISTEN)"

playground: playground-up ## Start the playground and print its URL

playground-up: ## Start or update the local playground
	@deploy/playground/up.sh

playground-status: ## Show playground pods and URL
	@deploy/playground/status.sh

playground-test: ## Start, exercise and tear down the playground
	@deploy/playground/test.sh

playground-down: ## Remove the playground namespace (DELETE_CLUSTER=1 also removes the cluster)
	@deploy/playground/down.sh

docker-smoke: ## Smoke-test the server image
	@deploy/docker-smoke.sh

helm-test: ## Test the Helm chart
	@deploy/helm/test.sh

grow-test: ## Let a cluster grow under load while pods die (needs KUBE_CONTEXT and IMAGE)
	@deploy/helm/grow.sh

alerts-test: ## Test the Prometheus alerts, also with a real server (needs docker or promtool and prometheus)
	@deploy/alerts/test.sh

e2e: ## Run the Kubernetes end-to-end suite
	@deploy/e2e/run.sh

failover-test: ## Measure how long writes and reads fail when a master is killed, deleted or drained, on a kind cluster of its own (RUNS=5)
	@deploy/failover/run.sh

drain-test: ## Drain every node in turn and check that no partition loses its data, on a kind cluster of its own
	@deploy/helm/drain.sh
