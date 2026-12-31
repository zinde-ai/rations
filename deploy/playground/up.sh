#!/usr/bin/env bash
# Starts the playground platform in one command: a local Kubernetes
# (minikube by default), MinIO, the rations chart (P partitions x R pods) and the playground
# (web UI and API), then prints the URL.
#
#   deploy/playground/up.sh
#
# Needs: bash, docker, minikube (or kind with CLUSTER_TOOL=kind), kubectl (minikube can supply
# one), and either helm or docker (then the alpine/helm image renders the chart). The first run builds the images (about ten minutes),
# later runs reuse Docker's cache. Options are environment variables, see docs/PLAYGROUND.md
# and deploy/playground/lib.sh. Running it again on a running platform updates it in place.
#
# NO AUTHENTICATION: the playground can delete every pod. Use it only in a local cluster.
set -Eeuo pipefail
# shellcheck source=deploy/playground/lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

trap 'echo "playground: up.sh failed (line $LINENO): $BASH_COMMAND" >&2' ERR

need docker
need "$CLUSTER_TOOL"
# The chart takes the image as repository and tag: a tag is required.
for img in "$SERVER_IMAGE" "$PLAYGROUND_IMAGE"; do
  case "${img##*/}" in *:*) ;; *) die "image '$img' needs an explicit tag (name:tag)" ;; esac
done
[ "$CLUSTER_TOOL" = minikube ] || need kubectl

# ---------------------------------------------------------------- 1. images

build_target() { # target image
  local ca_dir status=0
  ca_dir="$(mktemp -d -t rations-ca.XXXXXX)"
  if [ -n "$BUILD_CA_FILE" ]; then cp "$BUILD_CA_FILE" "$ca_dir/ca.pem"; fi
  docker build -f "$here/Dockerfile" --build-context "ca=$ca_dir" --target "$1" -t "$2" "$root" || status=$?
  rm -rf "$ca_dir"
  return "$status"
}

if [ "$SKIP_BUILD" != 1 ]; then
  log "building the images (SKIP_BUILD=1 reuses existing ones)"
  build_target server "$SERVER_IMAGE"
  build_target playground "$PLAYGROUND_IMAGE"
fi
for img in "$SERVER_IMAGE" "$PLAYGROUND_IMAGE"; do
  docker image inspect "$img" >/dev/null 2>&1 || die "image $img does not exist (build it or unset SKIP_BUILD)"
done
docker image inspect "$MINIO_IMAGE" >/dev/null 2>&1 || docker pull "$MINIO_IMAGE"

# ---------------------------------------------------------------- 2. cluster

start_minikube() {
  local args=(start -p "$PROFILE" --driver=docker --cpus="$CPUS" --memory="$MEMORY_MB" --disk-size="$DISK_SIZE")
  if [ -n "$K8S_VERSION" ]; then args+=(--kubernetes-version="$K8S_VERSION"); fi
  # shellcheck disable=SC2206
  args+=($MINIKUBE_ARGS)
  if [ "$RESTRICTED_SANDBOX" != 1 ]; then
    minikube "${args[@]}"
    return
  fi
  # Where Docker itself runs in a restricted sandbox, runc in the node cannot lower a
  # container's oom_score_adj ("can't get final child's PID from pipe") and no pod starts.
  # containerd with restrict_oom_score_adj makes it clamp the value instead. minikube writes
  # the containerd configuration while it starts (and the node image has a default one), so
  # while minikube runs, patch the setting whenever it is false and containerd is up.
  args+=(--container-runtime=containerd)
  minikube "${args[@]}" &
  local pid=$!
  patch_oom() {
    if docker exec "$PROFILE" grep -q 'restrict_oom_score_adj = false' /etc/containerd/config.toml 2>/dev/null &&
      docker exec "$PROFILE" systemctl is-active --quiet containerd 2>/dev/null; then
      docker exec "$PROFILE" sed -i 's/restrict_oom_score_adj = false/restrict_oom_score_adj = true/' /etc/containerd/config.toml # portable: runs inside the Linux node container
      docker exec "$PROFILE" systemctl restart containerd || true
    fi
  }
  while kill -0 "$pid" 2>/dev/null; do
    patch_oom
    sleep 2
  done
  # minikube rewrites the file again on a restart of an existing cluster: once more at the end.
  patch_oom
  wait "$pid"
}

start_kind() {
  local config
  config="$(mktemp -t rations-kind.XXXXXX)"
  # See start_minikube: the same sandbox setting, in kind's configuration format.
  cat >"$config" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
containerdConfigPatches:
  - |-
    [plugins."io.containerd.cri.v1.runtime"]
      restrict_oom_score_adj = true
nodes:
  - role: control-plane
YAML
  kind create cluster --name "$PROFILE" --image "$NODE_IMAGE" --config "$config" --wait 120s
  rm -f "$config"
}

log "$CLUSTER_TOOL cluster $PROFILE"
case "$CLUSTER_TOOL" in
  minikube) start_minikube ;;
  kind)
    if kind get clusters 2>/dev/null | grep -qx "$PROFILE"; then note "kind cluster $PROFILE already exists"; else start_kind; fi
    ;;
esac
kubectl_cmd get nodes >/dev/null || die "cannot reach the cluster through context $ctx"

log "loading the images into the node"
for img in "$SERVER_IMAGE" "$PLAYGROUND_IMAGE" "$MINIO_IMAGE"; do
  note "$img"
  load_image "$img"
done
# Images the node cannot pull itself (a restricted network), for example the CNI of minikube's
# containerd node: pulled by the host's Docker, loaded, and the pods that waited for them restarted.
for img in $EXTRA_IMAGES; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img"
  note "$img"
  load_image "$img"
done
if [ -n "$EXTRA_IMAGES" ]; then kubectl_cmd -n kube-system delete pod --field-selector=status.phase=Pending >/dev/null || true; fi
existed=0
if kubectl_cmd get namespace "$NAMESPACE" >/dev/null 2>&1; then existed=1; fi
kubectl_cmd create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl_cmd apply -f - >/dev/null

# ---------------------------------------------------------------- 3. MinIO

log "MinIO"
minio_manifest | kc apply -f - >/dev/null
kc rollout status deployment/minio --timeout="${TIMEOUT_READY}s"

# ---------------------------------------------------------------- 4. rations chart

log "chart: $PARTITIONS partitions x $REPLICAS pods"
# A loop, not `mapfile`: macOS ships bash 3.2, which has neither mapfile nor readarray.
values=()
while IFS= read -r line; do values+=("$line"); done < <(chart_values)
# Rendered and applied: the objects are what `helm install` would create.
render_chart "${values[@]}" | kc apply -f - >/dev/null
for p in $(seq 0 $((PARTITIONS - 1))); do
  kc rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s"
done

# ---------------------------------------------------------------- 5. playground

log "playground"
playground_manifest | kc apply -f - >/dev/null
kc rollout status deployment/playground --timeout="${TIMEOUT_READY}s"

# A rebuilt image has the same tag, so the pod templates did not change: restart the pods that
# run it (the data of the partitions is restored from S3, as after a loss of every pod).
if [ "$existed" = 1 ] && [ "$SKIP_BUILD" != 1 ]; then
  log "restarting the pods on the rebuilt images"
  for p in $(seq 0 $((PARTITIONS - 1))); do kc rollout restart "statefulset/$RELEASE-p$p" >/dev/null; done
  kc rollout restart deployment/playground >/dev/null
  for p in $(seq 0 $((PARTITIONS - 1))); do
    kc rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s"
  done
  kc rollout status deployment/playground --timeout="${TIMEOUT_READY}s"
fi

url="$(playground_url)"
log "ready"
note "playground: $url"
note "NO AUTHENTICATION: this playground can delete every pod; keep it in a local cluster."
note "status: deploy/playground/status.sh    remove: deploy/playground/down.sh"
