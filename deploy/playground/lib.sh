#!/usr/bin/env bash
# Shared settings and helpers of the playground scripts (up.sh, down.sh, status.sh, test.sh).
# Sourced, not run. Every option is an environment variable with a default, listed in
# docs/PLAYGROUND.md (a test checks that the list and this file agree).
#
# NO AUTHENTICATION: the playground can delete every pod of its cluster. These scripts
# only ever create a local cluster (minikube, kind); do not point them at a shared one.

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"

# ---- options -----------------------------------------------------------------------------
CLUSTER_TOOL="${CLUSTER_TOOL:-minikube}"             # minikube | kind
PROFILE="${PROFILE:-rations}"                        # minikube profile / kind cluster name
NAMESPACE="${NAMESPACE:-rations-playground}"         # namespace of everything
PARTITIONS="${PARTITIONS:-2}"                        # P
REPLICAS="${REPLICAS:-3}"                            # R, pods per partition
SHARDS="${SHARDS:-8}"                                # shards per collection (RATIONS_SHARDS)
DEFAULT_ACKS="${DEFAULT_ACKS:-leader}"               # none | leader | all
POD_MEMORY="${POD_MEMORY:-1Gi}"                    # memory limit of a rations pod
CPUS="${CPUS:-4}"                                    # minikube: CPUs of the node
MEMORY_MB="${MEMORY_MB:-6144}"                       # minikube: memory of the node
DISK_SIZE="${DISK_SIZE:-20g}"                        # minikube: disk of the node
K8S_VERSION="${K8S_VERSION:-}"                       # empty: the tool's default
MINIKUBE_ARGS="${MINIKUBE_ARGS:-}"                   # extra arguments for `minikube start`
NODE_IMAGE="${NODE_IMAGE:-kindest/node:v1.32.2}"     # kind: node image
RESTRICTED_SANDBOX="${RESTRICTED_SANDBOX:-0}"        # 1: Docker itself runs in a restricted sandbox
SERVER_IMAGE="${SERVER_IMAGE:-rations-server:playground}"
PLAYGROUND_IMAGE="${PLAYGROUND_IMAGE:-rations-playground:playground}"
MINIO_IMAGE="${MINIO_IMAGE:-bitnamilegacy/minio:2025.4.22}"
HELM_IMAGE_TAG="${HELM_IMAGE_TAG:-3.16.3}"           # alpine/helm tag, used when helm is not installed
EXTRA_IMAGES="${EXTRA_IMAGES:-}"                     # images the node cannot pull itself, loaded from the host
SKIP_BUILD="${SKIP_BUILD:-0}"                        # 1: use the images that already exist
BUILD_CA_FILE="${BUILD_CA_FILE:-}"                   # PEM bundle to trust while building the images
PLAYGROUND_PORT="${PLAYGROUND_PORT:-30080}"          # NodePort of the playground
TIMEOUT_READY="${TIMEOUT_READY:-420}"                # seconds to wait for the cluster to be ready
DELETE_CLUSTER="${DELETE_CLUSTER:-0}"                # down.sh: 1 also deletes the minikube profile / kind cluster

BUCKET=rations-playground
RELEASE=rations
S3_PREFIX=playground

# ---- helpers -----------------------------------------------------------------------------
log() { printf '\n== %s\n' "$*"; }
note() { printf '   %s\n' "$*"; }
die() { echo "playground: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || { echo "playground: need $1 on the PATH" >&2; exit 2; }; }

case "$CLUSTER_TOOL" in
  minikube) ctx="$PROFILE" ;;
  kind) ctx="kind-$PROFILE" ;;
  *) echo "playground: CLUSTER_TOOL must be minikube or kind, not '$CLUSTER_TOOL'" >&2; exit 2 ;;
esac

# kubectl: the installed one, or the one minikube downloads for its Kubernetes version.
kubectl_cmd() {
  if command -v kubectl >/dev/null 2>&1; then
    kubectl --context "$ctx" "$@"
  elif [ "$CLUSTER_TOOL" = minikube ]; then
    minikube -p "$PROFILE" kubectl -- --context "$ctx" "$@"
  else
    echo "playground: need kubectl on the PATH" >&2
    return 2
  fi
}
kc() { kubectl_cmd -n "$NAMESPACE" "$@"; }

# The URL of the playground UI. With minikube's docker driver on macOS and Windows,
# `minikube service --url` stays in the foreground to hold a tunnel open: it runs in the
# background with its output in a file, the first URL is read, and the tunnel (if any) is kept.
playground_url() {
  case "$CLUSTER_TOOL" in
    minikube)
      local out pid url="" i
      out="$(mktemp -t rations-url.XXXXXX)"
      minikube -p "$PROFILE" service -n "$NAMESPACE" playground --url >"$out" 2>&1 &
      pid=$!
      for i in $(seq 1 60); do
        url="$(grep -m1 -E '^https?://' "$out" || true)"
        if [ -n "$url" ] || ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep 0.5
      done
      if [ -z "$url" ]; then url="$(grep -m1 -E '^https?://' "$out" || true)"; fi
      sleep 1 # on Linux the command exits right after printing the URL
      if kill -0 "$pid" 2>/dev/null; then
        echo "playground: minikube keeps a tunnel open (pid $pid); stop it with: kill $pid" >&2
      fi
      if [ -z "$url" ]; then cat "$out" >&2; fi
      rm -f "$out"
      echo "$url"
      ;;
    kind)
      local ip
      ip="$(docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$PROFILE-control-plane")"
      echo "http://$ip:$PLAYGROUND_PORT"
      ;;
  esac
}

# Loads a local Docker image into the cluster node's container runtime.
load_image() {
  case "$CLUSTER_TOOL" in
    minikube) minikube -p "$PROFILE" image load "$1" ;;
    # `kind load docker-image` breaks with the containerd image store of recent Docker versions.
    kind) docker save "$1" | docker exec -i "$PROFILE-control-plane" ctr -n k8s.io images import - >/dev/null ;;
  esac
}

# Renders the rations chart (helm, or the alpine/helm image when helm is not installed).
render_chart() {
  if command -v helm >/dev/null 2>&1; then
    helm template "$RELEASE" "$root/deploy/helm/rations" --namespace "$NAMESPACE" "$@"
  else
    docker run --rm -v "$root/deploy/helm:/work:ro" -w /work "alpine/helm:$HELM_IMAGE_TAG" \
      template "$RELEASE" rations --namespace "$NAMESPACE" "$@"
  fi
}

# The values of the chart for this playground (one value per line, for `render_chart`).
chart_values() {
  cat <<EOF
--set
image.repository=${SERVER_IMAGE%:*}
--set
extraEnv[0].name=RATIONS_PLAYGROUND_ISOLATION
--set-string
extraEnv[0].value=1
--set
image.tag=${SERVER_IMAGE##*:}
--set
partitions=$PARTITIONS
--set
replicas=$REPLICAS
--set
server.shards=$SHARDS
--set
defaultAcks=$DEFAULT_ACKS
--set
minInsyncReplicas=1
--set
s3.bucket=$BUCKET
--set
s3.prefix=$S3_PREFIX
--set
s3.region=us-east-1
--set
s3.endpoint=http://minio.$NAMESPACE.svc.cluster.local:9000
--set
s3.existingSecret=s3-creds
--set
s3.segmentIntervalMs=1000
--set
s3.snapshotIntervalSecs=60
--set
resources.requests.cpu=100m
--set
resources.requests.memory=256Mi
--set
resources.limits.memory=$POD_MEMORY
EOF
}

# The manifests of MinIO and of the playground with their placeholders filled in.
minio_manifest() { sed "s|__MINIO_IMAGE__|$MINIO_IMAGE|g" "$here/minio.yaml"; }
playground_manifest() {
  sed -e "s|__NAMESPACE__|$NAMESPACE|g" -e "s|__IMAGE__|$PLAYGROUND_IMAGE|g" \
    -e "s|__NODE_PORT__|$PLAYGROUND_PORT|g" "$here/playground.yaml"
}
