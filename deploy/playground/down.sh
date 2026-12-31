#!/usr/bin/env bash
# Removes the playground platform: deletes its namespace (the playground, MinIO and the rations
# release). With DELETE_CLUSTER=1 it also deletes the minikube profile (or kind cluster), which
# frees the most space. The images stay in Docker's cache.
#
#   deploy/playground/down.sh
#   DELETE_CLUSTER=1 deploy/playground/down.sh
set -Eeuo pipefail
# shellcheck source=deploy/playground/lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

if kubectl_cmd get namespace "$NAMESPACE" >/dev/null 2>&1; then
  log "deleting namespace $NAMESPACE"
  kubectl_cmd delete namespace "$NAMESPACE" --wait=true --timeout=300s
else
  note "no namespace $NAMESPACE (or no cluster) to delete"
fi

if [ "$DELETE_CLUSTER" = 1 ]; then
  log "deleting the $CLUSTER_TOOL cluster $PROFILE"
  case "$CLUSTER_TOOL" in
    minikube) minikube delete -p "$PROFILE" ;;
    kind) kind delete cluster --name "$PROFILE" ;;
  esac
fi
