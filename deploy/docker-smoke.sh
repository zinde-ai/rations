#!/usr/bin/env bash
# Builds the server image, starts it and checks that it reports healthy (T034).
#
# Needs docker. The health check runs the fullstorydev/grpcurl image against the standard
# gRPC health service. Usage: deploy/docker-smoke.sh
# Environment: IMAGE (tag to build, default rations-server:smoke), DOCKERFILE and
# BUILD_CONTEXT (to build from somewhere else), SKIP_BUILD=1 (use an existing IMAGE).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
image="${IMAGE:-rations-server:smoke}"
name="rations-smoke-$$"
net="rations-smoke-net-$$"

cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

if [ "${SKIP_BUILD:-0}" != "1" ]; then
  echo "== docker build"
  docker build -f "${DOCKERFILE:-$root/Dockerfile}" -t "$image" "${BUILD_CONTEXT:-$root}"
fi

echo "== runs as a non-root user"
user="$(docker image inspect --format '{{.Config.User}}' "$image")"
case "$user" in
  "" | 0 | root | 0:* | root:*) echo "image runs as root ($user)" >&2; exit 1 ;;
esac

echo "== starts and reports healthy"
docker network create "$net" >/dev/null
docker run -d --name "$name" --network "$net" "$image" >/dev/null

status=""
for _ in $(seq 1 30); do
  if ! docker ps -q --filter "name=$name" | grep -q .; then
    echo "container exited:" >&2
    docker logs "$name" >&2 || true
    exit 1
  fi
  status="$(docker run --rm --network "$net" -v "$root/deploy:/proto:ro" fullstorydev/grpcurl:v1.9.3 \
    -plaintext -import-path /proto -proto health.proto -d '{}' \
    "$name:50051" grpc.health.v1.Health/Check 2>&1 || true)"
  if printf '%s' "$status" | grep -q '"SERVING"'; then
    echo "health: $(printf '%s' "$status" | tr -d '\n ')"
    echo "OK"
    exit 0
  fi
  sleep 1
done
echo "server did not report SERVING: $status" >&2
docker logs "$name" >&2 || true
exit 1
