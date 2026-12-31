#!/usr/bin/env bash
# Prints the pods of the playground platform and the URL of its UI.
#
#   deploy/playground/status.sh
set -Eeuo pipefail
# shellcheck source=deploy/playground/lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

kubectl_cmd get nodes >/dev/null 2>&1 || die "no cluster reachable through context $ctx (run deploy/playground/up.sh)"
kc get pods -o wide
echo
url="$(playground_url || true)"
echo "playground: ${url:-not available (is the playground Service installed?)}"
echo "NO AUTHENTICATION: local clusters only."
