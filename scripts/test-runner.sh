#!/usr/bin/env bash
# Cargo starts each test program through this (`scripts/run-tests.sh`): TEST_PART=server runs only those of
# rations-server, TEST_PART=others only the rest. Cargo sets CARGO_PKG_NAME.
set -euo pipefail
part=others
if [ "${CARGO_PKG_NAME:?}" = rations-server ]; then part=server; fi
if [ "$part" = "${TEST_PART:?}" ]; then exec "$@"; fi
echo "(not in this part)"
