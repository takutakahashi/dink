#!/usr/bin/env bash
# Compose writable bind/mount E2E for the operator-mapped PVC backend.
#
# Prerequisites:
#   - dink runs with: --bind-pvc-mapping ROOT=PVC:SUBPATH
#   - ROOT is the same pre-existing operator PVC mount visible to this runner
#   - workload and daemon Pods can mount that ReadWriteOnce PVC on the same node
#   - DINK_E2E_BIND_ROOT names that canonical root
#   - DINK_E2E_BIND_PVC names the operator PVC
#
# This fixture covers Compose short bind syntax and long mount syntax. It
# creates and removes only two harness directories below ROOT and temporary
# Compose resources. It never creates, mutates, adopts, or deletes the PVC.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
: "${DINK_E2E_BIND_ROOT:?set DINK_E2E_BIND_ROOT to the daemon-mapped PVC mount}"
: "${DINK_E2E_BIND_PVC:?set DINK_E2E_BIND_PVC to the pre-existing operator PVC name}"
export DINK_E2E_IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-writable-compose-$(date +%s)-$RANDOM}"
COMPOSE=(docker compose -p "$PROJECT" -f writable-compose.yaml)
ERR=""
PVC_BEFORE=""

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

[[ "$DINK_E2E_BIND_ROOT" = /* ]] || fail "DINK_E2E_BIND_ROOT must be absolute"
ROOT="$(cd "$DINK_E2E_BIND_ROOT" 2>/dev/null && pwd -P)" || fail "DINK_E2E_BIND_ROOT does not exist: $DINK_E2E_BIND_ROOT"
[[ -d "$ROOT" ]] || fail "DINK_E2E_BIND_ROOT is not a directory: $ROOT"
SHORT_SOURCE="$ROOT/dink-e2e-compose-short-$PROJECT"
LONG_SOURCE="$ROOT/dink-e2e-compose-long-$PROJECT"
export DINK_E2E_SHORT_SOURCE="$SHORT_SOURCE"
export DINK_E2E_LONG_SOURCE="$LONG_SOURCE"

pvc_identity() {
  kubectl -n "$DINK_E2E_NAMESPACE" get pvc "$DINK_E2E_BIND_PVC" -o json |
    jq -S -c '{uid: .metadata.uid, labels: .metadata.labels,
      annotations: .metadata.annotations,
      ownerReferences: .metadata.ownerReferences,
      deletionTimestamp: .metadata.deletionTimestamp}'
}

cleanup() {
  status=$?
  "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
  if [[ -n "${SHORT_SOURCE:-}" && "$SHORT_SOURCE" == "$ROOT"/dink-e2e-compose-short-* ]]; then
    rm -rf -- "$SHORT_SOURCE"
  fi
  if [[ -n "${LONG_SOURCE:-}" && "$LONG_SOURCE" == "$ROOT"/dink-e2e-compose-long-* ]]; then
    rm -rf -- "$LONG_SOURCE"
  fi
  [[ -n "$ERR" ]] && rm -f -- "$ERR"
  exit "$status"
}
trap cleanup EXIT

if [[ "${DINK_E2E_KUBECTL:-0}" == "1" ]]; then
  : "${KUBECONFIG:?set KUBECONFIG when DINK_E2E_KUBECTL=1}"
  : "${DINK_E2E_NAMESPACE:?set DINK_E2E_NAMESPACE when DINK_E2E_KUBECTL=1}"
  command -v jq >/dev/null || fail "jq is required when DINK_E2E_KUBECTL=1"
  kubectl -n "$DINK_E2E_NAMESPACE" get pvc "$DINK_E2E_BIND_PVC" >/dev/null ||
    fail "operator PVC $DINK_E2E_BIND_PVC does not exist in $DINK_E2E_NAMESPACE"
  PVC_BEFORE="$(pvc_identity)"
fi

mkdir -p -- "$SHORT_SOURCE" "$LONG_SOURCE"
ERR="$(mktemp)"
if ! "${COMPOSE[@]}" up -d --wait >"$ERR" 2>&1; then
  cat "$ERR" >&2
  fail "compose writable up failed; ensure dink was started with --bind-pvc-mapping $ROOT=$DINK_E2E_BIND_PVC:${DINK_E2E_BIND_SUBPATH:-<subpath>} and that ROOT is the daemon-mounted PVC path"
fi

SHORT_ID="$("${COMPOSE[@]}" ps -q short-bind)"
LONG_ID="$("${COMPOSE[@]}" ps -q long-mount)"
[[ -n "$SHORT_ID" && -n "$LONG_ID" ]] || fail "compose did not create both writable services"

inspect_mounts() {
  docker inspect --format '{{range .Mounts}}{{printf "%s|%s|%s|%t\n" .Destination .Source .Mode .RW}}{{end}}' "$1"
}

inspect_mounts "$SHORT_ID" | grep -Fqx "/workspace|$SHORT_SOURCE|rw|true" ||
  fail "short-syntax Compose bind was not reported as writable: $(inspect_mounts "$SHORT_ID")"
inspect_mounts "$LONG_ID" | grep -Fqx "/workspace|$LONG_SOURCE|rw|true" ||
  fail "long-syntax Compose bind was not reported as writable: $(inspect_mounts "$LONG_ID")"
pass "compose inspect reports both short and long writable mounts as rw/RW=true"

wait_file() {
  local path="$1"
  for _ in $(seq 1 80); do
    [[ -f "$path" ]] && return 0
    sleep 0.25
  done
  return 1
}
wait_file "$SHORT_SOURCE/from-short-workload.txt" ||
  fail "short-syntax workload write did not appear in the mapped root"
wait_file "$LONG_SOURCE/from-long-workload.txt" ||
  fail "long-syntax workload write did not appear in the mapped root"
[[ "$(cat "$SHORT_SOURCE/from-short-workload.txt")" == compose-short-bind-proof ]] ||
  fail "short-syntax workload wrote unexpected content"
[[ "$(cat "$LONG_SOURCE/from-long-workload.txt")" == compose-long-mount-proof ]] ||
  fail "long-syntax workload wrote unexpected content"
pass "runner observes both Compose workload writes through the mapped PVC"

printf 'compose-short-runner-proof\n' >"$SHORT_SOURCE/from-runner.txt"
printf 'compose-long-runner-proof\n' >"$LONG_SOURCE/from-runner.txt"
SHORT_OUT="$(docker exec "$SHORT_ID" cat /workspace/from-runner.txt)"
LONG_OUT="$(docker exec "$LONG_ID" cat /workspace/from-runner.txt)"
[[ "$SHORT_OUT" == compose-short-runner-proof ]] ||
  fail "short-syntax workload did not observe the runner write (got: $SHORT_OUT)"
[[ "$LONG_OUT" == compose-long-runner-proof ]] ||
  fail "long-syntax workload did not observe the runner write (got: $LONG_OUT)"
pass "both Compose workloads observe runner writes through the same PVC"

"${COMPOSE[@]}" down --remove-orphans >/dev/null
pass "compose down removed the writable services"

if [[ "${DINK_E2E_KUBECTL:-0}" == "1" ]]; then
  PVC_AFTER="$(pvc_identity)"
  [[ "$PVC_AFTER" == "$PVC_BEFORE" ]] ||
    fail "operator PVC identity or metadata changed during the Compose writable test"
  kubectl -n "$DINK_E2E_NAMESPACE" get pvc "$DINK_E2E_BIND_PVC" >/dev/null ||
    fail "operator PVC disappeared; dink must never delete it"
  pass "operator PVC identity and metadata unchanged; PVC still exists"
fi

echo "E2E COMPOSE WRITABLE PASS (project $PROJECT)"
