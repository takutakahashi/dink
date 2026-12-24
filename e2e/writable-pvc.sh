#!/usr/bin/env bash
# Operator-mapped writable PVC bind E2E.
#
# Prerequisites:
#   - dink runs with: --bind-pvc-mapping ROOT=PVC:SUBPATH
#   - ROOT is the same pre-existing operator PVC mount that the test runner sees
#   - the workload and daemon Pods can mount that ReadWriteOnce PVC on the same node
#   - DINK_E2E_BIND_ROOT names that canonical root (use the resolved, non-symlink path)
#   - DINK_E2E_BIND_PVC names the operator PVC
#
# The harness never creates, labels, annotates, adopts, or deletes the PVC. It
# creates and removes only one directory below the mapped root and temporary
# Docker containers. Set DINK_E2E_KUBECTL=1 with KUBECONFIG and
# DINK_E2E_NAMESPACE to check that the PVC identity/metadata did not change.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
: "${DINK_E2E_BIND_ROOT:?set DINK_E2E_BIND_ROOT to the daemon-mapped PVC mount}"
: "${DINK_E2E_BIND_PVC:?set DINK_E2E_BIND_PVC to the pre-existing operator PVC name}"
export DINK_E2E_IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-writable-$(date +%s)-$RANDOM}"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

[[ "$DINK_E2E_BIND_ROOT" = /* ]] || fail "DINK_E2E_BIND_ROOT must be absolute"
ROOT="$(cd "$DINK_E2E_BIND_ROOT" 2>/dev/null && pwd -P)" || fail "DINK_E2E_BIND_ROOT does not exist: $DINK_E2E_BIND_ROOT"
[[ -d "$ROOT" ]] || fail "DINK_E2E_BIND_ROOT is not a directory: $ROOT"
SOURCE="$ROOT/dink-e2e-writable-$PROJECT"
WRITER="$PROJECT-writer"
READER="$PROJECT-reader"
ERR=""
PVC_BEFORE=""

pvc_identity() {
  kubectl -n "$DINK_E2E_NAMESPACE" get pvc "$DINK_E2E_BIND_PVC" -o json |
    jq -S -c '{uid: .metadata.uid, labels: .metadata.labels,
      annotations: .metadata.annotations,
      ownerReferences: .metadata.ownerReferences,
      deletionTimestamp: .metadata.deletionTimestamp}'
}

cleanup() {
  status=$?
  docker rm -f "$WRITER" "$READER" >/dev/null 2>&1 || true
  if [[ -n "${SOURCE:-}" && "$SOURCE" == "$ROOT"/dink-e2e-writable-* ]]; then
    rm -rf -- "$SOURCE"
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

mkdir -p -- "$SOURCE"

ERR="$(mktemp)"
if ! docker create --name "$WRITER" \
  -v "$SOURCE:/workspace:rw" \
  "$DINK_E2E_IMAGE" \
  sh -c 'printf "dink-writable-pvc-proof\n" > /workspace/from-workload.txt' >"$ERR" 2>&1; then
  cat "$ERR" >&2
  fail "writable bind was rejected; ensure dink was started with --bind-pvc-mapping $ROOT=$DINK_E2E_BIND_PVC:${DINK_E2E_BIND_SUBPATH:-<subpath>} and that ROOT is the daemon-mounted PVC path"
fi
inspect_bind() {
  docker inspect --format '{{range .Mounts}}{{printf "%s|%s|%s|%t\n" .Destination .Source .Mode .RW}}{{end}}' "$1"
}
inspect_bind "$WRITER" | grep -Fqx "/workspace|$SOURCE|rw|true" ||
  fail "docker inspect did not report the writable bind as Mode=rw RW=true: $(inspect_bind "$WRITER")"
pass "docker inspect reports the writable PVC bind as rw/RW=true"
docker start -a "$WRITER" >/dev/null
docker rm -f "$WRITER" >/dev/null
[[ "$(cat "$SOURCE/from-workload.txt")" == dink-writable-pvc-proof ]] ||
  fail "test-runner-side view did not observe the workload write"
pass "workload write is visible through the daemon-mapped PVC"

printf 'dink-writable-pvc-reverse-proof\n' >"$SOURCE/from-runner.txt"
if ! docker create --name "$READER" \
  -v "$SOURCE:/workspace:rw" \
  "$DINK_E2E_IMAGE" \
  cat /workspace/from-runner.txt >"$ERR" 2>&1; then
  cat "$ERR" >&2
  fail "second writable bind was rejected"
fi
OUT="$(docker start -a "$READER")"
docker rm -f "$READER" >/dev/null
[[ "$OUT" == dink-writable-pvc-reverse-proof ]] ||
  fail "workload did not observe the runner-side write (got: $OUT)"
pass "runner write is visible to a workload through the same PVC subPath"

if [[ "${DINK_E2E_KUBECTL:-0}" == "1" ]]; then
  PVC_AFTER="$(pvc_identity)"
  [[ "$PVC_AFTER" == "$PVC_BEFORE" ]] ||
    fail "operator PVC identity or metadata changed during the writable-bind test"
  kubectl -n "$DINK_E2E_NAMESPACE" get pvc "$DINK_E2E_BIND_PVC" >/dev/null ||
    fail "operator PVC disappeared; dink must never delete it"
  pass "operator PVC identity and metadata unchanged; PVC still exists"
fi

echo "E2E WRITABLE PVC PASS (project $PROJECT)"
