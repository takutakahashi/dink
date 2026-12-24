#!/usr/bin/env bash
# Container pause E2E.
#
# dink has no cgroup freezer and does not inject a workload supervisor. The
# workload is PID 1 of the container PID namespace, and Linux ignores SIGSTOP
# sent to the namespace init from a process in the same namespace. The only
# correct result for an ordinary Docker image is therefore an explicit 501,
# with every process that was stopped by the attempt resumed.
#
# This scenario verifies that limitation through the normal Docker CLI and the
# raw Engine API, and proves the failed attempt leaves no false paused record:
# inspect/list keep the container running, exec still works, and the workload
# keeps producing output. The paused inspect/list shape and the exec 409 path
# are unit-tested for a runtime that can actually freeze the namespace init;
# they are not reachable through this fixture.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
CONTAINER="dink-e2e-pause-$(date +%s)-$RANDOM"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-pause.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

engine_request() {
  local method="$1" path="$2" body="$3" out="$4" headers="$5"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --show-error --max-time 30 \
        --unix-socket "${DOCKER_HOST#unix://}" \
        -X "$method" -H 'Content-Type: application/json' --data "$body" \
        -D "$headers" -o "$out" \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --show-error --max-time 30 \
        -X "$method" -H 'Content-Type: application/json' --data "$body" \
        -D "$headers" -o "$out" \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for raw pause checks: $DOCKER_HOST"
      ;;
  esac
}

http_status() { awk 'NR==1 {print $2}' "$1"; }

cleanup() {
  status=$?
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

log_lines() { docker logs "$CONTAINER" 2>&1 | wc -l | tr -d ' '; }

wait_lines() {
  local minimum="$1" lines=0
  for _ in $(seq 1 60); do
    lines="$(log_lines)"
    (( lines >= minimum )) && { printf '%s' "$lines"; return 0; }
    sleep 0.25
  done
  fail "container produced $lines log lines, want at least $minimum"
}

docker pull "$IMAGE" >/dev/null
docker run -d --name "$CONTAINER" "$IMAGE" \
  sh -c 'while :; do echo tick; sleep 0.2; done' >/dev/null

READY=0
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" true >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done
[[ "$READY" == 1 ]] || fail "container did not become ready"
BEFORE="$(wait_lines 2)"
pass "heartbeat workload is running (PID 1 is the workload init)"

# The CLI and the raw route must both refuse instead of reporting a pause that
# skipped the active init process.
if docker pause "$CONTAINER" >"$TMP/cli.out" 2>&1; then
  fail "docker pause succeeded for a PID-1 workload that cannot be stopped"
fi
grep -q 'pid 1 of the container PID namespace ignores SIGSTOP' "$TMP/cli.out" ||
  fail "docker pause error did not explain the PID-1 limitation: $(cat "$TMP/cli.out")"

engine_request POST "/containers/$CONTAINER/pause" '{}' "$TMP/pause.body" "$TMP/pause.headers"
[[ "$(http_status "$TMP/pause.headers")" == 501 ]] ||
  fail "raw pause returned $(http_status "$TMP/pause.headers"), want 501"
grep -q 'pid 1 of the container PID namespace ignores SIGSTOP' "$TMP/pause.body" ||
  fail "raw pause error did not explain the PID-1 limitation: $(cat "$TMP/pause.body")"
pass "pause reports the PID-1 limitation through the CLI and raw API"

STATE="$(docker inspect -f '{{.State.Status}} {{.State.Running}} {{.State.Paused}}' "$CONTAINER")"
[[ "$STATE" == "running true false" ]] ||
  fail "inspect after failed pause = '$STATE', want 'running true false'"
PS_ROW="$(docker ps --filter "id=$CONTAINER" --format '{{.State}}|{{.Status}}')"
[[ "$PS_ROW" == running\|Up* ]] ||
  fail "docker ps after failed pause = '$PS_ROW', want running|Up ..."
PAUSED_FILTER="$(docker ps --filter "id=$CONTAINER" --filter status=paused --format '{{.ID}}')"
[[ -z "$PAUSED_FILTER" ]] ||
  fail "status=paused matched a container that was not paused"
RUNNING_FILTER="$(docker ps --filter "id=$CONTAINER" --filter status=running --format '{{.ID}}')"
[[ -n "$RUNNING_FILTER" ]] ||
  fail "status=running did not match the still-running container"
pass "failed pause leaves no paused inspect/list record"

AFTER="$(wait_lines $((BEFORE + 2)))"
(( AFTER > BEFORE )) || fail "workload log did not advance after the failed pause"
docker exec "$CONTAINER" true >/dev/null ||
  fail "docker exec failed after the failed pause (processes left stopped?)"
pass "workload and exec resume after the rollback"

# A second pause must report the same limitation, not a stale "already paused".
engine_request POST "/containers/$CONTAINER/pause" '{}' "$TMP/pause2.body" "$TMP/pause2.headers"
[[ "$(http_status "$TMP/pause2.headers")" == 501 ]] ||
  fail "second pause returned $(http_status "$TMP/pause2.headers"), want 501"

if docker unpause "$CONTAINER" >"$TMP/unpause.out" 2>&1; then
  fail "docker unpause succeeded on a running container"
fi
grep -q 'is not paused' "$TMP/unpause.out" ||
  fail "docker unpause error did not report the running state: $(cat "$TMP/unpause.out")"
pass "unpause reports the container was never paused"

echo "E2E PAUSE PASS (PID-1 limitation and rollback; container $CONTAINER)"
