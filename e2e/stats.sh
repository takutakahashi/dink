#!/usr/bin/env bash
# Container statistics E2E.
#
# Requires a dink daemon started with --metrics-source=kubernetes whose
# namespace has a working metrics.k8s.io/v1beta1 source (normally
# metrics-server). The script never talks to the cluster itself: it starts one
# container through dink, checks the raw Docker-shaped stats payload and a
# short stream, then stops the container and requires a 409.
set -Eeuo pipefail
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_STATS_IMAGE:-busybox:1.37}"
CONTAINER="dink-e2e-stats-$RANDOM"
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() { docker rm -f "$CONTAINER" >/dev/null 2>&1 || true; }
trap cleanup EXIT

command -v curl >/dev/null || fail "curl is required for the raw Engine API checks"
command -v jq >/dev/null || fail "jq is required for the raw Engine API checks"

api() {
  local method="$1" path="$2"
  case "$DOCKER_HOST" in
    unix://*) curl -sS --unix-socket "${DOCKER_HOST#unix://}" -X "$method" "http://localhost${path}" ;;
    tcp://*) curl -sS -X "$method" "http://${DOCKER_HOST#tcp://}${path}" ;;
    http://*|https://*) curl -sS -X "$method" "${DOCKER_HOST%/}${path}" ;;
    *) return 2 ;;
  esac
}

api_with_status() {
  local method="$1" path="$2"
  case "$DOCKER_HOST" in
    unix://*) curl -sS -X "$method" -w $'\n%{http_code}' --unix-socket "${DOCKER_HOST#unix://}" "http://localhost${path}" ;;
    tcp://*) curl -sS -X "$method" -w $'\n%{http_code}' "http://${DOCKER_HOST#tcp://}${path}" ;;
    http://*|https://*) curl -sS -X "$method" -w $'\n%{http_code}' "${DOCKER_HOST%/}${path}" ;;
    *) return 2 ;;
  esac
}

# PodMetrics is published asynchronously. Retry only a 503 that identifies the
# metrics source as temporarily unavailable; permanent transport failures are
# reported immediately. The daemon itself waits up to 30s for its first sample.
wait_for_initial_stats() {
  local path="$1" attempt response status body
  for attempt in 1 2 3; do
    response="$(api_with_status GET "$path")" || return 1
    status="${response##*$'\n'}"
    body="${response%$'\n'*}"
    if [[ "$status" == 200 ]]; then
      printf '%s' "$body"
      return 0
    fi
    if [[ "$status" == 503 && "$body" == *"container statistics source is unavailable"* && "$attempt" -lt 3 ]]; then
      printf 'WAIT  stats source is cold (HTTP 503), retrying: %s\n' "$body" >&2
      sleep 2
      continue
    fi
    printf 'FAIL  GET %s returned HTTP %s: %s\n' "$path" "$status" "$body" >&2
    return 1
  done
}

api_status() {
  local path="$1"
  case "$DOCKER_HOST" in
    unix://*) curl -sS -o /dev/null -w '%{http_code}' --unix-socket "${DOCKER_HOST#unix://}" "http://localhost${path}" ;;
    tcp://*) curl -sS -o /dev/null -w '%{http_code}' "http://${DOCKER_HOST#tcp://}${path}" ;;
    http://*|https://*) curl -sS -o /dev/null -w '%{http_code}' "${DOCKER_HOST%/}${path}" ;;
    *) return 2 ;;
  esac
}

docker pull "$IMAGE" >/dev/null
docker run -d --name "$CONTAINER" "$IMAGE" sleep 300 >/dev/null
CID="$(docker inspect --format '{{.Id}}' "$CONTAINER")"
[[ -n "$CID" ]] || fail "could not resolve the container ID"
pass "container started with a metrics source enabled"

BODY="$(wait_for_initial_stats "/containers/$CID/stats?stream=0")" || fail "GET /containers/{id}/stats did not become available"
[[ "$(jq -r '.id // empty' <<<"$BODY")" == "$CID" ]] || fail "stats response did not identify the container"
jq -e '.read | type == "string"' >/dev/null <<<"$BODY" || fail "stats response has no read timestamp"
jq -e '.cpu_stats.cpu_usage.total_usage | type == "number"' >/dev/null <<<"$BODY" || fail "stats response has no cpu_usage.total_usage"
jq -e '.precpu_stats.cpu_usage.total_usage | type == "number"' >/dev/null <<<"$BODY" || fail "stats response has no precpu_stats"
jq -e '.cpu_stats.online_cpus == 1' >/dev/null <<<"$BODY" || fail "cpu_stats.online_cpus is not normalized to 1"
MEMORY="$(jq -r '.memory_stats.usage // empty' <<<"$BODY")"
[[ "$MEMORY" =~ ^[0-9]+$ && "$MEMORY" -gt 0 ]] || fail "memory_stats.usage is not a positive byte count: $MEMORY"
pass "one-shot stats report the container ID, CPU shape, and nonzero memory usage"

FIRST_TOTAL="$(jq -r '.cpu_stats.cpu_usage.total_usage' <<<"$BODY")"
STREAM="$(api GET "/containers/$CID/stats?stream=1" | head -n 2 || true)"
[[ "$(wc -l <<<"$STREAM")" -ge 2 ]] || fail "streaming stats did not emit two samples"
FIRST_PRE="$(sed -n 1p <<<"$STREAM" | jq -r '.precpu_stats.cpu_usage.total_usage')"
FIRST_STREAM_TOTAL="$(sed -n 1p <<<"$STREAM" | jq -r '.cpu_stats.cpu_usage.total_usage')"
SECOND_PRE="$(sed -n 2p <<<"$STREAM" | jq -r '.precpu_stats.cpu_usage.total_usage')"
SECOND_TOTAL="$(sed -n 2p <<<"$STREAM" | jq -r '.cpu_stats.cpu_usage.total_usage')"
[[ "$FIRST_PRE" == "$FIRST_TOTAL" ]] || fail "first precpu $FIRST_PRE does not match the preceding one-shot total $FIRST_TOTAL"
[[ "$SECOND_PRE" == "$FIRST_STREAM_TOTAL" ]] || fail "second precpu $SECOND_PRE does not match the first streamed total $FIRST_STREAM_TOTAL"
[[ "$FIRST_STREAM_TOTAL" -ge "$FIRST_TOTAL" && "$SECOND_TOTAL" -ge "$FIRST_STREAM_TOTAL" ]] ||
  fail "total_usage regressed across samples: $FIRST_TOTAL -> $FIRST_STREAM_TOTAL -> $SECOND_TOTAL"
pass "streamed samples keep precpu continuity and a monotonic CPU counter"

CLI_OUTPUT="$(docker stats --no-stream --format '{{.ID}} {{.MemUsage}}' "$CONTAINER")"
[[ "$CLI_OUTPUT" == "${CID:0:12}"* ]] || fail "docker stats printed unexpected output: $CLI_OUTPUT"
pass "docker stats --no-stream consumes the response"

docker stop "$CONTAINER" >/dev/null
STATUS="$(api_status "/containers/$CID/stats?stream=0")"
[[ "$STATUS" == 409 ]] || fail "stats for a stopped container returned $STATUS, want 409"
pass "stopped container statistics return 409"
