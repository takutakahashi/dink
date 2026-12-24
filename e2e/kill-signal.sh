#!/usr/bin/env bash
# Container kill signal E2E.
#
# Verifies that non-SIGKILL signals reach the container's init process, that a
# handler can observe them, that the default SIGKILL path still reports 137,
# and that killing an already-stopped container returns Docker's 409 conflict.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
CONTAINER="dink-e2e-kill-$(date +%s)-$RANDOM"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-kill.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

engine_request() {
  local method="$1" path="$2" out="$3" headers="$4"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --show-error \
        --unix-socket "${DOCKER_HOST#unix://}" \
        -X "$method" -D "$headers" -o "$out" \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --show-error \
        -X "$method" -D "$headers" -o "$out" \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for raw kill checks: $DOCKER_HOST"
      ;;
  esac
}

http_status() {
  awk 'NR==1 {print $2}' "$1"
}

cleanup() {
  status=$?
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

docker pull "$IMAGE" >/dev/null

# SIGTERM must be delivered to PID 1, where the shell trap turns it into exit 7.
docker run -d --name "$CONTAINER" "$IMAGE" sh -c \
  'trap "exit 7" TERM; while :; do sleep 1; done' >/dev/null
READY=0
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" true >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done
[[ "$READY" == 1 ]] || fail "container did not become ready"

docker kill -s TERM "$CONTAINER" >/dev/null
EXIT_CODE="$(docker wait "$CONTAINER")"
[[ "$EXIT_CODE" == 7 ]] || fail "SIGTERM trap exit code was $EXIT_CODE, want 7"
INSPECT_CODE="$(docker inspect -f '{{.State.ExitCode}}' "$CONTAINER")"
[[ "$INSPECT_CODE" == 7 ]] || fail "inspect exit code after SIGTERM was $INSPECT_CODE, want 7"
RUNNING="$(docker inspect -f '{{.State.Running}}' "$CONTAINER")"
[[ "$RUNNING" == false ]] || fail "container still reports running after SIGTERM"
pass "SIGTERM reaches PID 1 and the handler's exit status is retained"

engine_request POST "/containers/$CONTAINER/kill?signal=TERM" "$TMP/stopped.body" "$TMP/stopped.headers"
[[ "$(http_status "$TMP/stopped.headers")" == 409 ]] || fail "killing a stopped container returned $(http_status "$TMP/stopped.headers"), want 409"
engine_request POST "/containers/$CONTAINER/kill?signal=NOPE" "$TMP/invalid.body" "$TMP/invalid.headers"
[[ "$(http_status "$TMP/invalid.headers")" == 400 ]] || fail "invalid signal returned $(http_status "$TMP/invalid.headers"), want 400"
pass "stopped containers return 409 and unknown signals are rejected"

# The default SIGKILL path keeps the synchronous stop/exit-code handling.
docker rm -f "$CONTAINER" >/dev/null
docker run -d --name "$CONTAINER" "$IMAGE" sleep 300 >/dev/null
docker kill "$CONTAINER" >/dev/null
EXIT_CODE="$(docker wait "$CONTAINER")"
[[ "$EXIT_CODE" == 137 ]] || fail "SIGKILL exit code was $EXIT_CODE, want 137"
pass "default SIGKILL reports exit 137"

echo "E2E KILL SIGNAL PASS (container $CONTAINER)"
