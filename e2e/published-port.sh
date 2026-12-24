#!/usr/bin/env bash
# Published port E2E. dink reserves the host port on the daemon host and
# proxies it to the workload Pod via the Kubernetes port-forward API.
#
# Set DINK_E2E_HOST_PORT to a free port on the daemon host, or let the script
# pick one. Set DINK_E2E_LOCAL_HOST=1 to curl from this machine (only valid
# when DOCKER_HOST points at a daemon on this host).
set -Eeuo pipefail
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PORT="${DINK_E2E_HOST_PORT:-$((20000 + RANDOM % 20000))}"
NAME="dink-e2e-port-$RANDOM"
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker pull "$IMAGE" >/dev/null
docker run -d --name "$NAME" -p "127.0.0.1:$PORT:8080" "$IMAGE" \
  sh -c 'mkdir -p /www; echo published-port-ok > /www/index.html; exec httpd -f -p 8080 -h /www' >/dev/null
docker start "$NAME" >/dev/null
pass "container with a published port started"
for _ in $(seq 1 60); do
  if [[ "$(docker port "$NAME" 8080/tcp)" == "127.0.0.1:$PORT" ]]; then break; fi
  sleep 1
done
[[ "$(docker port "$NAME" 8080/tcp)" == "127.0.0.1:$PORT" ]] || fail "docker port did not report 127.0.0.1:$PORT"
pass "docker port reports the daemon-owned listener"
if [[ "${DINK_E2E_LOCAL_HOST:-0}" == 1 ]]; then
  for _ in $(seq 1 60); do
    if curl -fsS --max-time 2 "http://127.0.0.1:$PORT/" 2>/dev/null | grep -q published-port-ok; then
      pass "published port serves HTTP through the port-forward"
      exit 0
    fi
    sleep 1
  done
  fail "published port did not serve HTTP on 127.0.0.1:$PORT"
fi
echo "PUBLISHED PORT RESERVATION PASS (set DINK_E2E_LOCAL_HOST=1 to fetch through the listener)"
