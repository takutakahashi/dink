#!/usr/bin/env bash
# Compose ephemeral published-port E2E. Compose sends HostPort:"" for both a
# bare target port (8080/tcp) and a loopback target port (8081/tcp). dink must
# allocate distinct ports atomically, keep each request unchanged, report the
# effective allocations through inspect/ps/docker port, and preserve them
# across a container restart.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-ports-$(date +%s)-$RANDOM}"
export DINK_E2E_IMAGE="$IMAGE"
COMPOSE=(docker compose -p "$PROJECT" -f ports-compose.yaml)

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

command -v jq >/dev/null || fail "jq is required for the port assertions"
docker pull "$IMAGE" >/dev/null
"${COMPOSE[@]}" up -d --wait --wait-timeout 180
ID="$("${COMPOSE[@]}" ps -q web)"
[[ -n "$ID" ]] || fail "compose ps did not return the web container"

REQUESTED="$(docker inspect -f '{{json .HostConfig.PortBindings}}' "$ID")"
[[ "$(jq -r '.["8080/tcp"][0].HostPort' <<<"$REQUESTED")" == "" ]] || fail "requested bare port was rewritten in HostConfig: $REQUESTED"
[[ "$(jq -r '.["8081/tcp"][0].HostPort' <<<"$REQUESTED")" == "" ]] || fail "requested loopback port was rewritten in HostConfig: $REQUESTED"
[[ "$(jq -r '.["8080/tcp"][0].HostIp' <<<"$REQUESTED")" == "" ]] || fail "wildcard request gained a HostIp: $REQUESTED"
[[ "$(jq -r '.["8081/tcp"][0].HostIp' <<<"$REQUESTED")" == "127.0.0.1" ]] || fail "loopback request lost its HostIp: $REQUESTED"
pass "HostConfig keeps each empty HostPort and requested host IP"

EFFECTIVE="$(docker inspect -f '{{json .NetworkSettings.Ports}}' "$ID")"
PORT_8080="$(jq -r '.["8080/tcp"][0].HostPort' <<<"$EFFECTIVE")"
PORT_8081="$(jq -r '.["8081/tcp"][0].HostPort' <<<"$EFFECTIVE")"
IP_8080="$(jq -r '.["8080/tcp"][0].HostIp' <<<"$EFFECTIVE")"
IP_8081="$(jq -r '.["8081/tcp"][0].HostIp' <<<"$EFFECTIVE")"
[[ "$EFFECTIVE" != "null" ]] || fail "NetworkSettings.Ports is empty: $EFFECTIVE"
[[ "$PORT_8080" =~ ^[0-9]+$ && "$PORT_8080" -ge 1 && "$PORT_8080" -le 65535 ]] || fail "invalid 8080/tcp allocation: $PORT_8080"
[[ "$PORT_8081" =~ ^[0-9]+$ && "$PORT_8081" -ge 1 && "$PORT_8081" -le 65535 ]] || fail "invalid 8081/tcp allocation: $PORT_8081"
[[ "$PORT_8080" != "$PORT_8081" ]] || fail "effective host ports are not distinct: $EFFECTIVE"
[[ "$IP_8080" == "0.0.0.0" ]] || fail "bare target port did not get 0.0.0.0: $EFFECTIVE"
[[ "$IP_8081" == "127.0.0.1" ]] || fail "loopback target port did not retain 127.0.0.1: $EFFECTIVE"
pass "two distinct effective allocations: 8080/tcp=$IP_8080:$PORT_8080 8081/tcp=$IP_8081:$PORT_8081"

docker port "$ID" 8080/tcp | grep -qx "0.0.0.0:$PORT_8080" || fail "docker port 8080/tcp is wrong: $(docker port "$ID" 8080/tcp)"
docker port "$ID" 8081/tcp | grep -qx "127.0.0.1:$PORT_8081" || fail "docker port 8081/tcp is wrong: $(docker port "$ID" 8081/tcp)"
PS_PORTS="$(docker ps --filter "id=$ID" --format '{{.Ports}}')"
grep -q ":$PORT_8080->8080/tcp" <<<"$PS_PORTS" || fail "docker ps is missing 8080/tcp: $PS_PORTS"
grep -q ":$PORT_8081->8081/tcp" <<<"$PS_PORTS" || fail "docker ps is missing 8081/tcp: $PS_PORTS"
pass "inspect, docker ps and docker port report each effective allocation"

# Live HTTP is exercised by default when the daemon listener is reachable on
# this host. Set DINK_E2E_LIVE_HTTP=0 for a remote daemon, or 1 to force it.
LIVE_HTTP="${DINK_E2E_LIVE_HTTP:-auto}"
if [[ "$LIVE_HTTP" == auto && -n "${DINK_E2E_LOCAL_HOST:-}" ]]; then
  case "$DINK_E2E_LOCAL_HOST" in
    1) LIVE_HTTP=1 ;;
    0) LIVE_HTTP=0 ;;
  esac
fi
if [[ "$LIVE_HTTP" == auto ]]; then
  case "$DOCKER_HOST" in
    unix://*|tcp://127.0.0.1:*|tcp://localhost:*) LIVE_HTTP=1 ;;
    *) LIVE_HTTP=0 ;;
  esac
fi
if [[ "$LIVE_HTTP" == 1 ]]; then
  for pair in "8080:$PORT_8080" "8081:$PORT_8081"; do
    container_port="${pair%%:*}"
    host_port="${pair##*:}"
    served=0
    for _ in $(seq 1 60); do
      if curl -fsS --max-time 2 "http://127.0.0.1:$host_port/" 2>/dev/null | grep -qx "ephemeral-$container_port"; then
        served=1
        break
      fi
      sleep 1
    done
    [[ "$served" == 1 ]] || fail "port $host_port did not serve the $container_port workload"
  done
  pass "both effective listeners serve their own container port"
fi

docker restart "$ID" >/dev/null
for _ in $(seq 1 60); do
  [[ "$(docker inspect -f '{{.State.Running}}' "$ID")" == "true" ]] && break
  sleep 1
done
AFTER="$(docker inspect -f '{{json .NetworkSettings.Ports}}' "$ID")"
[[ "$AFTER" == "$EFFECTIVE" ]] || fail "restart changed the effective allocation: before=$EFFECTIVE after=$AFTER"
docker info >/dev/null || fail "docker info failed after restart"
pass "restart preserves both effective allocations and the daemon remains healthy"

"${COMPOSE[@]}" down --remove-orphans
echo "EPHEMERAL PORT E2E PASS (project $PROJECT, ports $PORT_8080/$PORT_8081)"
