#!/usr/bin/env bash
# Ownership isolation between two dink daemons in the same Kubernetes namespace.
# Requires:
#   DOCKER_HOST     daemon A
#   DOCKER_HOST_B   daemon B with a different --scope
set -Eeuo pipefail
cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to dink daemon A}"
: "${DOCKER_HOST_B:?set DOCKER_HOST_B to a second dink daemon in the same namespace}"
export DINK_E2E_IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
A=(docker -H "$DOCKER_HOST")
B=(docker -H "$DOCKER_HOST_B")
STAMP="$(date +%s)"
PROJECT_A="dinka-${STAMP}"
PROJECT_B="dinkb-${STAMP}"
COMPOSE_A=(env DINK_E2E_TOKEN=token-a docker -H "$DOCKER_HOST" compose -p "$PROJECT_A" -f alias-compose.yaml)
COMPOSE_B=(env DINK_E2E_TOKEN=token-b docker -H "$DOCKER_HOST_B" compose -p "$PROJECT_B" -f alias-compose.yaml)
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${COMPOSE_A[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  "${COMPOSE_B[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

"${A[@]}" pull "$DINK_E2E_IMAGE" >/dev/null
"${B[@]}" pull "$DINK_E2E_IMAGE" >/dev/null
"${COMPOSE_A[@]}" up -d --wait --wait-timeout 180
"${COMPOSE_B[@]}" up -d --wait --wait-timeout 180
pass "both instances run their own Compose project in one namespace"

CONTAINER_A="$("${COMPOSE_A[@]}" ps -q web)"
CONTAINER_B="$("${COMPOSE_B[@]}" ps -q web)"
if "${A[@]}" ps -a --format '{{.ID}}' | grep -q "${CONTAINER_B:0:12}"; then
  fail "instance A listed instance B's container"
fi
pass "instance A cannot list instance B's container"
if "${B[@]}" ps -a --format '{{.ID}}' | grep -q "${CONTAINER_A:0:12}"; then
  fail "instance B listed instance A's container"
fi
pass "instance B cannot list instance A's container"
if "${A[@]}" inspect "$CONTAINER_B" >/dev/null 2>&1; then
  fail "instance A inspected instance B's container"
fi
pass "cross-instance inspect is denied"
if "${A[@]}" volume inspect "${PROJECT_B}_data" >/dev/null 2>&1; then
  fail "instance A inspected instance B's named volume"
fi
pass "cross-instance volume access is denied"
if "${A[@]}" network inspect "${PROJECT_B}_default" >/dev/null 2>&1; then
  fail "instance A inspected instance B's network"
fi
pass "cross-instance network access is denied"

WEB_A_IP="$("${A[@]}" inspect -f '{{.NetworkSettings.IPAddress}}' "$CONTAINER_A")"
WEB_B_IP="$("${B[@]}" inspect -f '{{.NetworkSettings.IPAddress}}' "$CONTAINER_B")"
CLIENT_A="$("${COMPOSE_A[@]}" ps -q client)"
CLIENT_B="$("${COMPOSE_B[@]}" ps -q client)"
if docker -H "$DOCKER_HOST" exec "$CLIENT_A" wget -T 3 -qO- "http://$WEB_B_IP:8080/" >/dev/null 2>&1; then
  fail "instance A workload reached instance B workload"
fi
pass "cross-instance workload traffic is denied"
if docker -H "$DOCKER_HOST_B" exec "$CLIENT_B" wget -T 3 -qO- "http://$WEB_A_IP:8080/" >/dev/null 2>&1; then
  fail "instance B workload reached instance A workload"
fi
pass "reverse cross-instance workload traffic is denied"
echo "TWO-INSTANCE OWNERSHIP PASS"
