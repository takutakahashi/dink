#!/usr/bin/env bash
# Two Compose projects on one dink daemon must reuse the same service alias
# ("web") without crossing networks, zones, or responses.
set -Eeuo pipefail
cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
export DINK_E2E_IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
STAMP="$(date +%s)"
PROJECT_A="dinka-${STAMP}"
PROJECT_B="dinkb-${STAMP}"
COMPOSE_A=(env DINK_E2E_TOKEN=token-a docker compose -p "$PROJECT_A" -f alias-compose.yaml)
COMPOSE_B=(env DINK_E2E_TOKEN=token-b docker compose -p "$PROJECT_B" -f alias-compose.yaml)
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${COMPOSE_A[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  "${COMPOSE_B[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

docker pull "$DINK_E2E_IMAGE" >/dev/null
"${COMPOSE_A[@]}" up -d --wait --wait-timeout 180
"${COMPOSE_B[@]}" up -d --wait --wait-timeout 180
pass "two projects with identical web/client service names are healthy"

CLIENT_A="$("${COMPOSE_A[@]}" ps -q client)"
CLIENT_B="$("${COMPOSE_B[@]}" ps -q client)"
WEB_A="$("${COMPOSE_A[@]}" ps -q web)"
WEB_B="$("${COMPOSE_B[@]}" ps -q web)"
WEB_A_IP="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$WEB_A")"
WEB_B_IP="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$WEB_B")"

[[ "$(docker exec "$CLIENT_A" wget -qO- http://web:8080/)" == token-a ]] || fail "project A resolved the wrong web alias"
pass "project A short alias resolves its own web"
[[ "$(docker exec "$CLIENT_B" wget -qO- http://web:8080/)" == token-b ]] || fail "project B resolved the wrong web alias"
pass "project B short alias resolves its own web"
[[ "$(docker exec "$CLIENT_A" wget -qO- http://web.dink.local:8080/)" == token-a ]] || fail "project A FQDN resolved the wrong web"
pass "project A FQDN resolves its own web"
[[ "$(docker exec "$CLIENT_B" wget -qO- http://web.dink.local:8080/)" == token-b ]] || fail "project B FQDN resolved the wrong web"
pass "project B FQDN resolves its own web"

if docker exec "$CLIENT_A" wget -T 3 -qO- "http://$WEB_B_IP:8080/" >/dev/null 2>&1; then
  fail "project A reached project B's workload Pod IP"
fi
pass "project A cannot reach project B workload Pod IP"
if docker exec "$CLIENT_B" wget -T 3 -qO- "http://$WEB_A_IP:8080/" >/dev/null 2>&1; then
  fail "project B reached project A's workload Pod IP"
fi
pass "project B cannot reach project A workload Pod IP"

# Reconcile after removing A: B must keep resolving its own alias and must not
# inherit any stale alias data from the intersecting-zone resync path.
"${COMPOSE_A[@]}" down --remove-orphans >/dev/null
[[ "$(docker exec "$CLIENT_B" wget -qO- http://web:8080/)" == token-b ]] || fail "project B alias changed after project A was removed"
pass "project B alias survives project A removal"
echo "ALIAS ISOLATION PASS"
