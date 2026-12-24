#!/usr/bin/env bash
# Compose multi-network E2E: a container attached to both networks must reach
# aliases on both, while a single-network member must neither resolve nor reach
# the other network's Pod IP.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-multinet-$(date +%s)-$RANDOM}"
export DINK_E2E_IMAGE="$IMAGE"
COMPOSE=(docker compose -p "$PROJECT" -f multi-network-compose.yaml)

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

docker pull "$IMAGE" >/dev/null
pass "image pull ($IMAGE)"

"${COMPOSE[@]}" up -d --wait --wait-timeout 240
pass "compose up --wait is healthy for dual- and single-network services"

FRONT_ID="$("${COMPOSE[@]}" ps -q front)"
BACK_ID="$("${COMPOSE[@]}" ps -q back)"
[[ -n "$FRONT_ID" && -n "$BACK_ID" ]] || fail "front/back containers are missing"
BACK_IP="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$BACK_ID")"
[[ -n "$BACK_IP" ]] || fail "back container has no Pod IP"

"${COMPOSE[@]}" exec -T client sh -c 'test "$(wget -qO- http://front:8080/)" = front-ready' </dev/null \
  || fail "dual-network client could not reach the front alias"
"${COMPOSE[@]}" exec -T client sh -c 'test "$(wget -qO- http://back:8080/)" = back-ready' </dev/null \
  || fail "dual-network client could not reach the back alias"
pass "dual-network client resolves and reaches both network aliases"

set +e
FRONT_DNS="$("${COMPOSE[@]}" exec -T front nslookup back.dink.local </dev/null 2>&1)"
FRONT_DNS_STATUS=$?
set -e
[[ "$FRONT_DNS_STATUS" -ne 0 ]] || fail "front-only member resolved back.dink.local despite network isolation: $FRONT_DNS"
pass "front-only member cannot resolve back.dink.local"

if "${COMPOSE[@]}" exec -T front wget -T 3 -qO- "http://$BACK_IP:8080/" </dev/null >/dev/null 2>&1; then
  fail "front-only member reached the back Pod IP $BACK_IP despite network isolation"
fi
pass "front-only member cannot reach the back Pod IP"

"${COMPOSE[@]}" down -v --remove-orphans
pass "compose down -v"
echo "MULTI-NETWORK E2E PASS (project $PROJECT)"
