#!/usr/bin/env bash
# Compose scale E2E: three replicas, then scale down to two. Verifies that the
# service alias resolves to exactly the live replica address set (parsed, not
# substring-matched), that every replica serves HTTP, and that DNS membership
# drops the removed replica.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-scale-$(date +%s)-$RANDOM}"
export DINK_E2E_IMAGE="$IMAGE"
COMPOSE=(docker compose -p "$PROJECT" -f scale-compose.yaml)

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

# nslookup prints the resolver before the answer. Read only the address lines
# after the Name: section and extract complete IPv4 addresses so that neither
# the resolver's :53 suffix nor a substring of another address can match.
resolve_web() {
  "${COMPOSE[@]}" exec -T client nslookup web </dev/null 2>/dev/null \
    | sed -n '/^Name:/,$p' \
    | grep -oE '([0-9]{1,3}\.){3}[0-9]{1,3}' \
    | sort -u
}

wait_for_alias_set() {
  local expected="$1" actual="" _
  for _ in $(seq 1 90); do
    actual="$(resolve_web 2>/dev/null || true)"
    [[ "$actual" == "$expected" ]] && break
    sleep 1
  done
  [[ "$actual" == "$expected" ]] || {
    printf 'expected web addresses:\n%s\nactual web addresses:\n%s\n' "$expected" "$actual" >&2
    return 1
  }
}

fetch_replica() {
  local ip="$1" body="" _
  for _ in $(seq 1 30); do
    body="$("${COMPOSE[@]}" exec -T client wget -q -O - "http://$ip:8080/" </dev/null 2>/dev/null || true)"
    [[ "$body" == "scale-ready" ]] && break
    sleep 1
  done
  printf '%s' "$body"
  [[ "$body" == "scale-ready" ]]
}

docker pull "$IMAGE" >/dev/null
pass "image pull ($IMAGE)"

"${COMPOSE[@]}" up -d --wait --wait-timeout 240 --scale web=3
mapfile -t IDS < <("${COMPOSE[@]}" ps -q web)
[[ "${#IDS[@]}" -eq 3 ]] || fail "expected 3 web replicas, got ${#IDS[@]}"
CLIENT_ID="$("${COMPOSE[@]}" ps -q client)"
[[ -n "$CLIENT_ID" ]] || fail "client container is missing"
pass "compose up --scale web=3 created three replicas"

declare -A IPS=()
for id in "${IDS[@]}"; do
  ip="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$id")"
  [[ -n "$ip" ]] || fail "replica $id has no Pod IP"
  IPS["$id"]="$ip"
done
EXPECTED3="$(printf '%s\n' "${IPS[@]}" | sort -u)"
[[ "$(wc -l <<<"$EXPECTED3")" -eq 3 ]] || fail "replicas do not have three distinct Pod IPs: $EXPECTED3"
pass "three replicas have three distinct Pod IPs"

wait_for_alias_set "$EXPECTED3" || fail "service alias web does not resolve exactly the three replica IPs"
pass "service alias web resolves exactly the three replica IPs"

for id in "${IDS[@]}"; do
  ip="${IPS[$id]}"
  body="$(fetch_replica "$ip")" || fail "replica $id at $ip did not serve scale-ready: [$body]"
done
pass "every replica serves HTTP on its Pod IP"

"${COMPOSE[@]}" up -d --wait --wait-timeout 240 --scale web=2
mapfile -t REMAINING < <("${COMPOSE[@]}" ps -q web)
[[ "${#REMAINING[@]}" -eq 2 ]] || fail "expected 2 web replicas after scale down, got ${#REMAINING[@]}"
pass "compose up --scale web=2 removed one replica"

declare -A REMAINING_IPS=()
for id in "${REMAINING[@]}"; do
  ip="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$id")"
  [[ -n "$ip" ]] || fail "remaining replica $id has no Pod IP"
  REMAINING_IPS["$id"]="$ip"
done
EXPECTED2="$(printf '%s\n' "${REMAINING_IPS[@]}" | sort -u)"
[[ "$(wc -l <<<"$EXPECTED2")" -eq 2 ]] || fail "remaining replicas do not have two distinct Pod IPs: $EXPECTED2"

REMOVED_IPS="$(comm -23 <(printf '%s\n' "$EXPECTED3") <(printf '%s\n' "$EXPECTED2"))"
[[ -n "$REMOVED_IPS" ]] || fail "scale-down did not remove an original replica IP"

wait_for_alias_set "$EXPECTED2" || fail "service alias web does not resolve exactly the two remaining replica IPs"
pass "DNS membership follows scale-down and resolves exactly the two remaining IPs"

for ip in $REMOVED_IPS; do
  ! resolve_web | grep -qx "$ip" || fail "DNS retained the removed replica IP $ip"
done
pass "removed replica IPs are absent from DNS"

for id in "${REMAINING[@]}"; do
  ip="${REMAINING_IPS[$id]}"
  body="$(fetch_replica "$ip")" || fail "remaining replica $id at $ip did not serve scale-ready: [$body]"
done
pass "every remaining replica serves HTTP after scale-down"

"${COMPOSE[@]}" down --remove-orphans
pass "compose down"
echo "SCALE E2E PASS (project $PROJECT)"
