#!/usr/bin/env bash
# Positive Compose network_mode:service:X scenario.
#
# All members are created before the owner starts, so dink can place them in
# one Pod. The sidecar must share the owner's network and loopback namespace,
# while stop/start/remove of the sidecar must not affect the owner. Dynamic
# joins after the owner Pod exists remain explicitly unsupported.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-netmode-$(date +%s)-$RANDOM}"
export DINK_E2E_IMAGE="$IMAGE"
COMPOSE=(docker compose -p "$PROJECT" -f network-mode-compose.yaml)
LATE_NAME="${PROJECT}-late"
EXIT_OWNER_NAME="${PROJECT}-exit-owner"
EXIT_PEER_NAME="${PROJECT}-exit-peer"
STOP_OWNER_NAME="${PROJECT}-stop-owner"
STOP_PEER_NAME="${PROJECT}-stop-peer"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

cleanup() {
  status=$?
  docker rm -f "$LATE_NAME" >/dev/null 2>&1 || true
  docker rm -f "$EXIT_PEER_NAME" "$EXIT_OWNER_NAME" >/dev/null 2>&1 || true
  docker rm -f "$STOP_PEER_NAME" "$STOP_OWNER_NAME" >/dev/null 2>&1 || true
  "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

wait_running() {
  local id=$1
  for _ in $(seq 1 120); do
    [[ "$(docker inspect -f '{{.State.Running}}' "$id" 2>/dev/null || true)" == true ]] && return 0
    sleep 1
  done
  return 1
}

owner_http() {
  docker exec "$WEB_ID" wget -T 2 -qO- http://127.0.0.1:8080/ 2>/dev/null | grep -q network-mode-owner
}

wait_owner_http() {
  for _ in $(seq 1 60); do
    owner_http && return 0
    sleep 1
  done
  return 1
}

docker pull "$IMAGE" >/dev/null
pass "image pull ($IMAGE)"

# Compose creates every service before any start request. This is the supported
# membership contract: the owner's Pod includes both containers from creation.
"${COMPOSE[@]}" create >/dev/null
WEB_ID="$("${COMPOSE[@]}" ps -a -q web)"
SIDE_ID="$("${COMPOSE[@]}" ps -a -q sidecar)"
[[ -n "$WEB_ID" && -n "$SIDE_ID" ]] || fail "compose create did not return both containers"

"${COMPOSE[@]}" start web >/dev/null
wait_owner_http || fail "owner did not serve HTTP after start"
[[ "$(docker inspect -f '{{.State.Running}}' "$SIDE_ID")" == false ]] || fail "peer started before its own start gate was opened"
pass "owner starts independently while the peer remains created"

"${COMPOSE[@]}" start sidecar >/dev/null
wait_running "$SIDE_ID" || fail "peer did not reach running after its gate opened"
WEB_IP="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$WEB_ID")"
SIDE_IP="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$SIDE_ID")"
[[ -n "$WEB_IP" && "$WEB_IP" == "$SIDE_IP" ]] || fail "owner and peer do not report the same Pod IP ($WEB_IP vs $SIDE_IP)"
pass "owner and peer share one Pod network namespace"

for _ in $(seq 1 30); do
  docker logs "$SIDE_ID" 2>&1 | grep -q peer-loopback-ready && break
  sleep 1
done
docker logs "$SIDE_ID" 2>&1 | grep -q peer-loopback-ready || fail "peer logs do not show loopback HTTP to the owner"
pass "peer process reaches the owner over 127.0.0.1"

docker exec "$SIDE_ID" wget -T 3 -qO- http://127.0.0.1:8080/ | grep -q network-mode-owner || fail "peer exec cannot reach owner loopback"
pass "peer exec reaches owner loopback"

docker stop "$SIDE_ID" >/dev/null
[[ "$(docker inspect -f '{{.State.Running}}' "$SIDE_ID")" == false ]] || fail "peer still reports running after stop"
[[ "$(docker inspect -f '{{.State.Running}}' "$WEB_ID")" == true ]] || fail "stopping the peer stopped the owner"
wait_owner_http || fail "owner stopped serving after the peer was stopped"
pass "stopping the peer leaves the owner running and serving"

docker start "$SIDE_ID" >/dev/null
wait_running "$SIDE_ID" || fail "peer did not restart in the existing owner Pod generation"
docker exec "$SIDE_ID" wget -T 3 -qO- http://127.0.0.1:8080/ | grep -q network-mode-owner || fail "restarted peer cannot reach owner loopback"
pass "peer restarts independently in the current owner Pod generation"

set +e
OUT="$(docker create --name "$LATE_NAME" --network "container:$WEB_ID" "$IMAGE" true 2>&1)"
STATUS=$?
set -e
[[ "$STATUS" -ne 0 ]] || fail "dynamic join succeeded after the owner Pod was created"
grep -q "dynamic joins are not supported" <<<"$OUT" || fail "unexpected dynamic-join error: $OUT"
pass "late shared-network join is rejected while the owner Pod exists"

# A peer can exit naturally while its owner remains running. Kubernetes keeps
# the terminated member's log while the owner Pod exists, so docker logs must
# use the retained owned Pod instead of requiring a running member.
EXIT_OWNER_ID="$(docker create --name "$EXIT_OWNER_NAME" "$IMAGE" \
  sh -c 'mkdir -p /www; echo natural-exit-owner > /www/index.html; exec httpd -f -p 8082 -h /www')"
EXIT_PEER_ID="$(docker create --name "$EXIT_PEER_NAME" --network "container:$EXIT_OWNER_ID" "$IMAGE" \
  sh -c 'echo peer-natural-exit; exit 23')"
docker start "$EXIT_OWNER_ID" >/dev/null
wait_running "$EXIT_OWNER_ID" || fail "natural-exit owner did not start"
docker start "$EXIT_PEER_ID" >/dev/null
PEER_EXIT="$(docker wait "$EXIT_PEER_ID")"
[[ "$PEER_EXIT" == 23 ]] || fail "natural-exit peer wait returned $PEER_EXIT, want 23"
[[ "$(docker inspect -f '{{.State.Running}} {{.State.ExitCode}}' "$EXIT_PEER_ID")" == "false 23" ]] || fail "natural-exit peer inspect did not report exited 23"
docker logs "$EXIT_PEER_ID" 2>&1 | grep -q peer-natural-exit || fail "docker logs lost a naturally exited group member"
[[ "$(docker inspect -f '{{.State.Running}}' "$EXIT_OWNER_ID")" == true ]] || fail "natural peer exit stopped the owner"
docker exec "$EXIT_OWNER_ID" wget -T 3 -qO- http://127.0.0.1:8082/ | grep -q natural-exit-owner || fail "owner stopped serving after a peer natural exit"
pass "natural peer exit reports 23, retains logs, and leaves the owner serving"

docker rm -f "$EXIT_PEER_ID" >/dev/null
[[ "$(docker inspect -f '{{.State.Running}}' "$EXIT_OWNER_ID")" == true ]] || fail "removing an exited peer stopped the owner"
pass "removing a naturally exited peer leaves the owner running"


# Stopping the owner deletes the shared Pod generation. Every member record
# must report stopped, and a peer must not restart without that owner Pod.
STOP_OWNER_ID="$(docker create --name "$STOP_OWNER_NAME" "$IMAGE" sleep 300)"
STOP_PEER_ID="$(docker create --name "$STOP_PEER_NAME" --network "container:$STOP_OWNER_ID" "$IMAGE" sleep 300)"
docker start "$STOP_OWNER_ID" >/dev/null
wait_running "$STOP_OWNER_ID" || fail "owner-stop fixture owner did not start"
docker start "$STOP_PEER_ID" >/dev/null
wait_running "$STOP_PEER_ID" || fail "owner-stop fixture peer did not start"

docker stop "$STOP_OWNER_ID" >/dev/null
[[ "$(docker inspect -f '{{.State.Running}}' "$STOP_OWNER_ID")" == false ]] || fail "owner still reports running after stop"
for _ in $(seq 1 30); do
  [[ "$(docker inspect -f '{{.State.Running}}' "$STOP_PEER_ID" 2>/dev/null || true)" == false ]] && break
  sleep 1
done
[[ "$(docker inspect -f '{{.State.Running}}' "$STOP_PEER_ID")" == false ]] || fail "stopping the owner left the peer running"

set +e
OUT="$(docker start "$STOP_PEER_ID" 2>&1)"
STATUS=$?
set -e
[[ "$STATUS" -ne 0 ]] || fail "peer restarted without a live owner Pod"
grep -q "has no live Kubernetes Pod" <<<"$OUT" || fail "unexpected peer-restart error: $OUT"
pass "stopping the owner ends the group and rejects a peer restart without the owner Pod"
docker rm -f "$SIDE_ID" >/dev/null
[[ "$(docker inspect -f '{{.State.Running}}' "$WEB_ID")" == true ]] || fail "removing the peer stopped the owner"
wait_owner_http || fail "owner stopped serving after peer removal"
pass "removing the peer leaves the owner running and serving"

"${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
echo "NETWORK MODE SHARED-LOOPBACK PASS (project $PROJECT)"
