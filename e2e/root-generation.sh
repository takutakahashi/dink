#!/usr/bin/env bash
# Instance root-generation liveness across two dink daemons in one namespace.
#
# This scenario is deliberately destructive to daemon A: it deletes A's root
# ConfigMap with foreground cascade and recreates the same name/metadata with a
# new UID. The running daemon must then refuse mutations (409) until it is
# restarted. Use a disposable E2E namespace, and restart daemon A afterwards so
# it adopts the recreated root generation.
#
# Requires:
#   DOCKER_HOST          daemon A (unix:// socket or tcp:// address)
#   DOCKER_HOST_B        daemon B with a different --scope
#   DINK_E2E_NAMESPACE   namespace both daemons run in
#   DINK_E2E_SCOPE_A     --scope of daemon A (the root ConfigMap annotation)
#   KUBECONFIG           get/create/delete on ConfigMaps in that namespace
#   kubectl, jq, curl
set -Eeuo pipefail
cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to dink daemon A}"
: "${DOCKER_HOST_B:?set DOCKER_HOST_B to a second dink daemon in the same namespace}"
: "${DINK_E2E_NAMESPACE:?set DINK_E2E_NAMESPACE to the namespace both daemons use}"
: "${DINK_E2E_SCOPE_A:?set DINK_E2E_SCOPE_A to the --scope of daemon A}"
for tool in kubectl jq curl; do
  command -v "$tool" >/dev/null || { printf 'FAIL  %s is required\n' "$tool" >&2; exit 1; }
done

DOCKER_API=""
CURL_OPTS=()
case "$DOCKER_HOST" in
  unix://) printf 'FAIL  DOCKER_HOST unix URL has no socket path\n' >&2; exit 1 ;;
  unix://*) DOCKER_API="http://localhost"; CURL_OPTS=(--unix-socket "${DOCKER_HOST#unix://}") ;;
  tcp://*) DOCKER_API="http://${DOCKER_HOST#tcp://}" ;;
  http://*|https://*) DOCKER_API="$DOCKER_HOST" ;;
  *) printf 'FAIL  unsupported DOCKER_HOST scheme\n' >&2; exit 1 ;;
esac

STAMP="$(date +%s)"
LIVE_VOL="dink-e2e-rootgen-${STAMP}-live"
STALE_VOL="dink-e2e-rootgen-${STAMP}-stale"
STALE2_VOL="dink-e2e-rootgen-${STAMP}-stale2"
SIBLING_VOL="dink-e2e-rootgen-${STAMP}-sibling"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/dink-rootgen.XXXXXX")"
BODY_FILE="$WORKDIR/response"
ROOT_DELETED=0

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
k() { kubectl -n "$DINK_E2E_NAMESPACE" "$@"; }
sibling_roots() {
  k get configmap -l dink.io/kind=instance -o json |
    jq -r --arg name "$ROOT_NAME" \
      '.items[] | select(.metadata.name != $name) | "\(.metadata.name)=\(.metadata.uid)"' |
    sort
}

cleanup() {
  status=$?
  docker -H "$DOCKER_HOST_B" volume rm "$SIBLING_VOL" >/dev/null 2>&1 || true
  rm -rf "$WORKDIR"
  if [[ "$ROOT_DELETED" == 1 && "$status" -ne 0 ]]; then
    printf 'NOTE  daemon A%s root was deleted by this run; restart it if the scenario failed before recreating the root\n' \
      " (${DINK_E2E_SCOPE_A})" >&2
  fi
  exit "$status"
}
trap cleanup EXIT

post_volume() {
  curl -sS "${CURL_OPTS[@]}" -X POST -H 'Content-Type: application/json' \
    --data "{\"Name\":\"$1\"}" -o "$BODY_FILE" -w '%{http_code}' \
    "$DOCKER_API/v1.53/volumes/create"
}

expect_conflict() {
  local label=$1 needle=$2 name=$3 status
  status="$(post_volume "$name")"
  if [[ "$status" != 409 ]]; then
    cat "$BODY_FILE" >&2 || true
    fail "$label: expected HTTP 409, got ${status:-no response}"
  fi
  if ! grep -qi -- "$needle" "$BODY_FILE"; then
    cat "$BODY_FILE" >&2 || true
    fail "$label: response does not mention ${needle}"
  fi
  pass "$label"
}

ROOTS_JSON="$(k get configmap -l dink.io/kind=instance -o json)"
mapfile -t ROOT_NAMES < <(jq -r --arg scope "$DINK_E2E_SCOPE_A" \
  '.items[] | select(.metadata.annotations["dink.io/scope"] == $scope) | .metadata.name' <<<"$ROOTS_JSON")
[[ "${#ROOT_NAMES[@]}" -eq 1 ]] || \
  fail "expected exactly one instance root for scope ${DINK_E2E_SCOPE_A}, found ${#ROOT_NAMES[@]}"
ROOT_NAME="${ROOT_NAMES[0]}"
ROOT_JSON="$(k get configmap "$ROOT_NAME" -o json)"
jq -e '.metadata.labels["dink.io/managed"] == "true" and
       .metadata.labels["dink.io/kind"] == "instance" and
       (.metadata.annotations["dink.io/scope"] // "") != ""' >/dev/null <<<"$ROOT_JSON" || \
  fail "ConfigMap ${ROOT_NAME} is not a managed dink instance root"
OLD_UID="$(jq -er '.metadata.uid' <<<"$ROOT_JSON")"

SIBLINGS_BEFORE="$(jq -r --arg name "$ROOT_NAME" \
  '.items[] | select(.metadata.name != $name) | "\(.metadata.name)=\(.metadata.uid)"' <<<"$ROOTS_JSON" | sort)"
[[ -n "$SIBLINGS_BEFORE" ]] || \
  fail "no sibling instance root found; daemon B must run with a different --scope in this namespace"

if ! docker -H "$DOCKER_HOST" volume create "$LIVE_VOL" >/dev/null 2>"$WORKDIR/live.err"; then
  cat "$WORKDIR/live.err" >&2 || true
  fail "daemon A rejected a live-root volume create; if an earlier run changed its root, restart daemon A first"
fi
pass "daemon A accepts a volume create while its root is live"

ROOT_DELETED=1
k delete configmap "$ROOT_NAME" --cascade=foreground --wait=true >/dev/null
LEFT_CM="$(k get configmap -l "dink.io/instance=$OLD_UID" -o name)"
LEFT_PVC="$(k get pvc -l "dink.io/instance=$OLD_UID" -o name)"
[[ -z "$LEFT_CM$LEFT_PVC" ]] || \
  fail "foreground root deletion left owned objects behind: ${LEFT_CM} ${LEFT_PVC}"
pass "foreground root deletion garbage-collects owned records"
[[ "$(sibling_roots)" == "$SIBLINGS_BEFORE" ]] || \
  fail "deleting daemon A's root changed a sibling instance root"
pass "sibling instance roots are untouched by the deletion"

expect_conflict "daemon A refuses mutations while its root is missing" "restart the dink daemon" "$STALE_VOL"

jq 'del(.metadata.uid, .metadata.resourceVersion, .metadata.creationTimestamp,
        .metadata.managedFields, .metadata.generation, .metadata.selfLink,
        .metadata.deletionTimestamp, .metadata.deletionGracePeriodSeconds, .status)' \
  <<<"$ROOT_JSON" | k create -f - >/dev/null
NEW_UID="$(k get configmap "$ROOT_NAME" -o jsonpath='{.metadata.uid}')"
[[ -n "$NEW_UID" && "$NEW_UID" != "$OLD_UID" ]] || \
  fail "recreated root ${ROOT_NAME} does not have a new UID"
pass "same-name/same-metadata root recreated with a new UID"

expect_conflict "daemon A refuses mutations against the recreated root's new UID" "different instance" "$STALE2_VOL"

[[ "$(sibling_roots)" == "$SIBLINGS_BEFORE" ]] || \
  fail "recreating daemon A's root changed a sibling instance root"

docker -H "$DOCKER_HOST_B" volume create "$SIBLING_VOL" >/dev/null
docker -H "$DOCKER_HOST_B" volume rm "$SIBLING_VOL" >/dev/null
pass "sibling daemon B stays writable after daemon A's root generation changed"

printf 'NOTE  restart daemon A%s so it adopts the recreated root generation\n' " (${DINK_E2E_SCOPE_A})"
echo 'ROOT GENERATION PASS'
