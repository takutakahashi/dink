#!/usr/bin/env bash
# docker diff E2E for a running dink container with the registry handoff.
#
# Requirements:
#   DOCKER_HOST        dink daemon socket/address
#   DINK_E2E_IMAGE     image with tar in PATH, default busybox:1.37
#
# dink has no daemon-side writable layer. The diff reconstructs the base
# filesystem from the image's immutable registry digest and streams metadata
# from the owned Kubernetes Pod with the export exclusions. This scenario
# proves that a running container reports added, modified, and deleted rootfs
# paths, that named-volume, tmpfs, pseudo-filesystem, and kubelet-generated
# /etc mount contents stay hidden, and that the comparison does not restart
# the Pod. A stopped container must fail explicitly because stop deletes the
# Pod and its writable filesystem.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
STAMP="$(date +%s)-$RANDOM"
CONTAINER="dink-e2e-diff-$STAMP"
VOLUME="dink-e2e-diff-vol-$STAMP"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-diff.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

urlencode() {
  jq -rn --arg v "$1" '$v | @uri'
}

raw_changes() {
  local path="/containers/$(urlencode "$CONTAINER")/changes"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --show-error --max-time 120 \
        --unix-socket "${DOCKER_HOST#unix://}" -X GET \
        -o "$TMP/stopped.json" -w '%{http_code}' \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --show-error --max-time 120 -X GET \
        -o "$TMP/stopped.json" -w '%{http_code}' \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    http://*|https://*)
      curl --silent --show-error --max-time 120 -X GET \
        -o "$TMP/stopped.json" -w '%{http_code}' \
        "${DOCKER_HOST%/}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for the raw changes check: $DOCKER_HOST"
      ;;
  esac
}

# Docker CLI versions differ in whether they pad the kind column. Parse fields
# instead of anchoring at the start of the line, but still require the exact
# kind and the exact path.
diff_has() {
  awk -v kind="$1" -v path="$2" 'NF >= 2 && $1 == kind && $2 == path { found = 1 } END { exit !found }' "$TMP/diff.txt"
}

diff_has_any() {
  awk -v path="$1" 'NF >= 2 && ($2 == path || index($2, path "/") == 1) { found = 1 } END { exit !found }' "$TMP/diff.txt"
}

cleanup() {
  status=$?
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker volume rm -f "$VOLUME" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

for tool in jq curl; do
  command -v "$tool" >/dev/null || fail "$tool is required for the diff scenario"
done

docker pull "$IMAGE" >/dev/null
docker volume create "$VOLUME" >/dev/null
docker run -d --name "$CONTAINER" \
  --mount "type=volume,source=$VOLUME,target=/tmp/persistent" \
  --tmpfs /tmp/volatile \
  "$IMAGE" sleep 300 >/dev/null

STARTED_BEFORE="$(docker inspect -f '{{.State.StartedAt}}' "$CONTAINER")"
ID_BEFORE="$(docker inspect -f '{{.Id}}' "$CONTAINER")"

READY=0
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" sh -ec '
    printf "volume-sentinel" > /tmp/persistent/sentinel
    printf "tmpfs-sentinel" > /tmp/volatile/sentinel
    printf "dink diff new file\n" > /tmp/new-file
    mkdir -p /tmp/new-dir
    printf "nested\n" > /tmp/new-dir/nested
    printf "dink-diff-modify\n" >> /etc/passwd
    chmod 600 /etc/passwd
    rm -f /etc/group
  ' >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done
[[ "$READY" == 1 ]] || fail "container did not become ready"
pass "started a container with a named volume, tmpfs, and rootfs changes"

docker diff "$CONTAINER" >"$TMP/diff.txt" || fail "docker diff failed for a running container"
sed 's/^/  /' "$TMP/diff.txt"

diff_has A /tmp/new-file || fail "docker diff missing the added file"
diff_has A /tmp/new-dir || fail "docker diff missing the added directory"
diff_has A /tmp/new-dir/nested || fail "docker diff missing the nested added file"
diff_has C /tmp || fail "docker diff missing the surviving added-file ancestor"
diff_has C /etc || fail "docker diff missing the modified-file ancestor"
diff_has C /etc/passwd || fail "docker diff missing the modified base file"
diff_has D /etc/group || fail "docker diff missing the deleted base file"
pass "docker diff reports add, modify, and delete with surviving ancestor directories"

for hidden in /tmp/persistent /tmp/volatile /proc /sys /dev /dink; do
  if diff_has_any "$hidden"; then
    fail "docker diff leaked hidden mount $hidden"
  fi
done
for generated in /etc/hosts /etc/hostname /etc/resolv.conf; do
  if diff_has_any "$generated"; then
    fail "docker diff leaked kubelet-generated $generated"
  fi
done
pass "docker diff hides named-volume, tmpfs, pseudo-filesystem, and kubelet-generated mounts"

# Strip only the optional padding and kind column so paths that contain spaces
# are compared intact.
sed -E 's/^[[:space:]]*[ACD][[:space:]]+//; s/[[:space:]]+$//' "$TMP/diff.txt" >"$TMP/paths"
LC_ALL=C sort -c "$TMP/paths" || fail "docker diff paths are not sorted"
pass "docker diff returns paths in ascending order"

CHANGE_COUNT="$(wc -l <"$TMP/diff.txt" | tr -d ' ')"
[[ "$CHANGE_COUNT" -le 25 ]] || \
  fail "docker diff returned $CHANGE_COUNT changes; untouched base metadata may be mismatched"
pass "docker diff does not report untouched base files as modified ($CHANGE_COUNT entries)"

ID_AFTER="$(docker inspect -f '{{.Id}}' "$CONTAINER")"
STARTED_AFTER="$(docker inspect -f '{{.State.StartedAt}}' "$CONTAINER")"
[[ "$ID_AFTER" == "$ID_BEFORE" ]] || fail "docker diff changed the container ID"
[[ "$STARTED_AFTER" == "$STARTED_BEFORE" ]] || fail "docker diff restarted the container"
docker exec "$CONTAINER" test -f /tmp/new-file >/dev/null || fail "docker diff disturbed the live rootfs"
pass "docker diff does not restart the Pod or disturb the writable rootfs"

docker stop -t 0 "$CONTAINER" >/dev/null
STATUS="$(raw_changes)" || fail "raw changes request failed"
[[ "$STATUS" == 409 ]] || fail "raw changes of a stopped container returned HTTP $STATUS, want 409"
jq -er '.message | select(test("running"))' "$TMP/stopped.json" >/dev/null || \
  fail "stopped diff error did not explain the running-container requirement: $(cat "$TMP/stopped.json")"
pass "raw changes of a stopped container returns 409 with the running-container requirement"

echo "E2E DOCKER DIFF PASS ($IMAGE)"
