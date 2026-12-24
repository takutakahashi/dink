#!/usr/bin/env bash
# docker commit E2E against a running dink daemon with the registry handoff.
#
# Requirements:
#   DOCKER_HOST                    dink daemon socket/address
#   DINK_E2E_COMMIT_REPOSITORY     registry base the daemon is configured to
#                                  push to (DINK_E2E_PUSH_REPOSITORY is accepted
#                                  as a fallback). It is used to build a unique
#                                  commit tag; dink scopes the actual push path
#                                  from its --registry-push configuration.
#   optional DINK_E2E_IMAGE        image with tar in PATH, default busybox:1.37
#
# The scenario commits a running container without pausing it. dink has no
# retained stopped filesystem, so the container must stay running for the
# rootfs stream and the client must pass --no-pause (docker pause is not
# supported for a PID-1 workload). It then runs the committed image with
# --pull=never and inspects the saved rootfs layer. The layer must contain the
# rootfs sentinel while omitting named-volume, tmpfs, and kubelet-generated
# /etc files. A raw commit request for the stopped container must fail with
# HTTP 501 instead of fabricating a filesystem.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
REPOSITORY="${DINK_E2E_COMMIT_REPOSITORY:-${DINK_E2E_PUSH_REPOSITORY:-}}"
: "${REPOSITORY:?set DINK_E2E_COMMIT_REPOSITORY (or DINK_E2E_PUSH_REPOSITORY) to the registry base configured on the daemon}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
STAMP="$(date +%s)-$RANDOM"
CONTAINER="dink-e2e-commit-$STAMP"
VOLUME="dink-e2e-commit-vol-$STAMP"
TAG_NAME="commit-$STAMP"
REPO="${REPOSITORY%/}/commit-proof"
IMAGE_TAG="$REPO:$TAG_NAME"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-commit.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

urlencode() {
  jq -rn --arg v "$1" '$v | @uri'
}

raw_commit() {
  local path="/commit?container=$(urlencode "$CONTAINER")&repo=$(urlencode "$REPO")&tag=$(urlencode "$TAG_NAME")&pause=0"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --show-error --max-time 120 \
        --unix-socket "${DOCKER_HOST#unix://}" -X POST \
        -o "$TMP/stopped.json" -w '%{http_code}' \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --show-error --max-time 120 -X POST \
        -o "$TMP/stopped.json" -w '%{http_code}' \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    http://*|https://*)
      curl --silent --show-error --max-time 120 -X POST \
        -o "$TMP/stopped.json" -w '%{http_code}' \
        "${DOCKER_HOST%/}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for the raw commit check: $DOCKER_HOST"
      ;;
  esac
}

cleanup() {
  status=$?
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker volume rm -f "$VOLUME" >/dev/null 2>&1 || true
  docker image rm -f "$IMAGE_TAG" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

for tool in jq tar curl; do
  command -v "$tool" >/dev/null || fail "$tool is required for the commit scenario"
done

docker pull "$IMAGE" >/dev/null
docker volume create "$VOLUME" >/dev/null
docker run -d --name "$CONTAINER" \
  --mount "type=volume,source=$VOLUME,target=/work/persistent" \
  --tmpfs /work/volatile \
  "$IMAGE" sleep 300 >/dev/null

READY=0
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" sh -ec '
    printf "rootfs commit proof\n" > /work/root-file
    printf "volume-sentinel" > /work/persistent/sentinel
    printf "tmpfs-sentinel" > /work/volatile/sentinel
    test -s /etc/hosts && test -s /etc/hostname && test -s /etc/resolv.conf
  ' >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done
[[ "$READY" == 1 ]] || fail "container did not become ready"
pass "started a container with a named volume and tmpfs and wrote the sentinels"

COMMIT_ID="$(docker commit --no-pause --author 'Dink E2E Commit' "$CONTAINER" "$IMAGE_TAG")" || \
  fail "docker commit failed; the daemon needs a working --registry-push handoff"
[[ "$COMMIT_ID" == sha256:* ]] || fail "docker commit returned $COMMIT_ID, want a sha256: config ID"
[[ "$(docker image inspect -f '{{.Id}}' "$IMAGE_TAG")" == "$COMMIT_ID" ]] || \
  fail "committed tag does not resolve to the returned config ID"
[[ "$(docker image inspect -f '{{.Author}}' "$IMAGE_TAG")" == 'Dink E2E Commit' ]] || \
  fail "committed image did not retain the OCI author"
pass "docker commit --no-pause retains the author and returns the Docker config ID"

MANIFEST_REF="$(docker image inspect -f '{{if .RepoDigests}}{{index .RepoDigests 0}}{{end}}' "$IMAGE_TAG")"
[[ "$MANIFEST_REF" == *@sha256:* ]] || fail "committed image has no manifest RepoDigest: $MANIFEST_REF"
[[ "${MANIFEST_REF##*@}" != "$COMMIT_ID" ]] || \
  fail "RepoDigests records the config ID instead of the manifest digest"
pass "committed image records the manifest digest separately from the config ID"

ROOTFS_CONTENT="$(docker run --rm --pull=never "$IMAGE_TAG" cat /work/root-file)" || \
  fail "could not run the committed image with --pull=never"
[[ "$ROOTFS_CONTENT" == 'rootfs commit proof' ]] || \
  fail "committed rootfs content is '$ROOTFS_CONTENT', want the running container's file"
pass "docker run --pull=never starts the committed rootfs"

docker image save "$IMAGE_TAG" >"$TMP/saved.tar" || fail "docker image save failed"
tar -xOf "$TMP/saved.tar" manifest.json >"$TMP/manifest.json" || fail "saved archive has no manifest.json"
LAYER="$(jq -er '.[0].Layers[-1]' "$TMP/manifest.json")" || fail "saved archive manifest has no layer"
tar -xOf "$TMP/saved.tar" "$LAYER" >"$TMP/layer.tar" || fail "saved archive is missing layer $LAYER"
tar -tf "$TMP/layer.tar" | sed 's|^\./||' >"$TMP/members"
grep -Fqx 'work/root-file' "$TMP/members" || fail "committed layer omitted the rootfs sentinel"
if grep -E '^(work/(persistent|volatile)/sentinel|etc/(hosts|hostname|resolv\.conf))$' "$TMP/members"; then
  fail "committed layer included mounted volume/tmpfs data or kubelet-generated files"
fi
pass "committed layer excludes mounted data and kubelet-generated /etc files"

docker stop -t 0 "$CONTAINER" >/dev/null
STATUS="$(raw_commit)" || fail "raw commit request failed"
[[ "$STATUS" == 501 ]] || fail "raw commit of a stopped container returned HTTP $STATUS, want 501"
jq -er '.message | select(contains("not retained") or contains("does not retain"))' "$TMP/stopped.json" >/dev/null || \
  fail "stopped commit error did not explain that dink retains no filesystem: $(cat "$TMP/stopped.json")"
pass "raw commit of a stopped container returns HTTP 501 with the non-retained-filesystem reason"

echo "E2E DOCKER COMMIT PASS ($IMAGE_TAG)"
