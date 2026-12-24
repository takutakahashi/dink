#!/usr/bin/env bash
# Docker image push E2E for a running dink daemon.
#
# Requirements:
#   DOCKER_HOST=unix:///path/to/dink.sock (or a loopback tcp address)
#   DINK_E2E_PUSH_REPOSITORY=host:port/base  registry repository the daemon can push to
#   optional DINK_E2E_IMAGE (default busybox:1.37)
#
# The destination uses a nested repository path and a non-latest tag, matching
# Docker CLI's repository-in-path plus ?tag= request. The script untags its
# destination, pulls it back from the registry, and then removes only that tag.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
: "${DINK_E2E_PUSH_REPOSITORY:?set DINK_E2E_PUSH_REPOSITORY to a registry base the daemon can push to}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
TAG="${DINK_E2E_PUSH_TAG:-revision-$(date +%s)-$RANDOM}"
DEST="${DINK_E2E_PUSH_REPOSITORY%/}/dink-e2e/push:${TAG}"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

cleanup() {
  status=$?
  docker image rm "$DEST" >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

docker pull "$IMAGE" >/dev/null
pass "source image pull ($IMAGE)"

SOURCE_ID="$(docker image inspect --format '{{.Id}}' "$IMAGE")"
[[ -n "$SOURCE_ID" ]] || fail "source image has no ID"
docker tag "$IMAGE" "$DEST"
pass "tag nested destination ($DEST)"

PUSH_OUTPUT="$(docker push "$DEST" 2>&1)" || fail "docker push failed: $PUSH_OUTPUT"
grep -q 'digest: sha256:' <<<"$PUSH_OUTPUT" || fail "docker push output did not report a digest: $PUSH_OUTPUT"
pass "docker push reports a manifest digest"

# Remove the local destination tag, then pull the destination back from the
# registry. A no-op or purely local push would fail this pull.
docker image rm "$DEST" >/dev/null
if docker image inspect "$DEST" >/dev/null 2>&1; then
  fail "destination tag survived tag-scoped removal"
fi
docker pull "$DEST" >/dev/null
pass "pulled the pushed destination back from the registry"
PULLED_ID="$(docker image inspect --format '{{.Id}}' "$DEST")"
[[ "$PULLED_ID" == "$SOURCE_ID" ]] || fail "pulled image ID $PULLED_ID differs from source $SOURCE_ID"

docker image rm "$DEST" >/dev/null
docker image inspect "$IMAGE" >/dev/null
[[ "$(docker image inspect --format '{{.Id}}' "$IMAGE")" == "$SOURCE_ID" ]] || fail "cleanup changed the source image ID"
pass "cleanup preserved the source image"

echo "PASS image push ($DEST)"
