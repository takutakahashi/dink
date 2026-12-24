#!/usr/bin/env bash
# Registry-direct image distribution metadata E2E for a running dink daemon.
#
# Requirements:
#   DOCKER_HOST=unix:///path/to/dink.sock (or a loopback tcp address)
#   DINK_E2E_PUSH_REPOSITORY=host:port/base  registry base the daemon can push to
#   optional DINK_E2E_IMAGE (default busybox:1.37)
#   optional DINK_E2E_DISTRIBUTION_PLATFORM (default linux/amd64)
#
# The script pushes one platform-specific image to a nested repository, removes
# the local tag, and then asks GET /distribution/{name}/json for that tag. A
# successful response must name the registry manifest digest and the platform
# recorded in the image configuration, proving the endpoint read registry
# metadata instead of a stale local record. Full and abbreviated image IDs must
# resolve to the same immutable manifest digest, and an unknown tag must return
# Docker's 404 response.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
: "${DINK_E2E_PUSH_REPOSITORY:?set DINK_E2E_PUSH_REPOSITORY to a registry base the daemon can push to}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PLATFORM="${DINK_E2E_DISTRIBUTION_PLATFORM:-linux/amd64}"
TAG="${DINK_E2E_DISTRIBUTION_TAG:-distribution-$(date +%s)-$RANDOM}"
DEST="${DINK_E2E_PUSH_REPOSITORY%/}/dink-e2e/distribution:${TAG}"
REPO="${DEST%:*}"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-distribution.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

cleanup() {
  status=$?
  docker image rm -f "$DEST" >/dev/null 2>&1 || true
  docker image rm -f "$REPO@${DIGEST:-}" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

for tool in curl jq; do
  command -v "$tool" >/dev/null || fail "$tool is required"
done
[[ "$PLATFORM" == */* ]] || fail "DINK_E2E_DISTRIBUTION_PLATFORM must be GOOS/GOARCH"
PLATFORM_OS="${PLATFORM%%/*}"
PLATFORM_ARCH="${PLATFORM#*/}"

distribution_get() {
  local name="$1" out="$2" headers="$3" auth="${4:-}"
  local -a request=(--silent --show-error --max-time 120 -D "$headers" -o "$out")
  if [[ -n "$auth" ]]; then
    request+=(-H "X-Registry-Auth: $auth")
  fi
  case "$DOCKER_HOST" in
    unix://*)
      curl "${request[@]}" --unix-socket "${DOCKER_HOST#unix://}" \
        "http://localhost/v1.53/distribution/${name}/json"
      ;;
    tcp://*)
      curl "${request[@]}" \
        "http://${DOCKER_HOST#tcp://}/v1.53/distribution/${name}/json"
      ;;
    *)
      fail "unsupported DOCKER_HOST for distribution checks: $DOCKER_HOST"
      ;;
  esac
}

http_status() { awk 'NR==1 {print $2}' "$1"; }

assert_distribution() {
  local name="$1" expected="$2" label="$3" auth="${4:-}"
  local out="$TMP/response.json" headers="$TMP/headers"
  distribution_get "$name" "$out" "$headers" "$auth"
  local status; status="$(http_status "$headers")"
  [[ "$status" == 200 ]] || fail "$label returned HTTP $status: $(cat "$out")"
  local digest; digest="$(jq -r '.Descriptor.digest // empty' "$out")"
  [[ "$digest" == "$expected" ]] || fail "$label reported digest $digest, want $expected"
  local media; media="$(jq -r '.Descriptor.mediaType // empty' "$out")"
  case "$media" in
    application/vnd.docker.distribution.manifest.v2+json|application/vnd.oci.image.manifest.v1+json) ;;
    *) fail "$label returned unexpected media type: $media" ;;
  esac
  local size; size="$(jq -r '.Descriptor.size // 0' "$out")"
  [[ "$size" =~ ^[0-9]+$ && "$size" -gt 0 ]] || fail "$label returned an invalid descriptor size: $size"
  jq -e --arg os "$PLATFORM_OS" --arg arch "$PLATFORM_ARCH" \
    '.Platforms[]? | select(.os == $os and .architecture == $arch)' "$out" >/dev/null || \
    fail "$label did not report the $PLATFORM platform: $(cat "$out")"
}

docker pull "$IMAGE" >/dev/null
pass "source image pull ($IMAGE)"
SOURCE_PLATFORM="$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$IMAGE")"
[[ "$SOURCE_PLATFORM" == "$PLATFORM" || "$SOURCE_PLATFORM" == "${PLATFORM%/*}" ]] || \
  fail "$IMAGE is $SOURCE_PLATFORM, not $PLATFORM; set DINK_E2E_DISTRIBUTION_PLATFORM or DINK_E2E_IMAGE"

docker tag "$IMAGE" "$DEST"
PUSH_OUTPUT="$(docker push "$DEST" 2>&1)" || fail "docker push failed: $PUSH_OUTPUT"
DIGEST="$(grep -o 'digest: sha256:[0-9a-f]\{64\}' <<<"$PUSH_OUTPUT" | tail -1 | awk '{print $2}')"
[[ "$DIGEST" == sha256:* ]] || fail "docker push did not report a manifest digest: $PUSH_OUTPUT"
pass "pushed $DEST ($DIGEST)"

# Remove the local alias so the named request cannot be satisfied from a tag
# record. The endpoint must still read the pushed manifest from the registry.
docker image rm "$DEST" >/dev/null
if docker image inspect "$DEST" >/dev/null 2>&1; then
  fail "local tag $DEST survived removal"
fi
assert_distribution "$DEST" "$DIGEST" "named distribution inspect"
pass "unpulled named reference resolved from registry metadata"

# Moby ignores a malformed X-Registry-Auth and retries anonymously, so an
# anonymous registry must still answer successfully.
assert_distribution "$DEST" "$DIGEST" "malformed X-Registry-Auth inspect" "not-base64"
pass "malformed X-Registry-Auth was ignored"

# Pull the manifest by its immutable digest; the resulting image ID must map
# back to the same registry object for both full and abbreviated forms.
docker pull "$REPO@$DIGEST" >/dev/null
FULL_ID="$(docker image inspect --format '{{.Id}}' "$REPO@$DIGEST")"
[[ "$FULL_ID" == sha256:* ]] || fail "registry digest pull did not report a Docker image ID"
SHORT_ID="${FULL_ID#sha256:}"
SHORT_ID="${SHORT_ID:0:12}"
assert_distribution "$FULL_ID" "$DIGEST" "full image ID distribution inspect"
assert_distribution "$SHORT_ID" "$DIGEST" "short image ID distribution inspect"
pass "full and 12-character image IDs resolved to the recorded manifest digest"

MISSING="${REPO}:missing-$(date +%s)-$RANDOM"
distribution_get "$MISSING" "$TMP/missing.json" "$TMP/missing.headers"
STATUS="$(http_status "$TMP/missing.headers")"
[[ "$STATUS" == 404 ]] || fail "unknown tag returned HTTP $STATUS: $(cat "$TMP/missing.json")"
grep -qi 'no such image' "$TMP/missing.json" || \
  fail "unknown tag did not return Docker's No such image message: $(cat "$TMP/missing.json")"
pass "unknown tag returned 404 No such image"

echo "PASS image distribution ($DEST)"
