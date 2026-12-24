#!/usr/bin/env bash
# Multi-platform image selection E2E.
#
# Pulls the amd64 and arm64 variants of one public tag, then proves that each
# variant remains addressable through its own image ID, that both
# `docker image inspect --platform` and `docker create --platform` accept the
# normal CLI platform string, and that the raw Engine API also accepts the JSON
# platform object form used on the wire. The CLI JSON-encodes its own inspect
# query, so passing a JSON string to `--platform` is not valid CLI syntax.
#
# The test never starts the arm64 container: an amd64 k3s node cannot run it.
# dink records the platform and constrains Pod scheduling, so a later start
# would stay Pending rather than run the wrong manifest.
set -Eeuo pipefail
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_PLATFORM_IMAGE:-busybox:1.37}"
AMD64_PLATFORM=linux/amd64
ARM64_PLATFORM=linux/arm64/v8
ARM64_JSON='{"architecture":"arm64","os":"linux","variant":"v8"}'
CONTAINER="dink-e2e-platform-$RANDOM"
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  if [[ "${DINK_E2E_PLATFORM_CLEANUP:-0}" == 1 ]]; then
    [[ -n "${AMD64_ID:-}" ]] && docker image rm -f "$AMD64_ID" >/dev/null 2>&1 || true
    [[ -n "${ARM64_ID:-}" ]] && docker image rm -f "$ARM64_ID" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

docker pull --platform "$AMD64_PLATFORM" "$IMAGE" >/dev/null
AMD64_ID="$(docker image inspect --platform "$AMD64_PLATFORM" --format '{{.Id}}' "$IMAGE")"
[[ -n "$AMD64_ID" ]] || fail "docker image inspect --platform $AMD64_PLATFORM returned no ID"
pass "amd64 variant pulled and inspectable ($AMD64_ID)"

docker pull --platform "$ARM64_PLATFORM" "$IMAGE" >/dev/null
ARM64_ID="$(docker image inspect --platform "$ARM64_PLATFORM" --format '{{.Id}}' "$IMAGE")"
[[ -n "$ARM64_ID" ]] || fail "docker image inspect --platform $ARM64_PLATFORM returned no ID"
[[ "$ARM64_ID" != "$AMD64_ID" ]] || fail "amd64 and arm64 variants share one image ID"
pass "arm64/v8 variant pulled and inspectable through the CLI platform string ($ARM64_ID)"

raw_inspect_json_platform() {
  local base
  case "$DOCKER_HOST" in
    unix://*)
      curl -fsS --unix-socket "${DOCKER_HOST#unix://}" -G \
        "http://localhost/images/${IMAGE}/json" --data-urlencode "platform=$ARM64_JSON"
      ;;
    tcp://*)
      curl -fsS -G "http://${DOCKER_HOST#tcp://}/images/${IMAGE}/json" --data-urlencode "platform=$ARM64_JSON"
      ;;
    http://*|https://*)
      curl -fsS -G "${DOCKER_HOST%/}/images/${IMAGE}/json" --data-urlencode "platform=$ARM64_JSON"
      ;;
    *)
      return 2
      ;;
  esac
}
if command -v curl >/dev/null && command -v jq >/dev/null; then
  if RAW_INSPECT="$(raw_inspect_json_platform)"; then
    RAW_JSON_ID="$(jq -r '.Id // empty' <<<"$RAW_INSPECT")"
    [[ "$RAW_JSON_ID" == "$ARM64_ID" ]] || fail "raw JSON platform inspect returned $RAW_JSON_ID, want $ARM64_ID"
    pass "raw Engine API image inspect accepts the JSON platform object"
  else
    skip "raw HTTP JSON platform inspect"
  fi
else
  skip "raw HTTP JSON platform inspect (curl and jq are required)"
fi

AGAIN_AMD64="$(docker image inspect --platform "$AMD64_PLATFORM" --format '{{.Id}}' "$IMAGE")"
[[ "$AGAIN_AMD64" == "$AMD64_ID" ]] || fail "amd64 variant changed after the arm64 pull"
pass "both variants of the same tag remain independently addressable"

RUNTIME="$(docker info --format '{{.OSType}}/{{.Architecture}}' 2>/dev/null || true)"
case "$RUNTIME" in
  linux/amd64) DEFAULT_ID="$AMD64_ID" ;;
  linux/arm64|linux/arm64/v8) DEFAULT_ID="$ARM64_ID" ;;
  *) DEFAULT_ID="" ;;
esac
if [[ -n "$DEFAULT_ID" ]]; then
  SHORT_ID="$(docker image inspect --format '{{.Id}}' "$IMAGE")"
  [[ "$SHORT_ID" == "$DEFAULT_ID" ]] || fail "tag without --platform selected $SHORT_ID, want runtime default $DEFAULT_ID"
  pass "tag without --platform selects the daemon runtime platform ($RUNTIME)"
else
  echo "SKIP  runtime platform $RUNTIME is neither amd64 nor arm64; default-selection check skipped"
fi

docker create --platform "$ARM64_PLATFORM" --name "$CONTAINER" "$IMAGE" true >/dev/null
ARM64_CONTAINER_ID="$(docker inspect --format '{{.Image}}' "$CONTAINER")"
[[ "$ARM64_CONTAINER_ID" == "$ARM64_ID" ]] || fail "docker create --platform arm64 selected $ARM64_CONTAINER_ID, want $ARM64_ID"
CONTAINER_OS="$(docker inspect --format '{{.Platform}}' "$CONTAINER")"
[[ "$CONTAINER_OS" == linux ]] || fail "container Platform is $CONTAINER_OS, want linux"
pass "docker create --platform $ARM64_PLATFORM records the arm64 image ID"
docker rm "$CONTAINER" >/dev/null

docker create --platform "$AMD64_PLATFORM" --name "$CONTAINER" "$IMAGE" true >/dev/null
AMD64_CONTAINER_ID="$(docker inspect --format '{{.Image}}' "$CONTAINER")"
[[ "$AMD64_CONTAINER_ID" == "$AMD64_ID" ]] || fail "docker create --platform amd64 selected $AMD64_CONTAINER_ID, want $AMD64_ID"
pass "docker create --platform $AMD64_PLATFORM records the amd64 image ID"

echo "PLATFORM SELECTION PASS"
