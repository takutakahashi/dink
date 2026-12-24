#!/usr/bin/env bash
# Compose build E2E against a running dink daemon with its opt-in managed
# rootless BuildKit builder.
#
# Requirements:
#   DOCKER_HOST            dink daemon socket/address
#   DINK_E2E_BUILD_IMAGE   tag dink should build and register, e.g. dink-e2e-build:latest
# Optional:
#   DINK_E2E_BUILD_PLATFORM  GOOS/GOARCH for the static probe (default linux/amd64)
#   DINK_E2E_GO              Go command, default: mise exec go@1.25 -- go if available
#
# dink must be started with --buildkit-image plus --buildkit-push and
# --buildkit-runtime (or --registry-push/--registry-runtime). Endpoint-only
# external BuildKit is refused with 501. The managed builder must be able to
# push to --buildkit-push, and kubelet must be able to pull the resulting digest
# from --buildkit-runtime. The script never creates or deletes the Kubernetes
# namespace and never starts a privileged builder. If the default Docker driver
# cannot use /grpc, dink still refuses to create a privileged docker-container
# builder; there is no supported fallback.
#
# If the builder-visible registry is a Pod behind a Service and the CNI does
# not match Pod-to-Pod traffic against an ipBlock, start dink with
# --buildkit-registry-namespace and --buildkit-registry-pod-selector so the
# builder NetworkPolicy selects the registry Pods directly.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
: "${DINK_E2E_BUILD_IMAGE:?set DINK_E2E_BUILD_IMAGE to a dink-managed tag such as dink-e2e-build:latest}"
PLATFORM="${DINK_E2E_BUILD_PLATFORM:-linux/amd64}"
GOARCH="${PLATFORM#*/}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-build-$(date +%s)-$RANDOM}"
BUILD_CONTEXT="$(mktemp -d)"
COMPOSE=(docker compose -p "$PROJECT" -f build-compose.yaml)
export DINK_E2E_BUILD_CONTEXT="$BUILD_CONTEXT"
export DINK_E2E_BUILD_IMAGE

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

buildx_fallback_containers() {
  docker ps -a --filter 'name=buildx_buildkit_' --format '{{.Names}}' 2>/dev/null | sort || true
}

assert_no_new_buildx_fallback() {
  local after
  after="$(buildx_fallback_containers)"
  if [[ "$after" != "$BUILDX_FALLBACK_BEFORE" ]]; then
    fail "Buildx created a docker-container fallback builder container: ${after:-<unknown>}"
  fi
}

cleanup() {
  status=$?
  "${COMPOSE[@]}" down --rmi local --remove-orphans >/dev/null 2>&1 || true
  docker image rm -f "$DINK_E2E_BUILD_IMAGE" >/dev/null 2>&1 || true
  rm -rf "$BUILD_CONTEXT"
  exit "$status"
}
trap cleanup EXIT

# Buildx's docker driver probes /grpc before selecting it. Returning the
# required 501 when the managed transport is unavailable makes Buildx try its
# client-side docker-container driver. dink must refuse that privileged
# container; snapshot existing names so this test never kills another run's
# builders but fails if this build adds one.
BUILDX_FALLBACK_BEFORE="$(buildx_fallback_containers)"

if [[ -n "${DINK_E2E_GO:-}" ]]; then
  read -r -a GO_CMD <<<"$DINK_E2E_GO"
elif command -v mise >/dev/null 2>&1; then
  GO_CMD=(mise exec go@1.25 -- go)
else
  GO_CMD=(go)
fi

cp build/Dockerfile "$BUILD_CONTEXT/Dockerfile"
(
  cd ..
  CGO_ENABLED=0 GOOS=linux GOARCH="$GOARCH" "${GO_CMD[@]}" build -trimpath -ldflags='-s -w' \
    -o "$BUILD_CONTEXT/probe" ./e2e/build/probe.go
) || fail "could not build the static linux/$GOARCH probe"

"${COMPOSE[@]}" build
assert_no_new_buildx_fallback
pass "docker compose build (scratch image, static probe)"

FIRST_ID="$(docker image inspect -f '{{.Id}}' "$DINK_E2E_BUILD_IMAGE")"
[[ -n "$FIRST_ID" ]] || fail "image inspect did not return an image ID"
docker image inspect -f '{{.Os}}/{{.Architecture}}' "$DINK_E2E_BUILD_IMAGE" | grep -qx "$PLATFORM" || \
  fail "built image platform does not match $PLATFORM"
pass "image inspect reports the built config for $PLATFORM"

OUT="$("${COMPOSE[@]}" run --rm probe)"
grep -q dink-e2e-build-proof <<<"$OUT" || fail "compose run of the built image did not print the probe output"
pass "compose run of the built scratch image"

docker run --rm --pull=never "$DINK_E2E_BUILD_IMAGE" | grep -q dink-e2e-build-proof || \
  fail "docker run --pull=never of the built image failed"
pass "docker run --pull=never registers a runnable runtime digest"

DINK_E2E_BUILD_REVISION=two "${COMPOSE[@]}" build
assert_no_new_buildx_fallback
SECOND_ID="$(docker image inspect -f '{{.Id}}' "$DINK_E2E_BUILD_IMAGE")"
[[ -n "$SECOND_ID" ]] || fail "second build did not produce an image ID"
[[ "$FIRST_ID" != "$SECOND_ID" ]] || fail "rebuilding with a changed build arg reused the old image ID"
docker image inspect -f '{{index .Config.Labels "dink.probe.revision"}}' "$DINK_E2E_BUILD_IMAGE" | grep -qx two || \
  fail "the tag does not resolve to the newest build"
docker image inspect "$FIRST_ID" >/dev/null || fail "the first image ID is no longer inspectable after retagging"
pass "repeated build with the same tag resolves to the newest image and keeps the old ID inspectable"

"${COMPOSE[@]}" run --rm probe | grep -q dink-e2e-build-proof || fail "compose run after rebuild failed"
pass "compose run after rebuild"

echo "E2E BUILD PASS (project $PROJECT)"
