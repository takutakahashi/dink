#!/usr/bin/env bash
# Compose build-dependency E2E: app builds FROM an additional context that is
# another Compose service ("dep: service:base") and copies a file from it.
# Requires the same managed BuildKit image + registry handoff as e2e/build.sh.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
: "${DINK_E2E_DEPS_BASE:?set DINK_E2E_DEPS_BASE, e.g. dink-e2e-deps-base:latest}"
: "${DINK_E2E_DEPS_APP:?set DINK_E2E_DEPS_APP, e.g. dink-e2e-deps-app:latest}"
PLATFORM="${DINK_E2E_BUILD_PLATFORM:-linux/amd64}"
GOARCH="${PLATFORM#*/}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-deps-$(date +%s)-$RANDOM}"
BUILD_CONTEXT="$(mktemp -d)"
COMPOSE=(docker compose -p "$PROJECT" -f build-deps-compose.yaml)
export DINK_E2E_DEPS_CONTEXT="$BUILD_CONTEXT"
export DINK_E2E_DEPS_BASE DINK_E2E_DEPS_APP

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${COMPOSE[@]}" down --rmi local --remove-orphans >/dev/null 2>&1 || true
  docker image rm -f "$DINK_E2E_DEPS_APP" "$DINK_E2E_DEPS_BASE" >/dev/null 2>&1 || true
  rm -rf "$BUILD_CONTEXT"
  exit "$status"
}
trap cleanup EXIT

if [[ -n "${DINK_E2E_GO:-}" ]]; then
  read -r -a GO_CMD <<<"$DINK_E2E_GO"
elif command -v mise >/dev/null 2>&1; then
  GO_CMD=(mise exec go@1.25 -- go)
else
  GO_CMD=(go)
fi

cp build-deps/base.Dockerfile build-deps/app.Dockerfile "$BUILD_CONTEXT/"
echo "base-context-proof" > "$BUILD_CONTEXT/base.txt"
echo "extra-context-proof" > "$BUILD_CONTEXT/extra.txt"
(
  cd ..
  CGO_ENABLED=0 GOOS=linux GOARCH="$GOARCH" "${GO_CMD[@]}" build -trimpath -ldflags='-s -w' \
    -o "$BUILD_CONTEXT/probe" ./e2e/build/probe.go
) || fail "could not build the static linux/$GOARCH probe"

"${COMPOSE[@]}" build
pass "compose build with additional_contexts dep: service:base"

docker image inspect "$DINK_E2E_DEPS_BASE" >/dev/null || fail "base service image was not registered"
docker image inspect "$DINK_E2E_DEPS_APP" >/dev/null || fail "app service image was not registered"
pass "both dependency images are inspectable"

docker run --rm --entrypoint /probe "$DINK_E2E_DEPS_APP" /base-from-context.txt | grep -qx base-context-proof || \
  fail "app image did not copy /base.txt from the base service context"
pass "app copied a file contributed by the base service context"

OUT="$("${COMPOSE[@]}" run --rm app)"
grep -q dink-e2e-build-proof <<<"$OUT" || fail "compose run app did not execute the built image"
pass "compose run app executes the dependent image"

"${COMPOSE[@]}" down --rmi local --remove-orphans
echo "BUILD DEPENDENCY E2E PASS (project $PROJECT)"
