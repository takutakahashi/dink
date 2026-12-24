#!/usr/bin/env bash
# Cross-daemon image save/load E2E through the configured registry handoff.
#
# Requirements:
#   DOCKER_HOST    dink daemon A, started with --registry-push/--registry-runtime
#   DOCKER_HOST_B  a second dink daemon in the same namespace with a different
#                  --scope and its own registry push/runtime configuration.
#                  kubelet must be able to pull daemon B's runtime digest.
#
# Optional:
#   DINK_E2E_SAVE_TAG       tag used in both daemons, default dink-e2e-image-save:latest
#   DINK_E2E_SAVE_PLATFORM  GOOS/GOARCH for the static probe, default linux/amd64
#   DINK_E2E_GO             Go command, default: mise exec go@1.25 -- go
#   DINK_E2E_REGISTRY_CATALOG
#       Base HTTP URL of the same registry used by both daemons, e.g.
#       http://127.0.0.1:5000. When set, the script also proves that the two
#       scopes wrote distinct instance-hashed repositories. Requires curl,
#       jq, and an unauthenticated /v2/_catalog endpoint (disposable fixtures).
#
# The script never creates Kubernetes objects itself, never starts a builder,
# and removes only the tag it created on each daemon.
set -Eeuo pipefail
cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to dink daemon A}"
: "${DOCKER_HOST_B:?set DOCKER_HOST_B to a second dink daemon with a different --scope}"
TAG="${DINK_E2E_SAVE_TAG:-dink-e2e-image-save:latest}"
PLATFORM="${DINK_E2E_SAVE_PLATFORM:-linux/amd64}"
GOOS="${PLATFORM%%/*}"
GOARCH="${PLATFORM#*/}"
PROOF="dink-image-save-proof-$(date +%s)-$RANDOM"
WORK="$(mktemp -d)"
A=(docker -H "$DOCKER_HOST")
B=(docker -H "$DOCKER_HOST_B")
IMAGE_ID=""
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${A[@]}" image rm -f "$TAG" >/dev/null 2>&1 || true
  "${B[@]}" image rm -f "$TAG" >/dev/null 2>&1 || true
  rm -rf "$WORK"
  exit "$status"
}
trap cleanup EXIT

[[ "$GOOS" != "$PLATFORM" && -n "$GOOS" && -n "$GOARCH" ]] || fail "DINK_E2E_SAVE_PLATFORM must be GOOS/GOARCH"
command -v tar >/dev/null || fail "tar is required"
if [[ -n "${DINK_E2E_GO:-}" ]]; then
  read -r -a GO_CMD <<<"$DINK_E2E_GO"
elif command -v mise >/dev/null 2>&1; then
  GO_CMD=(mise exec go@1.25 -- go)
else
  GO_CMD=(go)
fi

# Start from a clean, scenario-owned tag on both daemons.
"${A[@]}" image rm -f "$TAG" >/dev/null 2>&1 || true
"${B[@]}" image rm -f "$TAG" >/dev/null 2>&1 || true

(
  cd ..
  CGO_ENABLED=0 GOOS="$GOOS" GOARCH="$GOARCH" "${GO_CMD[@]}" build -trimpath -ldflags='-s -w' \
    -o "$WORK/probe" ./e2e/image-save/probe
) || fail "could not build the static linux/$GOARCH probe"

GENERATED="$(
  cd ..
  "${GO_CMD[@]}" run ./e2e/image-save/generate \
    -probe "$WORK/probe" -output "$WORK/source.tar" \
    -tag "$TAG" -proof "$PROOF" -platform "$PLATFORM"
)" || fail "could not generate the source Docker archive"
IMAGE_ID="$(awk -F= '$1 == "image_id" { print $2 }' <<<"$GENERATED")"
[[ "$IMAGE_ID" == sha256:* ]] || fail "generator did not report a config image ID"
pass "generated a FROM scratch source archive with a static probe and custom file"

"${A[@]}" image load -i "$WORK/source.tar" | grep -q 'Loaded image' || fail "daemon A did not load the source archive"
ID_A="$("${A[@]}" image inspect -f '{{.Id}}' "$TAG")"
[[ "$ID_A" == "$IMAGE_ID" ]] || fail "daemon A image ID $ID_A does not match the archive config $IMAGE_ID"
pass "daemon A loaded the archive with the expected Docker image ID"

if "${B[@]}" image inspect "$TAG" >/dev/null 2>&1; then
  fail "daemon B already had $TAG before the archive was loaded"
fi
pass "daemon B has an independent image store before load"

"${A[@]}" image save -o "$WORK/saved.tar" "$TAG" || fail "daemon A image save failed"
[[ -s "$WORK/saved.tar" ]] || fail "daemon A produced an empty image archive"
tar -tf "$WORK/saved.tar" | grep -qx 'manifest.json' || fail "saved archive has no manifest.json"
MANIFEST="$(tar -xOf "$WORK/saved.tar" manifest.json)"
grep -q "$TAG" <<<"$MANIFEST" || fail "saved manifest.json does not reference $TAG"
pass "docker image save produced a Docker archive with manifest.json"

"${B[@]}" image load -i "$WORK/saved.tar" | grep -q 'Loaded image' || fail "daemon B did not load the saved archive"
ID_B="$("${B[@]}" image inspect -f '{{.Id}}' "$TAG")"
[[ "$ID_B" == "$ID_A" ]] || fail "daemon B image ID $ID_B differs from daemon A image ID $ID_A"
pass "daemon B reports the same Docker image ID after loading the saved archive"

LABEL_A="$("${A[@]}" image inspect -f '{{index .Config.Labels "dink.e2e.image-save"}}' "$TAG")"
LABEL_B="$("${B[@]}" image inspect -f '{{index .Config.Labels "dink.e2e.image-save"}}' "$TAG")"
[[ "$LABEL_A" == 1 && "$LABEL_B" == 1 ]] || fail "the image config label did not survive save/load"

OUT_A="$("${A[@]}" run --rm --pull=never "$TAG")"
[[ "$OUT_A" == "$PROOF" ]] || fail "daemon A run --pull=never did not print the custom file: $OUT_A"
pass "daemon A runs the saved image with --pull=never and the original file contents"

OUT_B="$("${B[@]}" run --rm --pull=never "$TAG")"
[[ "$OUT_B" == "$PROOF" ]] || fail "daemon B run --pull=never did not print the custom file: $OUT_B"
pass "daemon B runs the loaded image with --pull=never and the original file contents"

if [[ -n "${DINK_E2E_REGISTRY_CATALOG:-}" ]]; then
  for tool in curl jq sha256sum; do
    command -v "$tool" >/dev/null || fail "$tool is required for DINK_E2E_REGISTRY_CATALOG"
  done
  repo_identity() {
    local value="$1" last="${1##*/}" repo="$1" first
    if [[ "$last" == *:* ]]; then
      repo="${value%:*}"
    fi
    if [[ "$repo" != */* ]]; then
      printf 'index.docker.io/library/%s' "$repo"
      return
    fi
    first="${repo%%/*}"
    if [[ "$first" == *.* || "$first" == *:* || "$first" == localhost ]]; then
      printf '%s' "$repo"
    else
      printf 'index.docker.io/%s' "$repo"
    fi
  }
  IDENTITY="$(repo_identity "$TAG")"
  IMAGE_KEY="$(printf '%s\0' "$IDENTITY" | sha256sum | awk '{ print substr($1, 1, 32) }')"
  CATALOG_URL="${DINK_E2E_REGISTRY_CATALOG%/}"
  CATALOG="$(curl -fsS "$CATALOG_URL/v2/_catalog")" || fail "could not read $CATALOG_URL/v2/_catalog"
  mapfile -t REPOS < <(jq -r '.repositories[]?' <<<"$CATALOG")
  mapfile -t INSTANCES < <(
    for repo in "${REPOS[@]}"; do
      [[ "/$repo" == *"/$IMAGE_KEY" ]] || continue
      parent="${repo%/*}"
      instance="${parent##*/}"
      [[ "$instance" =~ ^[0-9a-f]{32}$ ]] && printf '%s\n' "$instance"
    done | sort -u
  )
  [[ "${#INSTANCES[@]}" -ge 2 ]] || \
    fail "registry catalog does not show two distinct scope-local repositories for image key $IMAGE_KEY"
  pass "registry catalog shows distinct instance-hashed repositories for both daemons"
else
  printf 'SKIP  registry catalog scope-identity check (set DINK_E2E_REGISTRY_CATALOG to enable)\n'
fi

echo "IMAGE SAVE/LOAD PASS"
