#!/usr/bin/env bash
# OCI image-layout load E2E through the configured registry handoff.
#
# Requirements:
#   DOCKER_HOST   dink daemon started with --registry-push/--registry-runtime
#
# Optional:
#   DINK_E2E_OCI_TAG       tag recorded in the OCI layout, default dink-e2e-oci:latest
#   DINK_E2E_OCI_PLATFORM  GOOS/GOARCH for the static probe, default linux/amd64
#   DINK_E2E_GO            Go command, default: mise exec go@1.25 -- go
#
# The archive is a genuine OCI image layout (oci-layout, index.json, blobs/)
# with no manifest.json, produced by e2e/image-save/generate -format oci.
# The script never creates Kubernetes objects and removes only its own tag.
set -Eeuo pipefail
cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
TAG="${DINK_E2E_OCI_TAG:-dink-e2e-oci:latest}"
PLATFORM="${DINK_E2E_OCI_PLATFORM:-linux/amd64}"
GOOS="${PLATFORM%%/*}"
GOARCH="${PLATFORM#*/}"
PROOF="dink-oci-load-proof-$(date +%s)-$RANDOM"
WORK="$(mktemp -d)"
DOCKER=(docker -H "$DOCKER_HOST")
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
cleanup() {
  status=$?
  "${DOCKER[@]}" image rm -f "$TAG" >/dev/null 2>&1 || true
  rm -rf "$WORK"
  exit "$status"
}
trap cleanup EXIT

[[ "$GOOS" != "$PLATFORM" && -n "$GOOS" && -n "$GOARCH" ]] || fail "DINK_E2E_OCI_PLATFORM must be GOOS/GOARCH"
command -v tar >/dev/null || fail "tar is required"
if [[ -n "${DINK_E2E_GO:-}" ]]; then
  read -r -a GO_CMD <<<"$DINK_E2E_GO"
elif command -v mise >/dev/null 2>&1; then
  GO_CMD=(mise exec go@1.25 -- go)
else
  GO_CMD=(go)
fi

"${DOCKER[@]}" image rm -f "$TAG" >/dev/null 2>&1 || true

(
  cd ..
  CGO_ENABLED=0 GOOS="$GOOS" GOARCH="$GOARCH" "${GO_CMD[@]}" build -trimpath -ldflags='-s -w' \
    -o "$WORK/probe" ./e2e/image-save/probe
) || fail "could not build the static $PLATFORM probe"

GENERATED="$(
  cd ..
  "${GO_CMD[@]}" run ./e2e/image-save/generate \
    -format oci -probe "$WORK/probe" -output "$WORK/oci.tar" \
    -tag "$TAG" -proof "$PROOF" -platform "$PLATFORM"
)" || fail "could not generate the OCI image layout archive"
IMAGE_ID="$(awk -F= '$1 == "image_id" { print $2 }' <<<"$GENERATED")"
MANIFEST_DIGEST="$(awk -F= '$1 == "manifest_digest" { print $2 }' <<<"$GENERATED")"
[[ "$IMAGE_ID" == sha256:* ]] || fail "generator did not report a config image ID"
[[ "$MANIFEST_DIGEST" == sha256:* ]] || fail "generator did not report a manifest digest"
pass "generated a genuine OCI image layout archive"

tar -tf "$WORK/oci.tar" | grep -qx oci-layout || fail "archive has no oci-layout"
tar -tf "$WORK/oci.tar" | grep -qx index.json || fail "archive has no index.json"
if tar -tf "$WORK/oci.tar" | grep -qx manifest.json; then
  fail "OCI archive unexpectedly contains manifest.json"
fi
pass "archive uses the OCI layout with no manifest.json"

"${DOCKER[@]}" image load -i "$WORK/oci.tar" >/dev/null || fail "docker image load rejected the OCI archive"
LOADED_ID="$("${DOCKER[@]}" image inspect -f '{{.Id}}' "$TAG")"
[[ "$LOADED_ID" == "$IMAGE_ID" ]] || fail "loaded image ID $LOADED_ID does not match OCI config $IMAGE_ID"
pass "docker load recorded the OCI config digest as the Docker image ID"

REPO_DIGESTS="$("${DOCKER[@]}" image inspect -f '{{range .RepoDigests}}{{println .}}{{end}}' "$TAG")"
[[ -n "$REPO_DIGESTS" ]] || fail "loaded image has no RepoDigests"
grep -q "@${MANIFEST_DIGEST}$" <<<"$REPO_DIGESTS" || fail "RepoDigests does not include the source manifest digest $MANIFEST_DIGEST: $REPO_DIGESTS"
if grep -qx "$IMAGE_ID" <<<"$REPO_DIGESTS"; then
  fail "RepoDigests incorrectly uses the config digest as a manifest digest"
fi
pass "RepoDigests uses the immutable source manifest digest, distinct from the config ID"

OUTPUT="$("${DOCKER[@]}" run --rm --pull=never "$TAG")"
[[ "$OUTPUT" == "$PROOF" ]] || fail "docker run --pull=never did not print the archive proof: $OUTPUT"
pass "docker run --pull=never starts a Pod from the OCI-derived runtime digest"
