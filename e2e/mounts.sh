#!/usr/bin/env bash
# Compose read-only bind, config and secret E2E.
#
# dink must be started with --bind-source-root covering this e2e directory and
# every directory Docker Compose uses to stage config/secret files. dink does
# not read Compose files over the Engine API; it snapshots daemon-local
# read-only sources into Pod-scoped Kubernetes Secrets.
#
# Set DINK_E2E_KUBECTL=1 with KUBECONFIG and DINK_E2E_NAMESPACE to additionally
# verify that mount Secrets are removed with the container. The fixture only
# lists Secrets and never creates or deletes namespace objects directly.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
export DINK_E2E_IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-mounts-$(date +%s)-$RANDOM}"
COMPOSE=(docker compose -p "$PROJECT" -f mounts-compose.yaml)
ESCAPE_DIR=""

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

cleanup() {
  status=$?
  "${COMPOSE[@]}" down --remove-orphans >/dev/null 2>&1 || true
  docker rm -f "$PROJECT-writable" "$PROJECT-outside" "$PROJECT-symlink" >/dev/null 2>&1 || true
  [[ -n "$ESCAPE_DIR" ]] && rm -rf "$ESCAPE_DIR"
  exit "$status"
}
trap cleanup EXIT

mount_secret_names() {
  kubectl -n "$DINK_E2E_NAMESPACE" get secrets \
    -l 'dink.io/managed=true,dink.io/kind=mount' -o name 2>/dev/null | sort
}

BEFORE_SECRETS=""
if [[ "${DINK_E2E_KUBECTL:-0}" == "1" ]]; then
  : "${KUBECONFIG:?set KUBECONFIG when DINK_E2E_KUBECTL=1}"
  : "${DINK_E2E_NAMESPACE:?set DINK_E2E_NAMESPACE when DINK_E2E_KUBECTL=1}"
  BEFORE_SECRETS="$(mount_secret_names)"
fi

OUT="$("${COMPOSE[@]}" run --rm -T mounts)"
for expected in bind-dir-proof bind-file-proof config-proof secret-proof; do
  grep -qx "$expected" <<<"$OUT" || fail "compose run output is missing $expected (got: $OUT)"
done
pass "read-only directory bind, file bind, Compose config and secret mounts"

ESCAPE_DIR="$(mktemp -d -p "$PWD/mounts" dink-escape.XXXXXX)"
ln -s /etc/hostname "$ESCAPE_DIR/link"
SYMLINK_ERR="$(mktemp)"
if docker create --name "$PROJECT-symlink" \
  -v "$ESCAPE_DIR/link:/escape:ro" \
  "$DINK_E2E_IMAGE" true >"$SYMLINK_ERR" 2>&1; then
  rm -f "$SYMLINK_ERR"
  fail "an in-root symlink was accepted; snapshots must reject symlink path components"
fi
grep -qi 'symbolic link' "$SYMLINK_ERR" || {
  cat "$SYMLINK_ERR" >&2
  rm -f "$SYMLINK_ERR"
  fail "symlink bind failed without the expected explanation"
}
rm -f "$SYMLINK_ERR"
pass "in-root symlink escape rejected"

OUTSIDE="${DINK_E2E_BIND_OUTSIDE:-/etc/hostname}"
[[ -e "$OUTSIDE" ]] || fail "outside-path fixture $OUTSIDE does not exist"
OUTSIDE_ERR="$(mktemp)"
if docker create --name "$PROJECT-outside" \
  -v "$OUTSIDE:/outside:ro" \
  "$DINK_E2E_IMAGE" true >"$OUTSIDE_ERR" 2>&1; then
  rm -f "$OUTSIDE_ERR"
  fail "a source outside the daemon-authorized bind roots was accepted"
fi
grep -qiE 'outside|--bind-source-root' "$OUTSIDE_ERR" || {
  cat "$OUTSIDE_ERR" >&2
  rm -f "$OUTSIDE_ERR"
  fail "outside-path bind failed without the expected explanation"
}
rm -f "$OUTSIDE_ERR"
pass "source outside authorized bind roots rejected"

WRITE_ERR="$(mktemp)"
if docker create --name "$PROJECT-writable" \
  -v "$PWD/mounts/workspace:/writable" \
  "$DINK_E2E_IMAGE" true >"$WRITE_ERR" 2>&1; then
  rm -f "$WRITE_ERR"
  fail "writable host bind was accepted; dink must only snapshot read-only sources"
fi
grep -qi 'writable host bind' "$WRITE_ERR" || {
  cat "$WRITE_ERR" >&2
  rm -f "$WRITE_ERR"
  fail "writable bind failed without the expected explanation"
}
rm -f "$WRITE_ERR"
pass "writable host bind rejected"

if [[ "${DINK_E2E_KUBECTL:-0}" == "1" ]]; then
  AFTER_SECRETS="$(mount_secret_names)"
  LEAKED="$(comm -13 <(printf '%s\n' "$BEFORE_SECRETS" | sed '/^$/d') <(printf '%s\n' "$AFTER_SECRETS" | sed '/^$/d'))"
  [[ -z "$LEAKED" ]] || fail "mount Secrets leaked after compose run --rm: $LEAKED"
  pass "Pod-scoped mount Secrets removed with the container"
fi

echo "E2E MOUNTS PASS (project $PROJECT)"
