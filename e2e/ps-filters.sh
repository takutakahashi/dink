#!/usr/bin/env bash
# Docker container-list ordering and filter E2E.
#
# Verifies GET /containers/json against a running dink daemon through the
# Docker CLI: newest-first ordering, --last/limit (including its implicit
# all-states behavior), exclusive before/since bounds resolved by name and ID
# prefix, a status filter implying all, exited/name filters, and rejection of
# unknown or malformed filter values.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PREFIX="dink-e2e-ps-$(date +%s)-$RANDOM"
FIRST="$PREFIX-first"
SECOND="$PREFIX-second"
THIRD="$PREFIX-third"
EXITED="$PREFIX-exited"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

cleanup() {
  local status=$?
  docker rm -f "$FIRST" "$SECOND" "$THIRD" "$EXITED" >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

# own runs `docker ps` and prints only this fixture's container names.
own() {
  local names
  names="$(docker ps "$@" --format '{{.Names}}')" || return
  grep "^$PREFIX" <<<"$names" || [[ $? == 1 ]]
}

assert_names() {
  local label="$1" want="$2"
  shift 2
  local got
  got="$(own "$@" | paste -sd' ' -)" || fail "$label: docker ps failed"
  [[ "$got" == "$want" ]] || fail "$label names = '$got', want '$want'"
  pass "$label"
}

docker pull "$IMAGE" >/dev/null
pass "image pull ($IMAGE)"

docker create --name "$FIRST" "$IMAGE" true >/dev/null
docker create --name "$SECOND" "$IMAGE" true >/dev/null
docker create --name "$THIRD" "$IMAGE" true >/dev/null
exit_code=0
docker run --name "$EXITED" "$IMAGE" sh -c 'exit 23' >/dev/null || exit_code=$?
[[ "$exit_code" == 23 ]] || fail "test container returned $exit_code, want 23"
pass "created three containers and one exited container"

assert_names "newest-first listing" "$EXITED $THIRD $SECOND $FIRST" -a

# --last implies all states even without -a.
assert_names "--last 3 includes stopped containers" "$EXITED $THIRD $SECOND" --last 3
assert_names "--last 1 returns only the newest container" "$EXITED" --last 1

# before/since are exclusive and resolve names as well as ID prefixes.
assert_names "before=second returns older containers only" "$FIRST" -a --filter "before=$SECOND"
assert_names "since=second returns newer containers only" "$EXITED $THIRD" -a --filter "since=$SECOND"
SECOND_ID="$(docker inspect --format '{{.Id}}' "$SECOND")"
assert_names "since=ID-prefix returns newer containers only" "$EXITED $THIRD" -a --filter "since=${SECOND_ID:0:12}"

# A status filter implies all=true; exited matches only the terminated container.
assert_names "status=created implies all" "$THIRD $SECOND $FIRST" --filter status=created
assert_names "exited=23 matches only the failed container" "$EXITED" -a --filter exited=23
assert_names "name filter matches one container" "$SECOND" -a --filter "name=$SECOND"
assert_names "publish filter matches no unpublished container" "" -a --filter publish=12345
assert_names "expose filter matches no unexposed container" "" -a --filter expose=8080

if docker ps -a --filter bogus=value >/dev/null 2>&1; then
  fail "unknown container-list filter was accepted"
fi
pass "unknown container-list filter is rejected"

if docker ps -a --filter exited=not-a-number >/dev/null 2>&1; then
  fail "malformed exited filter was accepted"
fi
pass "malformed exited filter is rejected"
