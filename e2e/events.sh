#!/usr/bin/env bash
# Docker event streaming/filter E2E.
#
# Verifies the Docker-compatible event model against a running dink daemon:
# exec lifecycle events are container events with Docker's action names and
# attributes, event filters follow the daemon's exact/fuzzy rules, container
# events carry labels plus image/name, and unknown filter keys are ignored.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
IMAGE_FILTER="${DINK_E2E_EVENT_IMAGE_FILTER:-busybox}"
CONTAINER="dink-e2e-events-$(date +%s)-$RANDOM"
RENAMED="$CONTAINER-renamed"
LABEL_KEY="dink.e2e.events"
LABEL_VALUE="proof"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-events.XXXXXX")"
PIDS=()

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

raw_status() {
  local path="$1"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --output /dev/null --write-out '%{http_code}' \
        --unix-socket "${DOCKER_HOST#unix://}" "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --output /dev/null --write-out '%{http_code}' \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for raw event checks: $DOCKER_HOST"
      ;;
  esac
}

cleanup() {
  local status=$?
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" >/dev/null 2>&1 || true
    wait "$pid" >/dev/null 2>&1 || true
  done
  docker rm -f "$CONTAINER" "$RENAMED" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

stream_events() {
  local name="$1"
  shift
  docker events --format json "$@" >"$TMP/$name.jsonl" 2>"$TMP/$name.err" &
  PIDS+=("$!")
}

# wait_line FILE NEEDLE [TENTHS] waits until FILE contains NEEDLE.
wait_line() {
  local file="$1" needle="$2" limit="${3:-150}"
  for _ in $(seq 1 "$limit"); do
    if grep -qF -- "$needle" "$file" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

# first_line FILE prints the first line containing NEEDLE.
first_line() {
  grep -F -m1 -- "$2" "$1" 2>/dev/null || true
}

# wait_exec_id FILE EXEC_ID [TENTHS] returns the first line whose execID matches.
wait_exec_id() {
  local file="$1" want="$2" limit="${3:-150}"
  local line id
  for _ in $(seq 1 "$limit"); do
    while IFS= read -r line; do
      [ -n "$line" ] || continue
      id=$(jq -r '.Actor.Attributes.execID // empty' <<<"$line" 2>/dev/null) || continue
      if [ "$id" = "$want" ]; then
        printf '%s\n' "$line"
        return 0
      fi
    done <"$file"
    sleep 0.1
  done
  return 1
}

# wait_other_exec_id FILE EXCLUDE returns the first line whose execID is not EXCLUDE.
wait_other_exec_id() {
  local file="$1" exclude="$2" limit="${3:-150}"
  local line id
  for _ in $(seq 1 "$limit"); do
    while IFS= read -r line; do
      [ -n "$line" ] || continue
      id=$(jq -r '.Actor.Attributes.execID // empty' <<<"$line" 2>/dev/null) || continue
      if [ -n "$id" ] && [ "$id" != "$exclude" ]; then
        printf '%s\n' "$line"
        return 0
      fi
    done <"$file"
    sleep 0.1
  done
  return 1
}

docker pull "$IMAGE" >/dev/null

CID="$(docker run -d --name "$CONTAINER" --label "$LABEL_KEY=$LABEL_VALUE" "$IMAGE" sleep 300)"
[[ -n "$CID" ]] || fail "docker run did not return a container id"
READY=0
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" true >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done
[[ "$READY" == 1 ]] || fail "container did not become ready"

# One subscriber per rule we want to prove. The label/image subscribers also
# see exec events, so the warm-up exec below synchronizes all of them.
stream_events exec-create --filter type=container --filter event=exec_create
stream_events exec-start --filter type=container --filter event=exec_start
stream_events exec-die --filter type=container --filter event=exec_die
stream_events exact-start --filter type=container --filter event=start
stream_events label --filter type=container --filter "label=$LABEL_KEY=$LABEL_VALUE"
stream_events image --filter type=container --filter "image=$IMAGE_FILTER"
stream_events unknown --filter type=container --filter bogus=x

docker exec "$CONTAINER" true >/dev/null
wait_line "$TMP/exec-create.jsonl" '"execID"' || fail "warm-up exec_create was not streamed"
WARM_ID="$(jq -r '.Actor.Attributes.execID // empty' <<<"$(first_line "$TMP/exec-create.jsonl" '"execID"')")"
[[ -n "$WARM_ID" ]] || fail "warm-up exec_create had no execID"
wait_exec_id "$TMP/exec-start.jsonl" "$WARM_ID" >/dev/null || fail "warm-up exec_start was not streamed"
wait_exec_id "$TMP/exec-die.jsonl" "$WARM_ID" >/dev/null || fail "warm-up exec_die was not streamed"
wait_line "$TMP/unknown.jsonl" '"Type":"container"' || fail "unknown filter key dropped matching events"
pass "event subscribers are synchronized (unknown filter key ignored)"

# The measured exec must surface all three lifecycle events with one execID.
docker exec "$CONTAINER" true >/dev/null
CREATE_LINE="$(wait_other_exec_id "$TMP/exec-create.jsonl" "$WARM_ID")" || fail "measured exec_create was not streamed"
EXEC_ID="$(jq -r '.Actor.Attributes.execID' <<<"$CREATE_LINE")"
START_LINE="$(wait_exec_id "$TMP/exec-start.jsonl" "$EXEC_ID")" || fail "measured exec_start was not streamed"
DIE_LINE="$(wait_exec_id "$TMP/exec-die.jsonl" "$EXEC_ID")" || fail "measured exec_die was not streamed"

jq -e --arg cid "$CID" --arg execid "$EXEC_ID" --arg name "$CONTAINER" --arg image "$IMAGE" --arg key "$LABEL_KEY" --arg label "$LABEL_VALUE" '
  .Type == "container" and
  (.Action | startswith("exec_create: ")) and
  .Actor.ID == $cid and
  .Actor.Attributes.execID == $execid and
  .Actor.Attributes.name == $name and
  .Actor.Attributes.image == $image and
  .Actor.Attributes[$key] == $label' <<<"$CREATE_LINE" >/dev/null || fail "exec_create shape: $CREATE_LINE"
jq -e --arg name "$CONTAINER" --arg image "$IMAGE" --arg key "$LABEL_KEY" --arg label "$LABEL_VALUE" '
  .Type == "container" and
  (.Action | startswith("exec_start: ")) and
  .Actor.Attributes.name == $name and
  .Actor.Attributes.image == $image and
  .Actor.Attributes[$key] == $label' <<<"$START_LINE" >/dev/null || fail "exec_start attributes: $START_LINE"
jq -e '.Type == "container" and .Action == "exec_die" and .Actor.Attributes.exitCode == "0"' <<<"$DIE_LINE" >/dev/null || fail "exec_die shape: $DIE_LINE"
pass "exec_create/exec_start/exec_die are container events with one execID"

# A bounded recent history replays --since/--until with the same filters and
# does not duplicate an event across the replay/live handoff.
UNTIL=$(( $(date +%s) + 1 ))
SINCE=$(( UNTIL - 600 ))
docker events --since "$SINCE" --until "$UNTIL" --filter event=exec_create --format json >"$TMP/replay.jsonl"
[[ -s "$TMP/replay.jsonl" ]] || fail "since/until replay returned no buffered exec_create events"
while IFS= read -r line; do
  [ -n "$line" ] || continue
  jq -e '.Action | startswith("exec_create: ")' <<<"$line" >/dev/null || fail "replay filter leaked action: $line"
done <"$TMP/replay.jsonl"
COUNT="$(grep -cF "\"execID\":\"$EXEC_ID\"" "$TMP/replay.jsonl" || true)"
[[ "$COUNT" == 1 ]] || fail "measured exec_create replayed $COUNT times, want exactly 1"
pass "since/until replay is filtered and delivers each event once"

STATUS="$(raw_status "/events?since=$(( UNTIL + 60 ))&until=$UNTIL")"
[[ "$STATUS" == 400 ]] || fail "since after until returned $STATUS, want 400"
pass "since after until is rejected with 400"

# A plain "start" filter is exact and must not match "exec_start: ...".
if [ -s "$TMP/exact-start.jsonl" ]; then
  fail "event=start leaked a non-start action: $(head -1 "$TMP/exact-start.jsonl")"
fi
pass "event=start is exact and does not match exec_start"

# Rename emits a labeled container event carrying the image and new name.
docker rename "$CONTAINER" "$RENAMED" >/dev/null
wait_line "$TMP/label.jsonl" '"Action":"rename"' || fail "label-filtered rename event was not streamed"
LABEL_LINE="$(first_line "$TMP/label.jsonl" '"Action":"rename"')"
jq -e --arg key "$LABEL_KEY" --arg label "$LABEL_VALUE" --arg name "$RENAMED" --arg image "$IMAGE" '
  .Actor.Attributes[$key] == $label and
  .Actor.Attributes.name == $name and
  .Actor.Attributes.image == $image' <<<"$LABEL_LINE" >/dev/null || fail "label-filtered event attributes: $LABEL_LINE"
IMAGE_LINE="$(first_line "$TMP/image.jsonl" '"Action":"rename"')"
[[ -n "$IMAGE_LINE" ]] || fail "image-filtered rename event was not streamed"
jq -e --arg name "$RENAMED" '.Actor.Attributes.name == $name' <<<"$IMAGE_LINE" >/dev/null || fail "image-filtered event attributes: $IMAGE_LINE"
pass "label and short image filters match container events"

echo "E2E EVENTS PASS (container $CID)"
