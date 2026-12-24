#!/usr/bin/env bash
# Docker cp / container archive E2E for a running dink container.
#
# The scenario uses the Docker CLI plus a small raw gzip upload through the
# Engine API. dink streams the tar through the owned Kubernetes Pod; it never
# reads the daemon or node filesystem.
#
# docker cp from a stopped container is intentionally unsupported: dink's
# stop deletes the Pod and does not retain a writable filesystem snapshot.
# The script verifies that the unsupported path fails explicitly instead of
# returning stale or fabricated content.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
CONTAINER="dink-e2e-archive-$(date +%s)-$RANDOM"
VOLUME="dink-e2e-archive-vol-$(date +%s)-$RANDOM"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-archive.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
skip() { printf 'SKIP  %s\n' "$*"; }

put_container_archive() {
  local path="$1" body="$2"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --show-error --fail \
        --unix-socket "${DOCKER_HOST#unix://}" \
        -X PUT -H 'Content-Type: application/x-tar' --data-binary @"$body" \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --show-error --fail \
        -X PUT -H 'Content-Type: application/x-tar' --data-binary @"$body" \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for raw archive compression check: $DOCKER_HOST"
      ;;
  esac
}

engine_request() {
  local method="$1" path="$2" out="$3" headers="$4"
  local -a request=(--silent --show-error --max-time 120 -D "$headers" -o "$out")
  if [[ "$method" == HEAD ]]; then
    # curl -X HEAD still waits for a response body; --head ends after the
    # headers, which is what the Engine API returns for archive HEAD.
    request+=(--head)
  else
    request+=(-X "$method")
  fi
  case "$DOCKER_HOST" in
    unix://*)
      curl "${request[@]}" --unix-socket "${DOCKER_HOST#unix://}" \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl "${request[@]}" \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for raw archive checks: $DOCKER_HOST"
      ;;
  esac
}

http_status() {
  awk 'NR==1 {print $2}' "$1"
}

header_value() {
  tr -d '\r' <"$1" | grep -i "^$2:" | head -n1 | sed 's/^[^:]*:[[:space:]]*//'
}

cleanup() {
  status=$?
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker volume rm -f "$VOLUME" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

docker pull "$IMAGE" >/dev/null
docker volume create "$VOLUME" >/dev/null
docker run -d --name "$CONTAINER" \
  -v "$VOLUME:/work/volume" \
  --tmpfs /work/short \
  --mount type=tmpfs,target=/work/long \
  --mount 'type=tmpfs,target=/work/mount*[x]' \
  "$IMAGE" sh -c \
  'mkdir -p "/work/nested dir" /work/volume /work/short /work/long "/work/mount*[x]" /work/mountAAx && printf "initial-content" > "/work/nested dir/initial file.txt" && printf "volume-sentinel" > /work/volume/sentinel && printf "short-tmpfs-sentinel" > /work/short/sentinel && printf "long-tmpfs-sentinel" > /work/long/sentinel && printf "glob-tmpfs-sentinel" > "/work/mount*[x]/sentinel" && printf "rootfs-neighbor" > /work/mountAAx/keep.txt && sleep 3600' >/dev/null

READY=0
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" test -f "/work/nested dir/initial file.txt" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.5
done
[[ "$READY" == 1 ]] || fail "container did not become ready"
pass "image pull and running container"

UPLOAD="$TMP/uploaded file with spaces.txt"
printf 'archive-upload-proof\nsecond line\n' >"$UPLOAD"
chmod 0640 "$UPLOAD"

docker cp "$UPLOAD" "$CONTAINER:/work/nested dir/" >/dev/null
ACTUAL_CONTENT="$(docker exec "$CONTAINER" cat "/work/nested dir/uploaded file with spaces.txt")"
EXPECTED_CONTENT="$(cat "$UPLOAD")"
[[ "$ACTUAL_CONTENT" == "$EXPECTED_CONTENT" ]] || fail "uploaded file content changed inside the container"
ACTUAL_MODE="$(docker exec "$CONTAINER" stat -c '%a' "/work/nested dir/uploaded file with spaces.txt")"
[[ "$ACTUAL_MODE" == 640 ]] || fail "uploaded file mode is $ACTUAL_MODE, want 640"
pass "docker cp upload: nested path with spaces preserves content and mode"

DOWNLOAD="$TMP/downloaded file with spaces.txt"
docker cp "$CONTAINER:/work/nested dir/uploaded file with spaces.txt" "$DOWNLOAD" >/dev/null
cmp -s "$UPLOAD" "$DOWNLOAD" || fail "downloaded file differs from the uploaded content"
DOWNLOAD_MODE="$(stat -c '%a' "$DOWNLOAD")"
[[ "$DOWNLOAD_MODE" == 640 ]] || fail "downloaded file mode is $DOWNLOAD_MODE, want 640"
pass "docker cp download: nested path with spaces preserves content and mode"

ARCHIVE="$TMP/stdout archive.tar"
docker cp "$CONTAINER:/work/nested dir/uploaded file with spaces.txt" - >"$ARCHIVE"
tar -tf "$ARCHIVE" | grep -qx 'uploaded file with spaces.txt' || fail "stdout archive does not contain the expected member name"
tar -xOf "$ARCHIVE" 'uploaded file with spaces.txt' >"$TMP/stdout extracted.txt"
cmp -s "$UPLOAD" "$TMP/stdout extracted.txt" || fail "stdout archive member content differs from the uploaded file"
pass "docker cp to stdout returns a valid tar archive"

CONTENTS_ARCHIVE="$TMP/contents archive.tar"
docker cp "$CONTAINER:/work/nested dir/." - >"$CONTENTS_ARCHIVE"
# Docker's directory-contents archive uses root-relative members. Accept both
# "name" and "./name" spellings; both extract to the same path relative to the
# destination directory.
tar -tf "$CONTENTS_ARCHIVE" | sed 's|^\./||' | grep -qx 'uploaded file with spaces.txt' || fail "directory-contents archive did not use a root-relative member"
if tar -tf "$CONTENTS_ARCHIVE" | sed 's|^\./||' | grep -q '^nested dir/'; then
  fail "directory-contents archive retained the source directory prefix"
fi
mkdir -p "$TMP/existing destination"
docker cp "$CONTAINER:/work/nested dir/." "$TMP/existing destination" >/dev/null
cmp -s "$UPLOAD" "$TMP/existing destination/uploaded file with spaces.txt" || fail "directory-contents copy into an existing local directory lost the file"
[[ ! -e "$TMP/existing destination/nested dir" ]] || fail "directory-contents copy created the source directory below an existing destination"
pass "docker cp of directory contents uses root-relative members and existing local destinations"

# Exercise Docker's compressed archive-upload format through the raw Engine
# API. The daemon must decode and validate the tar before invoking container tar.
command -v gzip >/dev/null || fail "gzip is required for the compressed archive upload check"
mkdir -p "$TMP/gzip source" "$TMP/gzip wire"
printf 'gzip archive upload proof\n' >"$TMP/gzip source/gzip upload.txt"
tar -C "$TMP/gzip source" -cf "$TMP/gzip wire/upload.tar" 'gzip upload.txt'
gzip -c "$TMP/gzip wire/upload.tar" >"$TMP/gzip wire/upload.tar.gz"
docker exec "$CONTAINER" mkdir -p /work/gzip-dir
put_container_archive "/containers/$CONTAINER/archive?path=%2Fwork%2Fgzip-dir" "$TMP/gzip wire/upload.tar.gz" >/dev/null
GZIP_CONTENT="$(docker exec "$CONTAINER" cat '/work/gzip-dir/gzip upload.txt')"
[[ "$GZIP_CONTENT" == 'gzip archive upload proof' ]] || fail "gzip-compressed archive upload changed file content"
pass "gzip-compressed archive upload is decoded, validated, and extracted"

INITIAL="$(docker exec "$CONTAINER" cat "/work/nested dir/initial file.txt")"
[[ "$INITIAL" == initial-content ]] || fail "pre-existing container file changed during archive operations"
pass "archive operations do not disturb other container files"

# Raw v1.53 archive HEAD/GET must carry Docker's base64 PathStat header and the
# tar stream itself while the container is running.
RAW_PATH="/containers/$CONTAINER/archive?path=%2Fwork%2Fnested%20dir%2Fuploaded%20file%20with%20spaces.txt"
engine_request HEAD "$RAW_PATH" "$TMP/raw-head.body" "$TMP/raw-head.headers"
[[ "$(http_status "$TMP/raw-head.headers")" == 200 ]] || fail "raw archive HEAD returned $(http_status "$TMP/raw-head.headers"), want 200"
RAW_STAT_B64="$(header_value "$TMP/raw-head.headers" 'X-Docker-Container-Path-Stat')"
[[ -n "$RAW_STAT_B64" ]] || fail "raw archive HEAD did not send X-Docker-Container-Path-Stat"
RAW_STAT="$(printf '%s' "$RAW_STAT_B64" | base64 -d 2>/dev/null)" || fail "raw archive HEAD sent an invalid base64 PathStat"
printf '%s' "$RAW_STAT" | grep -q '"name":"uploaded file with spaces.txt"' || fail "raw archive HEAD PathStat has the wrong name: $RAW_STAT"
EXPECTED_SIZE="$(wc -c <"$UPLOAD" | tr -d ' ')"
printf '%s' "$RAW_STAT" | grep -q "\"size\":$EXPECTED_SIZE" || fail "raw archive HEAD PathStat has the wrong size: $RAW_STAT"
printf '%s' "$RAW_STAT" | grep -q '"mode":416' || fail "raw archive HEAD PathStat has the wrong mode: $RAW_STAT"

engine_request GET "$RAW_PATH" "$TMP/raw-get.tar" "$TMP/raw-get.headers"
[[ "$(http_status "$TMP/raw-get.headers")" == 200 ]] || fail "raw archive GET returned $(http_status "$TMP/raw-get.headers"), want 200"
[[ "$(header_value "$TMP/raw-get.headers" 'X-Docker-Container-Path-Stat')" == "$RAW_STAT_B64" ]] || \
  fail "raw archive GET did not repeat the Docker PathStat header"
[[ "$(header_value "$TMP/raw-get.headers" 'Content-Type')" == application/x-tar ]] || fail "raw archive GET Content-Type was $(header_value "$TMP/raw-get.headers" 'Content-Type'), want application/x-tar"
tar -xOf "$TMP/raw-get.tar" 'uploaded file with spaces.txt' >"$TMP/raw extracted.txt" || fail "raw archive GET did not contain the requested member"
cmp -s "$UPLOAD" "$TMP/raw extracted.txt" || fail "raw archive GET member content differs from the uploaded file"
pass "raw v1.53 archive HEAD/GET return Docker PathStat and the tar stream"

# docker export must stream the container rootfs while omitting live
# pseudo-filesystems and mounted volume/tmpfs data. Sentinels live on a named
# volume, both tmpfs spellings, and a tmpfs target containing glob
# metacharacters; rootfs files must survive. dink runs tar inside the container
# with per-mount --exclude patterns, never reading the daemon or node
# filesystem.
EXPORT="$TMP/export.tar"
docker export "$CONTAINER" >"$EXPORT"
EXPORT_LIST="$TMP/export.list"
tar -tf "$EXPORT" | sed 's|^\./||' >"$EXPORT_LIST"
grep -qx 'work/nested dir/initial file.txt' "$EXPORT_LIST" || fail "docker export omitted a container rootfs file"
for excluded in \
  'work/volume/sentinel' \
  'work/short/sentinel' \
  'work/long/sentinel' \
  'work/mount*[x]/sentinel'; do
  if grep -Fqx "$excluded" "$EXPORT_LIST"; then
    fail "docker export included $excluded (mount exclusion failed)"
  fi
done
grep -Fqx 'work/mountAAx/keep.txt' "$EXPORT_LIST" || fail "docker export's literal glob exclusion removed a similarly named rootfs tree"
if grep -qE '^(proc|sys|dev)/' "$EXPORT_LIST"; then
  fail "docker export descended into a live pseudo-filesystem"
fi
pass "docker export streams rootfs and omits pseudo-filesystems, volumes, and tmpfs mounts"

docker stop -t 1 "$CONTAINER" >/dev/null

# A stopped container has no running Pod filesystem. Both raw archive verbs
# must fail with the Docker conflict status instead of fabricating content.
engine_request HEAD "$RAW_PATH" "$TMP/stopped-head.body" "$TMP/stopped-head.headers"
[[ "$(http_status "$TMP/stopped-head.headers")" == 409 ]] || fail "raw archive HEAD on a stopped container returned $(http_status "$TMP/stopped-head.headers"), want 409"
engine_request GET "$RAW_PATH" "$TMP/stopped-get.body" "$TMP/stopped-get.headers"
[[ "$(http_status "$TMP/stopped-get.headers")" == 409 ]] || fail "raw archive GET on a stopped container returned $(http_status "$TMP/stopped-get.headers"), want 409"
grep -qi 'not running' "$TMP/stopped-get.body" || fail "raw archive GET on a stopped container did not explain that it is not running"

if docker cp "$CONTAINER:/work/nested dir/uploaded file with spaces.txt" "$TMP/stopped.txt" >"$TMP/stopped.out" 2>"$TMP/stopped.err"; then
  fail "docker cp from a stopped container unexpectedly succeeded; retained-filesystem semantics are not implemented"
fi
grep -qiE 'not running|no such container|conflict' "$TMP/stopped.err" || {
  cat "$TMP/stopped.err" >&2
  fail "stopped-container copy failed without the expected explicit error"
}
skip "docker cp from a stopped container (known gap: stop deletes the Pod; no retained filesystem snapshot)"

echo "E2E CONTAINER ARCHIVE PASS (container $CONTAINER)"
