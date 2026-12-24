#!/usr/bin/env bash
# Docker create resource-field honesty E2E.
#
# dink applies only HostConfig.NanoCpus and HostConfig.Memory at create time.
# Docker resource knobs without a safe Kubernetes mapping must be rejected
# atomically with 501 naming every field, not silently ignored.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
STAMP="$(date +%s)-$RANDOM"
PREFIX="dink-e2e-create-res-$STAMP"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-create-res.XXXXXX")"
NAMES=()

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

urlencode() {
  jq -rn --arg v "$1" '$v | @uri'
}

raw_create() {
  local name=$1 body=$2
  local path="/containers/create?name=$(urlencode "$name")"
  case "$DOCKER_HOST" in
    unix://*)
      curl --silent --show-error --max-time 120 \
        --unix-socket "${DOCKER_HOST#unix://}" -X POST \
        -H 'Content-Type: application/json' --data-binary @"$body" \
        -o "$TMP/create.json" -w '%{http_code}' \
        "http://localhost/v1.53$path"
      ;;
    tcp://*)
      curl --silent --show-error --max-time 120 -X POST \
        -H 'Content-Type: application/json' --data-binary @"$body" \
        -o "$TMP/create.json" -w '%{http_code}' \
        "http://${DOCKER_HOST#tcp://}/v1.53$path"
      ;;
    http://*|https://*)
      curl --silent --show-error --max-time 120 -X POST \
        -H 'Content-Type: application/json' --data-binary @"$body" \
        -o "$TMP/create.json" -w '%{http_code}' \
        "${DOCKER_HOST%/}/v1.53$path"
      ;;
    *)
      fail "unsupported DOCKER_HOST for the raw create check: $DOCKER_HOST"
      ;;
  esac
}

cleanup() {
  status=$?
  if ((${#NAMES[@]})); then
    for name in "${NAMES[@]}"; do
      docker rm -f "$name" >/dev/null 2>&1 || true
    done
  fi
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

for tool in jq curl; do
  command -v "$tool" >/dev/null || fail "$tool is required for the create-resources scenario"
done

docker pull "$IMAGE" >/dev/null
pass "image pull ($IMAGE)"

# Supported fields still create and run a Pod.
SUPPORTED="$PREFIX-supported"
NAMES+=("$SUPPORTED")
docker create --name "$SUPPORTED" --cpus 1 --memory 64m "$IMAGE" true >/dev/null
[[ "$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$SUPPORTED")" == 1000000000 ]] ||
  fail "supported create did not preserve NanoCpus"
[[ "$(docker inspect -f '{{.HostConfig.Memory}}' "$SUPPORTED")" == 67108864 ]] ||
  fail "supported create did not preserve Memory"
docker start -a "$SUPPORTED" >/dev/null
[[ "$(docker inspect -f '{{.State.ExitCode}}' "$SUPPORTED")" == 0 ]] ||
  fail "supported create did not run with exit 0"
pass "NanoCpus and Memory create still succeeds and runs"

# Docker CLI always sends PidsLimit=0, which means unlimited and must not be
# mistaken for a requested limit.
ZERO_PIDS="$PREFIX-zero-pids"
NAMES+=("$ZERO_PIDS")
docker create --name "$ZERO_PIDS" --pids-limit 0 "$IMAGE" true >/dev/null
docker inspect "$ZERO_PIDS" >/dev/null
NEGATIVE_PIDS="$PREFIX-negative-pids"
NAMES+=("$NEGATIVE_PIDS")
docker create --name "$NEGATIVE_PIDS" --pids-limit -1 "$IMAGE" true >/dev/null
docker inspect "$NEGATIVE_PIDS" >/dev/null
pass "explicit zero and negative PidsLimit values remain accepted as unlimited"

check_cli_reject() {
  local name=$1 field=$2
  shift 2
  local out status
  NAMES+=("$name")
  set +e
  out="$(docker create --name "$name" "$@" "$IMAGE" true 2>&1)"
  status=$?
  set -e
  [[ "$status" -ne 0 ]] || fail "create with $field unexpectedly succeeded"
  grep -Fq "$field" <<<"$out" || fail "create error did not name $field: $out"
  if docker inspect "$name" >/dev/null 2>&1; then
    fail "rejected create left a container record for $name"
  fi
  pass "create rejects $field and leaves no record"
}

check_raw_reject() {
  local name=$1 field=$2 extra=$3 status
  NAMES+=("$name")
  jq -cn --arg image "$IMAGE" --argjson extra "$extra" \
    '{Image:$image,HostConfig:({"NanoCpus":1000000000,"Memory":67108864} + $extra)}' \
    >"$TMP/raw.json"
  status="$(raw_create "$name" "$TMP/raw.json")"
  [[ "$status" == 501 ]] || \
    fail "raw create with $field returned HTTP $status, want 501: $(cat "$TMP/create.json")"
  jq -er --arg field "$field" '.message | select(contains($field))' "$TMP/create.json" >/dev/null || \
    fail "raw create error did not name $field: $(cat "$TMP/create.json")"
  if docker inspect "$name" >/dev/null 2>&1; then
    fail "rejected raw create left a container record for $name"
  fi
  pass "raw create rejects $field and leaves no record"
}

check_cli_reject "$PREFIX-cpu-shares" CpuShares --cpu-shares 512
check_cli_reject "$PREFIX-memory-reservation" MemoryReservation --memory-reservation 32m
check_cli_reject "$PREFIX-memory-swap" MemorySwap --memory 64m --memory-swap 128m
check_cli_reject "$PREFIX-cpu-quota" CpuQuota --cpu-quota 50000
check_cli_reject "$PREFIX-cpu-period" CpuPeriod --cpu-period 100000
check_cli_reject "$PREFIX-cpuset-cpus" CpusetCpus --cpuset-cpus 0
check_cli_reject "$PREFIX-cpuset-mems" CpusetMems --cpuset-mems 0
check_cli_reject "$PREFIX-pids-limit" PidsLimit --pids-limit 100
check_cli_reject "$PREFIX-blkio-weight" BlkioWeight --blkio-weight 500

# A rejected name must remain usable; validation happens before any record.
REUSED="$PREFIX-cpu-shares"
docker create --name "$REUSED" "$IMAGE" true >/dev/null
docker inspect "$REUSED" >/dev/null
pass "rejected create does not reserve its name"

# These knobs are Windows-only or no longer exposed by every Docker CLI, so
# send the HostConfig shape directly. The daemon must still be honest about
# each decoded field instead of dropping it during JSON unmarshalling.
check_raw_reject "$PREFIX-cgroup-parent" CgroupParent '{"CgroupParent":"dink-e2e"}'
check_raw_reject "$PREFIX-memory-swappiness" MemorySwappiness '{"MemorySwappiness":0}'
check_raw_reject "$PREFIX-kernel-memory" KernelMemory '{"KernelMemory":33554432}'
check_raw_reject "$PREFIX-kernel-memory-tcp" KernelMemoryTCP '{"KernelMemoryTCP":16777216}'
check_raw_reject "$PREFIX-cpu-rt-period" CpuRealtimePeriod '{"CpuRealtimePeriod":1000000}'
check_raw_reject "$PREFIX-cpu-rt-runtime" CpuRealtimeRuntime '{"CpuRealtimeRuntime":500000}'
check_raw_reject "$PREFIX-cpu-count" CpuCount '{"CpuCount":2}'
check_raw_reject "$PREFIX-cpu-percent" CpuPercent '{"CpuPercent":50}'
check_raw_reject "$PREFIX-blkio-weight-device" BlkioWeightDevice \
  '{"BlkioWeightDevice":[{"Path":"/dev/sda","Weight":500}]}'
check_raw_reject "$PREFIX-device-read-bps" BlkioDeviceReadBps \
  '{"BlkioDeviceReadBps":[{"Path":"/dev/sda","Rate":1048576}]}'
check_raw_reject "$PREFIX-device-write-bps" BlkioDeviceWriteBps \
  '{"BlkioDeviceWriteBps":[{"Path":"/dev/sda","Rate":1048576}]}'
check_raw_reject "$PREFIX-device-read-iops" BlkioDeviceReadIOps \
  '{"BlkioDeviceReadIOps":[{"Path":"/dev/sda","Rate":100}]}'
check_raw_reject "$PREFIX-device-write-iops" BlkioDeviceWriteIOps \
  '{"BlkioDeviceWriteIOps":[{"Path":"/dev/sda","Rate":100}]}'
check_raw_reject "$PREFIX-io-maxiops" IOMaximumIOps '{"IOMaximumIOps":1000}'
check_raw_reject "$PREFIX-io-maxbandwidth" IOMaximumBandwidth '{"IOMaximumBandwidth":1048576}'

# Docker CLI always serializes these defaults. They mean "unset" and must not
# turn every normal create into a 501.
DEFAULT_SENTINELS="$PREFIX-defaults"
NAMES+=("$DEFAULT_SENTINELS")
jq -cn --arg image "$IMAGE" '{Image:$image,Cmd:["true"],HostConfig:{
  "NanoCpus":1000000000,"Memory":67108864,
  "MemorySwap":0,"MemorySwappiness":-1,"PidsLimit":0,
  "BlkioWeightDevice":[],"BlkioDeviceReadBps":[],"BlkioDeviceWriteBps":[],
  "BlkioDeviceReadIOps":[],"BlkioDeviceWriteIOps":[]
}}' >"$TMP/defaults.json"
STATUS="$(raw_create "$DEFAULT_SENTINELS" "$TMP/defaults.json")"
[[ "$STATUS" == 201 ]] || \
  fail "default resource sentinels returned HTTP $STATUS, want 201: $(cat "$TMP/create.json")"
docker inspect "$DEFAULT_SENTINELS" >/dev/null
pass "Docker default resource sentinels remain accepted"

# One request with several unsupported fields must fail atomically and name
# every field, rather than applying the supported fields and ignoring the rest.
COMBINED="$PREFIX-combined"
NAMES+=("$COMBINED")
cat >"$TMP/combined.json" <<EOF
{"Image":"$IMAGE","HostConfig":{"NanoCpus":1000000000,"Memory":67108864,"CpuShares":512,"MemoryReservation":33554432,"MemorySwap":134217728,"MemorySwappiness":0,"CgroupParent":"dink-e2e","PidsLimit":100}}
EOF
STATUS="$(raw_create "$COMBINED" "$TMP/combined.json")"
[[ "$STATUS" == 501 ]] || fail "combined raw create returned HTTP $STATUS, want 501"
jq -er '.message | select(test("CgroupParent") and test("CpuShares") and test("MemoryReservation") and test("MemorySwap") and test("MemorySwappiness") and test("PidsLimit"))' \
  "$TMP/create.json" >/dev/null ||
  fail "combined rejection did not name every field: $(cat "$TMP/create.json")"
if docker inspect "$COMBINED" >/dev/null 2>&1; then
  fail "combined rejection left a container record"
fi
pass "combined unsupported fields return one atomic 501 naming every field"

echo "E2E CREATE RESOURCES PASS ($IMAGE)"
