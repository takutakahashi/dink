#!/usr/bin/env bash
# Container in-place resource update E2E.
#
# dink maps POST /containers/{id}/update to the Kubernetes Pod resize
# subresource. This scenario exercises the supported subset (NanoCpus and
# Memory), keeps the Pod QoS class stable, proves that an unsupported field is
# rejected before any write, and checks that an update to a stopped container
# is persisted for the next Pod generation.
#
# Set DINK_E2E_KUBECTL=1 with KUBECONFIG and DINK_E2E_NAMESPACE to additionally
# verify the owned Pod UID, spec resources, QoS class, and kubelet-reported
# applied resources. The cluster and its Role must allow update on pods/resize.
set -Eeuo pipefail

: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_UPDATE_IMAGE:-${DINK_E2E_IMAGE:-busybox:1.37}}"
CONTAINER="dink-e2e-update-$(date +%s)-$RANDOM"
QOS_CONTAINER="dink-e2e-update-qos-$(date +%s)-$RANDOM"
GROUP_OWNER="dink-e2e-update-group-owner-$(date +%s)-$RANDOM"
GROUP_MEMBER="dink-e2e-update-group-member-$(date +%s)-$RANDOM"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/dink-e2e-update.XXXXXX")"

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }

cleanup() {
  status=$?
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker rm -f "$QOS_CONTAINER" >/dev/null 2>&1 || true
  docker rm -f "$GROUP_MEMBER" "$GROUP_OWNER" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  exit "$status"
}
trap cleanup EXIT

KUBECTL=0
if [[ "${DINK_E2E_KUBECTL:-0}" == "1" ]]; then
  : "${KUBECONFIG:?set KUBECONFIG when DINK_E2E_KUBECTL=1}"
  : "${DINK_E2E_NAMESPACE:?set DINK_E2E_NAMESPACE when DINK_E2E_KUBECTL=1}"
  command -v kubectl >/dev/null || fail "kubectl is required when DINK_E2E_KUBECTL=1"
  command -v jq >/dev/null || fail "jq is required when DINK_E2E_KUBECTL=1"
  KUBECTL=1
fi

container_id() { docker inspect -f '{{.Id}}' "$1"; }
host_nano() { docker inspect -f '{{with index .HostConfig "NanoCpus"}}{{.}}{{else}}0{{end}}' "$1"; }
host_memory() { docker inspect -f '{{with index .HostConfig "Memory"}}{{.}}{{else}}0{{end}}' "$1"; }
running() { docker inspect -f '{{.State.Running}}' "$1"; }
log_lines() { docker logs "$1" 2>&1 | wc -l | tr -d ' '; }

wait_exec() {
  local container="$1"
  for _ in $(seq 1 120); do
    if docker exec "$container" true >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  fail "container $container did not become ready for exec"
}

wait_lines() {
  local container="$1" minimum="$2" lines=0
  for _ in $(seq 1 120); do
    lines="$(log_lines "$container")"
    if (( lines >= minimum )); then
      printf '%s' "$lines"
      return 0
    fi
    sleep 0.25
  done
  fail "container $container produced $lines log lines, want at least $minimum"
}

wait_exited() {
  local container="$1"
  for _ in $(seq 1 120); do
    if [[ "$(docker inspect -f '{{.State.Status}}' "$container")" == "exited" ]]; then
      return 0
    fi
    sleep 0.5
  done
  fail "container $container did not reach the exited state"
}

pod_json() {
  local short="$1"
  kubectl -n "$DINK_E2E_NAMESPACE" get pods \
    -l "dink.io/container=$short,dink.io/workload=true" -o json
}

wait_pod_uid() {
  local short="$1" json count uid phase
  for _ in $(seq 1 120); do
    json="$(pod_json "$short")"
    count="$(jq -r '.items | length' <<<"$json")"
    if [[ "$count" == "1" ]]; then
      uid="$(jq -r '.items[0].metadata.uid // empty' <<<"$json")"
      phase="$(jq -r '.items[0].status.phase // empty' <<<"$json")"
      if [[ -n "$uid" && "$phase" == "Running" ]]; then
        printf '%s' "$uid"
        return 0
      fi
    fi
    sleep 0.5
  done
  fail "Pod for container $short did not become Running"
}

wait_pod_gone() {
  local short="$1" json count
  for _ in $(seq 1 120); do
    json="$(pod_json "$short")"
    count="$(jq -r '.items | length' <<<"$json")"
    if [[ "$count" == "0" ]]; then
      return 0
    fi
    sleep 0.5
  done
  fail "Pod for stopped container $short is still present"
}

pod_spec_check() {
  local short="$1" uid="$2" cpu="$3" memory="$4" qos="$5" json
  json="$(pod_json "$short")"
  jq -e --arg uid "$uid" --arg cpu "$cpu" --arg memory "$memory" --arg qos "$qos" '
    [.items[] | select(.metadata.uid == $uid)] as $pods
    | (($pods | length) == 1)
      and ($pods[0].status.qosClass == $qos)
      and ([$pods[0].spec.containers[]
            | select(.name == "workload")
            | ((.resources.requests.cpu == $cpu)
               and (.resources.limits.cpu == $cpu)
               and (.resources.requests.memory == $memory)
               and (.resources.limits.memory == $memory))] | all)
  ' <<<"$json" >/dev/null ||
    fail "Pod $short does not match cpu=$cpu memory=$memory qos=$qos: $json"
}

pod_besteffort_check() {
  local short="$1" uid="$2" json
  json="$(pod_json "$short")"
  jq -e --arg uid "$uid" '
    [.items[] | select(.metadata.uid == $uid)] as $pods
    | (($pods | length) == 1)
      and ($pods[0].status.qosClass == "BestEffort")
      and ([$pods[0].spec.containers[]
            | select(.name == "workload")
            | (((.resources.requests // {}) | length) == 0)
              and (((.resources.limits // {}) | length) == 0)] | all)
  ' <<<"$json" >/dev/null ||
    fail "Pod $short is not an unchanged BestEffort Pod: $json"
}

pod_container_check() {
  local json="$1" uid="$2" name="$3" cpu="$4" memory="$5" qos="$6"
  jq -e --arg uid "$uid" --arg name "$name" --arg cpu "$cpu" --arg memory "$memory" --arg qos "$qos" '
    [.items[] | select(.metadata.uid == $uid)] as $pods
    | (($pods | length) == 1)
      and (($pods[0].status.qosClass // "") == $qos)
      and (([$pods[0].spec.containers[] | select(.name == $name)] | length) == 1)
      and ([$pods[0].spec.containers[]
            | select(.name == $name)
            | ((.resources.requests.cpu == $cpu)
               and (.resources.limits.cpu == $cpu)
               and (.resources.requests.memory == $memory)
               and (.resources.limits.memory == $memory))] | all)
  ' <<<"$json" >/dev/null
}

pod_actual() {
  local short="$1" json has cpu memory
  json="$(pod_json "$short")"
  has="$(jq -r '[.items[0].status.containerStatuses[]? | select(.name == "workload") | .resources] | any(. != null)' <<<"$json")"
  cpu="$(jq -r '.items[0].status.containerStatuses[]? | select(.name == "workload") | .resources.requests.cpu // .resources.limits.cpu // empty' <<<"$json")"
  memory="$(jq -r '.items[0].status.containerStatuses[]? | select(.name == "workload") | .resources.requests.memory // .resources.limits.memory // empty' <<<"$json")"
  printf '%s %s %s' "$has" "$cpu" "$memory"
}

wait_applied() {
  local short="$1" cpu="$2" memory="$3" json state actual_cpu actual_memory missing=0
  for _ in $(seq 1 120); do
    read -r state actual_cpu actual_memory <<<"$(pod_actual "$short")"
    if [[ "$state" != "true" ]]; then
      missing=$((missing + 1))
      if (( missing >= 30 )); then
        printf 'SKIP  status.containerStatuses[].resources is not exposed; Pod spec, UID, and heartbeat checks still apply\n'
        return 0
      fi
      sleep 1
      continue
    fi
    missing=0
    if [[ "$actual_cpu" == "$cpu" && "$actual_memory" == "$memory" ]]; then
      pass "kubelet reports applied CPU=$cpu memory=$memory"
      return 0
    fi
    sleep 1
  done
  json="$(pod_json "$short")"
  fail "kubelet did not report applied CPU=$cpu memory=$memory (last CPU=${actual_cpu:-?} memory=${actual_memory:-?}): $json"
}

# Kubernetes may defer a memory limit decrease while the container is using
# more than the new limit. Accept that honest outcome only when the kubelet
# reports PodResizePending/Deferred; otherwise require the applied values.
wait_transition() {
  local short="$1" cpu="$2" memory="$3" json state actual_cpu actual_memory pending in_progress reason missing=0
  for _ in $(seq 1 120); do
    read -r state actual_cpu actual_memory <<<"$(pod_actual "$short")"
    if [[ "$state" != "true" ]]; then
      missing=$((missing + 1))
      if (( missing >= 30 )); then
        printf 'SKIP  status.containerStatuses[].resources is not exposed; desired Pod spec and UID checks still apply\n'
        return 0
      fi
      sleep 1
      continue
    fi
    missing=0
    json="$(pod_json "$short")"
    pending="$(jq -r '[.items[0].status.conditions[]? | select(.type == "PodResizePending" and .status == "True")] | length' <<<"$json")"
    in_progress="$(jq -r '[.items[0].status.conditions[]? | select(.type == "PodResizeInProgress" and .status == "True")] | length' <<<"$json")"
    if [[ "$actual_cpu" == "$cpu" && "$actual_memory" == "$memory" && "$pending" == "0" && "$in_progress" == "0" ]]; then
      pass "kubelet reports the memory decrease applied with CPU=$cpu memory=$memory"
      return 0
    fi
    if [[ "$pending" != "0" ]]; then
      reason="$(jq -r '.items[0].status.conditions[]? | select(.type == "PodResizePending" and .status == "True") | .reason // ""' <<<"$json")"
      if [[ "$reason" == "Deferred" ]]; then
        printf 'PASS  kubelet deferred the memory decrease (desired CPU=%s memory=%s, reported CPU=%s memory=%s)\n' \
          "$cpu" "$memory" "$actual_cpu" "$actual_memory"
        return 0
      fi
    fi
    sleep 1
  done
  fail "resize did not apply or report PodResizePending/Deferred for CPU=$cpu memory=$memory: $(pod_json "$short")"
}

docker pull "$IMAGE" >/dev/null
pass "image pulled: $IMAGE"

docker run -d --name "$CONTAINER" --cpus 0.5 --memory 96m "$IMAGE" \
  sh -c 'while :; do echo tick; sleep 0.2; done' >/dev/null
CID="$(container_id "$CONTAINER")"
[[ -n "$CID" ]] || fail "could not resolve the container ID"
SHORT="${CID:0:12}"
wait_exec "$CONTAINER"
[[ "$(host_nano "$CONTAINER")" == "500000000" ]] ||
  fail "initial HostConfig.NanoCpus = $(host_nano "$CONTAINER"), want 500000000"
[[ "$(host_memory "$CONTAINER")" == "100663296" ]] ||
  fail "initial HostConfig.Memory = $(host_memory "$CONTAINER"), want 100663296"

POD_UID=""
if [[ "$KUBECTL" == 1 ]]; then
  POD_UID="$(wait_pod_uid "$SHORT")"
  pod_spec_check "$SHORT" "$POD_UID" "500m" "96Mi" "Guaranteed"
  wait_applied "$SHORT" "500m" "96Mi"
fi
pass "container started with Guaranteed CPU and memory requests=limits"

BEFORE_LINES="$(wait_lines "$CONTAINER" 2)"
docker update --cpus 0.25 --memory 128m "$CONTAINER" >/dev/null
[[ "$(container_id "$CONTAINER")" == "$CID" ]] || fail "CPU/memory increase changed the container ID"
[[ "$(running "$CONTAINER")" == "true" ]] || fail "container is not running after the resize"
[[ "$(host_nano "$CONTAINER")" == "250000000" && "$(host_memory "$CONTAINER")" == "134217728" ]] ||
  fail "HostConfig after CPU decrease/memory increase = $(host_nano "$CONTAINER")/$(host_memory "$CONTAINER")"
if [[ "$KUBECTL" == 1 ]]; then
  pod_spec_check "$SHORT" "$POD_UID" "250m" "128Mi" "Guaranteed"
  wait_applied "$SHORT" "250m" "128Mi"
fi
AFTER_LINES="$(wait_lines "$CONTAINER" $((BEFORE_LINES + 2)))"
(( AFTER_LINES > BEFORE_LINES )) || fail "workload logs did not advance after the resize"
pass "CPU decrease and memory increase applied in place without replacing the container or Pod"

docker update --cpus 0.5 --memory 64m "$CONTAINER" >/dev/null
[[ "$(container_id "$CONTAINER")" == "$CID" ]] || fail "memory-decrease update changed the container ID"
[[ "$(running "$CONTAINER")" == "true" ]] || fail "container is not running after the memory decrease"
[[ "$(host_nano "$CONTAINER")" == "500000000" && "$(host_memory "$CONTAINER")" == "67108864" ]] ||
  fail "HostConfig after CPU increase/memory decrease = $(host_nano "$CONTAINER")/$(host_memory "$CONTAINER")"
if [[ "$KUBECTL" == 1 ]]; then
  pod_spec_check "$SHORT" "$POD_UID" "500m" "64Mi" "Guaranteed"
  wait_transition "$SHORT" "500m" "64Mi"
fi
pass "memory decrease kept the desired spec and Guaranteed QoS"

BEFORE_NANO="$(host_nano "$CONTAINER")"
BEFORE_MEMORY="$(host_memory "$CONTAINER")"
if docker update --cpu-shares 512 "$CONTAINER" >"$TMP/unsupported.out" 2>&1; then
  fail "an unsupported CpuShares update unexpectedly succeeded"
fi
grep -q 'not supported by dink' "$TMP/unsupported.out" ||
  fail "unsupported update error did not identify the dink limitation: $(cat "$TMP/unsupported.out")"
grep -q 'CpuShares' "$TMP/unsupported.out" ||
  fail "unsupported update error did not name CpuShares: $(cat "$TMP/unsupported.out")"
[[ "$(host_nano "$CONTAINER")" == "$BEFORE_NANO" && "$(host_memory "$CONTAINER")" == "$BEFORE_MEMORY" ]] ||
  fail "unsupported update partially changed HostConfig"
[[ "$(container_id "$CONTAINER")" == "$CID" ]] || fail "unsupported update changed the container ID"
if [[ "$KUBECTL" == 1 ]]; then
  pod_spec_check "$SHORT" "$POD_UID" "500m" "64Mi" "Guaranteed"
fi
pass "unsupported field rejected atomically with no partial resize"

docker run -d --name "$QOS_CONTAINER" "$IMAGE" sleep 300 >/dev/null
QID="$(container_id "$QOS_CONTAINER")"
QSHORT="${QID:0:12}"
wait_exec "$QOS_CONTAINER"
QUID=""
if [[ "$KUBECTL" == 1 ]]; then
  QUID="$(wait_pod_uid "$QSHORT")"
  pod_besteffort_check "$QSHORT" "$QUID"
fi
if docker update --cpus 0.25 --memory 64m "$QOS_CONTAINER" >"$TMP/qos.out" 2>&1; then
  fail "a BestEffort to Guaranteed resize unexpectedly succeeded"
fi
grep -q 'QoS class' "$TMP/qos.out" ||
  fail "QoS rejection did not explain the class invariant: $(cat "$TMP/qos.out")"
grep -q 'BestEffort' "$TMP/qos.out" ||
  fail "QoS rejection did not identify the existing BestEffort class: $(cat "$TMP/qos.out")"
[[ "$(host_nano "$QOS_CONTAINER")" == "0" && "$(host_memory "$QOS_CONTAINER")" == "0" ]] ||
  fail "rejected QoS change partially updated HostConfig"
[[ "$(container_id "$QOS_CONTAINER")" == "$QID" && "$(running "$QOS_CONTAINER")" == "true" ]] ||
  fail "rejected QoS change disturbed the container"
if [[ "$KUBECTL" == 1 ]]; then
  pod_besteffort_check "$QSHORT" "$QUID"
fi
pass "QoS-changing resize rejected atomically; no Pod or container replacement"

docker stop -t 1 "$CONTAINER" >/dev/null
wait_exited "$CONTAINER"
if [[ "$KUBECTL" == 1 ]]; then
  wait_pod_gone "$SHORT"
fi
pass "container stopped and its backing Pod was removed"

docker update --cpus 0.75 --memory 128m "$CONTAINER" >/dev/null
[[ "$(container_id "$CONTAINER")" == "$CID" ]] || fail "stopped update changed the container ID"
[[ "$(host_nano "$CONTAINER")" == "750000000" && "$(host_memory "$CONTAINER")" == "134217728" ]] ||
  fail "stopped update HostConfig = $(host_nano "$CONTAINER")/$(host_memory "$CONTAINER")"
if [[ "$KUBECTL" == 1 ]]; then
  wait_pod_gone "$SHORT"
fi
pass "stopped container update persisted CPU and memory without a Pod"

docker start "$CONTAINER" >/dev/null
wait_exec "$CONTAINER"
[[ "$(container_id "$CONTAINER")" == "$CID" ]] || fail "restart changed the container ID"
[[ "$(host_nano "$CONTAINER")" == "750000000" && "$(host_memory "$CONTAINER")" == "134217728" ]] ||
  fail "restart lost the persisted HostConfig"
if [[ "$KUBECTL" == 1 ]]; then
  NEW_UID="$(wait_pod_uid "$SHORT")"
  [[ "$NEW_UID" != "$POD_UID" ]] || fail "restart reused the deleted Pod UID"
  pod_spec_check "$SHORT" "$NEW_UID" "750m" "128Mi" "Guaranteed"
  wait_applied "$SHORT" "750m" "128Mi"
fi
wait_lines "$CONTAINER" 2 >/dev/null
pass "next start created a new Pod with the persisted CPU and memory"

GROUP_OWNER_ID="$(docker create --name "$GROUP_OWNER" --cpus 0.5 --memory 128m "$IMAGE" sleep 300)"
GROUP_MEMBER_ID="$(docker create --name "$GROUP_MEMBER" --network "container:$GROUP_OWNER_ID" --cpus 0.1 --memory 32m "$IMAGE" sleep 300)"
docker start "$GROUP_OWNER" >/dev/null
wait_exec "$GROUP_OWNER"
docker start "$GROUP_MEMBER" >/dev/null
wait_exec "$GROUP_MEMBER"

GROUP_OWNER_NANO="$(host_nano "$GROUP_OWNER")"
GROUP_OWNER_MEMORY="$(host_memory "$GROUP_OWNER")"
[[ "$GROUP_OWNER_NANO" == "500000000" && "$GROUP_OWNER_MEMORY" == "134217728" ]] ||
  fail "group owner HostConfig = $GROUP_OWNER_NANO/$GROUP_OWNER_MEMORY, want 500000000/134217728"
[[ "$(host_nano "$GROUP_MEMBER")" == "100000000" && "$(host_memory "$GROUP_MEMBER")" == "33554432" ]] ||
  fail "group member HostConfig = $(host_nano "$GROUP_MEMBER")/$(host_memory "$GROUP_MEMBER"), want 100000000/33554432"
GROUP_SHORT="${GROUP_OWNER_ID:0:12}"
GROUP_UID=""
GROUP_QOS=""
GROUP_MEMBER_KUBE=""
GROUP_OWNER_RES=""
GROUP_GATE_RES=""
if [[ "$KUBECTL" == 1 ]]; then
  GROUP_UID="$(wait_pod_uid "$GROUP_SHORT")"
  GROUP_JSON="$(pod_json "$GROUP_SHORT")"
  GROUP_QOS="$(jq -r '.items[0].status.qosClass // empty' <<<"$GROUP_JSON")"
  [[ "$GROUP_QOS" == "Burstable" ]] ||
    fail "shared group Pod QoS = ${GROUP_QOS:-?}, want Burstable before the member resize: $GROUP_JSON"
  GROUP_MEMBER_KUBE="$(jq -r --arg uid "$GROUP_UID" '[.items[] | select(.metadata.uid == $uid) | .spec.containers[] | select(.name | startswith("member-")) | .name] | first // empty' <<<"$GROUP_JSON")"
  [[ -n "$GROUP_MEMBER_KUBE" && "$GROUP_MEMBER_KUBE" != "null" ]] ||
    fail "could not identify the shared-network member container: $GROUP_JSON"
  pod_container_check "$GROUP_JSON" "$GROUP_UID" "$GROUP_MEMBER_KUBE" "100m" "32Mi" "$GROUP_QOS" ||
    fail "initial shared-network member resources/QoS do not match 100m/32Mi $GROUP_QOS: $GROUP_JSON"
  GROUP_OWNER_RES="$(jq -S -c --arg uid "$GROUP_UID" '[.items[] | select(.metadata.uid == $uid) | .spec.containers[] | select(.name == "workload") | .resources] | first' <<<"$GROUP_JSON")"
  GROUP_GATE_RES="$(jq -S -c --arg uid "$GROUP_UID" '[.items[] | select(.metadata.uid == $uid) | .spec.containers[] | select(.name == "dink-gate") | .resources] | first' <<<"$GROUP_JSON")"
  [[ -n "$GROUP_OWNER_RES" && "$GROUP_OWNER_RES" != "null" ]] ||
    fail "could not identify the owner workload resources: $GROUP_JSON"
  [[ -n "$GROUP_GATE_RES" && "$GROUP_GATE_RES" != "null" ]] ||
    fail "could not identify the dink-gate helper resources: $GROUP_JSON"
fi

docker update --cpus 0.25 --memory 64m "$GROUP_MEMBER" >/dev/null
[[ "$(container_id "$GROUP_MEMBER")" == "$GROUP_MEMBER_ID" ]] || fail "member update changed the member container ID"
[[ "$(running "$GROUP_MEMBER")" == "true" ]] || fail "member is not running after the resize"
[[ "$(host_nano "$GROUP_MEMBER")" == "250000000" && "$(host_memory "$GROUP_MEMBER")" == "67108864" ]] ||
  fail "member HostConfig after resize = $(host_nano "$GROUP_MEMBER")/$(host_memory "$GROUP_MEMBER")"
[[ "$(host_nano "$GROUP_OWNER")" == "$GROUP_OWNER_NANO" && "$(host_memory "$GROUP_OWNER")" == "$GROUP_OWNER_MEMORY" ]] ||
  fail "member update changed the owner HostConfig"
if [[ "$KUBECTL" == 1 ]]; then
  GROUP_AFTER="$(pod_json "$GROUP_SHORT")"
  [[ "$(jq -r '.items[0].metadata.uid // empty' <<<"$GROUP_AFTER")" == "$GROUP_UID" ]] ||
    fail "member update replaced the shared Pod"
  pod_container_check "$GROUP_AFTER" "$GROUP_UID" "$GROUP_MEMBER_KUBE" "250m" "64Mi" "$GROUP_QOS" ||
    fail "member resources/QoS were not resized in the shared Pod: $GROUP_AFTER"
  [[ "$(jq -S -c --arg uid "$GROUP_UID" '[.items[] | select(.metadata.uid == $uid) | .spec.containers[] | select(.name == "workload") | .resources] | first' <<<"$GROUP_AFTER")" == "$GROUP_OWNER_RES" ]] ||
    fail "member update changed the owner workload resources"
  [[ "$(jq -S -c --arg uid "$GROUP_UID" '[.items[] | select(.metadata.uid == $uid) | .spec.containers[] | select(.name == "dink-gate") | .resources] | first' <<<"$GROUP_AFTER")" == "$GROUP_GATE_RES" ]] ||
    fail "member update changed the gate helper resources"
fi
pass "shared-network member update changed only the member resources and kept Burstable QoS"

echo "E2E UPDATE PASS (in-place resize, QoS invariants, atomic rejection, stopped persistence, grouped member isolation; container $CONTAINER)"
