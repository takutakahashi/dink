#!/usr/bin/env bash
# Compose E2E for a running dink daemon.
#
# Requirements:
#   DOCKER_HOST=unix:///path/to/dink.sock (or a loopback tcp address)
#   docker CLI with the compose plugin
# Optional:
#   DINK_E2E_IMAGE        image with busybox-compatible sh/httpd/wget (default busybox:1.37)
#   DINK_E2E_KUBECTL=1    also run same-namespace isolation checks with kubectl
#   KUBECONFIG, DINK_E2E_NAMESPACE for the kubectl checks
#
# The script never creates or deletes the Kubernetes namespace. It only removes
# objects labeled dink-e2e/<project> that it created.
set -Eeuo pipefail

cd "$(dirname "$0")"
: "${DOCKER_HOST:?set DOCKER_HOST to the dink daemon socket/address}"
IMAGE="${DINK_E2E_IMAGE:-busybox:1.37}"
PROJECT="${DINK_E2E_PROJECT:-dink-e2e-$(date +%s)-$RANDOM}"
export DINK_E2E_IMAGE="$IMAGE"
COMPOSE=(docker compose -p "$PROJECT" -f compose.yaml)
FIXTURE="${PROJECT}-unrelated"
KUBECTL_USED=0
RENAME_OLD=""
RENAME_NEW=""
WAIT_NAME=""
WAIT_EXIT_FILE=""
RMVOL="${PROJECT}_rm"
RMNAME="${PROJECT}-rm"
FIRST_REQUEST_DIR=""

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; exit 1; }
skip() { printf 'SKIP  %s\n' "$*"; }

cleanup() {
  status=$?
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  docker volume rm "${PROJECT}_data" >/dev/null 2>&1 || true
  [[ -n "$RENAME_OLD" ]] && docker rm -f "$RENAME_OLD" >/dev/null 2>&1 || true
  [[ -n "$RENAME_NEW" ]] && docker rm -f "$RENAME_NEW" >/dev/null 2>&1 || true
  [[ -n "$WAIT_NAME" ]] && docker rm -f "$WAIT_NAME" >/dev/null 2>&1 || true
  [[ -n "$WAIT_EXIT_FILE" ]] && rm -f "$WAIT_EXIT_FILE" || true
  docker rm -f "$RMNAME" >/dev/null 2>&1 || true
  docker volume rm "$RMVOL" >/dev/null 2>&1 || true
  [[ -n "$FIRST_REQUEST_DIR" ]] && rm -rf "$FIRST_REQUEST_DIR" || true
  if [[ "$KUBECTL_USED" == 1 ]]; then
    kubectl -n "$DINK_E2E_NAMESPACE" delete pod,service -l "dink-e2e/project=$PROJECT" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

docker pull "$IMAGE" >/dev/null
pass "image pull ($IMAGE)"

IMAGE_ID="$(docker image inspect --format '{{.Id}}' "$IMAGE")"
[[ -n "$IMAGE_ID" ]] || fail "could not read the pulled image ID"
NAME="$IMAGE"
ALIASES=()
if [[ "$NAME" != */* ]]; then
  [[ "${NAME##*:}" != "$NAME" ]] || NAME="$NAME:latest"
  ALIASES=("docker.io/library/$NAME" "index.docker.io/library/$NAME")
elif [[ "$NAME" == docker.io/* ]]; then
  ALIASES=("index.docker.io/${NAME#docker.io/}")
elif [[ "$NAME" == index.docker.io/* ]]; then
  ALIASES=("docker.io/${NAME#index.docker.io/}")
fi
for reference in "${ALIASES[@]}"; do
  ACTUAL="$(docker image inspect --format '{{.Id}}' "$reference")" || fail "canonical reference $reference is not inspectable"
  [[ "$ACTUAL" == "$IMAGE_ID" ]] || fail "canonical reference $reference resolved to $ACTUAL, want $IMAGE_ID"
done
if (( ${#ALIASES[@]} > 0 )); then
  pass "nested canonical image routes inspect the same image ID"
fi

ALIAS="dink-e2e-alias-$(date +%s)-$RANDOM:local"
docker tag "$IMAGE" "$ALIAS"
docker image rm "$ALIAS" >/dev/null
if docker image inspect "$ALIAS" >/dev/null 2>&1; then
  fail "removed tag alias is still inspectable"
fi
docker image inspect "$IMAGE" >/dev/null
[[ "$(docker image inspect --format '{{.Id}}' "$IMAGE")" == "$IMAGE_ID" ]] || fail "alias removal changed the original image ID"
pass "tag-scoped image removal preserves the original reference and ID"

RENAME_OLD="$PROJECT-rename-old"
RENAME_NEW="$PROJECT-rename-new"
docker create --name "$RENAME_OLD" "$IMAGE" true >/dev/null
RENAME_ID="$(docker inspect --format '{{.Id}}' "$RENAME_OLD")"
docker rename "$RENAME_OLD" "$RENAME_NEW"
[[ "$(docker inspect --format '{{.Id}}' "$RENAME_NEW")" == "$RENAME_ID" ]] || fail "rename changed the Docker container ID"
if docker inspect "$RENAME_OLD" >/dev/null 2>&1; then
  fail "renamed container is still addressable by its old name"
fi
docker rm "$RENAME_NEW" >/dev/null
pass "container rename preserves ID and moves name lookup"

# Waiting for a created but never-started container is already satisfied in
# Docker (condition not-running => !state.Running) and must return exit code 0
# without waiting for a start that may never happen.
WAIT_NAME="$PROJECT-wait-created"
docker create --name "$WAIT_NAME" "$IMAGE" true >/dev/null
WAIT_OUT="$(timeout 10 docker wait "$WAIT_NAME")" || fail "docker wait on a created, never-started container did not return within 10s"
[[ "$WAIT_OUT" == 0 ]] || fail "docker wait on a created container returned $WAIT_OUT, want 0"
docker rm "$WAIT_NAME" >/dev/null
WAIT_NAME=""
pass "docker wait resolves immediately for a created, never-started container"

# The CLI exit status for an --rm workload must survive the daemon's
# concurrent auto-removal of the container record.
set +e
docker run --rm "$IMAGE" sh -ec 'sleep 1; exit 23' >/dev/null 2>&1
DIRECT_RM_EXIT=$?
set -e
[[ "$DIRECT_RM_EXIT" == 23 ]] || fail "docker run --rm returned $DIRECT_RM_EXIT, want 23"
pass "docker run --rm preserves the workload exit status"

"${COMPOSE[@]}" up -d --wait --wait-timeout 180
pass "compose up --wait (readiness dependency web->client, short-name DNS, volume-backed content)"

WEB_ID="$("${COMPOSE[@]}" ps -q web)"
CLIENT_ID="$("${COMPOSE[@]}" ps -q client)"
[[ -n "$WEB_ID" && -n "$CLIENT_ID" ]] || fail "compose ps did not return both containers"

"${COMPOSE[@]}" logs web 2>&1 | grep -q dink-e2e-web-started || fail "compose logs web did not contain startup output"
pass "compose logs"

docker exec "$CLIENT_ID" cat /etc/resolv.conf | grep -q '^nameserver' || fail "client has no scoped resolver"
pass "direct docker exec reads scoped resolv.conf"

docker top "$CLIENT_ID" -ef 2>/dev/null | grep -q 'sh' || fail "docker top did not list the workload process"
pass "docker top lists workload processes"

if command -v curl >/dev/null && command -v jq >/dev/null; then
  case "$DOCKER_HOST" in
    unix://*)
      TOP_REQUEST=(--unix-socket "${DOCKER_HOST#unix://}" "http://localhost/v1.53/containers/$CLIENT_ID/top?ps_args=-ef")
      ;;
    tcp://*)
      TOP_REQUEST=("http://${DOCKER_HOST#tcp://}/v1.53/containers/$CLIENT_ID/top?ps_args=-ef")
      ;;
    *)
      TOP_REQUEST=()
      skip "raw /top shape check: unsupported DOCKER_HOST"
      ;;
  esac
  if [[ "${#TOP_REQUEST[@]}" -gt 0 ]]; then
    curl --silent --show-error --max-time 30 "${TOP_REQUEST[@]}" | jq -e '
      (.Titles | type == "array" and length > 1 and all(.[]; type == "string")) and
      (.Titles | length) as $fields |
      (.Processes | type == "array" and length > 0 and
        all(.[]; type == "array" and length == $fields and all(.[]; type == "string"))) and
      any(.Processes[]; any(.[]; contains("sh")))
    ' >/dev/null || fail "raw /top?ps_args=-ef did not return equal-width Titles/Processes rows"
    pass "raw /top?ps_args=-ef returns equal-width Titles/Processes rows"
  fi
else
  skip "raw /top shape check: curl and jq are not both available"
fi

docker exec "$CLIENT_ID" wget -qO- http://web:8080/ | grep -q compose-ready || fail "short service name did not answer"
pass "direct docker exec resolves short service alias"

# Start three fresh clients at once. Each performs exactly one HTTP request:
# there is no retry loop, so this fails if a newly created workload cannot use
# the short service alias on its first request. The same runs exercise
# attach-before-start and the default Compose stdin attach path.
FIRST_REQUEST_DIR="$(mktemp -d)"
FIRST_REQUEST_PIDS=()
for index in 1 2 3; do
  "${COMPOSE[@]}" run -T --rm --no-deps client sh -c 'wget -qO- http://web:8080/' \
    >"$FIRST_REQUEST_DIR/$index.out" 2>"$FIRST_REQUEST_DIR/$index.err" &
  FIRST_REQUEST_PIDS+=("$!")
done
for index in 1 2 3; do
  wait "${FIRST_REQUEST_PIDS[index - 1]}" || fail "fresh Compose client $index failed before its first request (see $FIRST_REQUEST_DIR/$index.err)"
  grep -q compose-ready "$FIRST_REQUEST_DIR/$index.out" || fail "fresh Compose client $index did not receive compose-ready on its first request"
done
pass "three fresh Compose clients resolved web on their first request with no retry"
pass "compose run -T --rm --no-deps (attach-before-start)"

WAIT_EXIT_FILE="$(mktemp)"
set +e
"${COMPOSE[@]}" run -T --rm --no-deps client sh -ec 'printf wait-proof; sleep 1; exit 23' >"$WAIT_EXIT_FILE" 2>&1
COMPOSE_RM_EXIT=$?
set -e
[[ "$COMPOSE_RM_EXIT" == 23 ]] || fail "compose run --rm returned $COMPOSE_RM_EXIT, want 23"
grep -q wait-proof "$WAIT_EXIT_FILE" || fail "compose run --rm did not stream its workload output"
rm -f "$WAIT_EXIT_FILE"
WAIT_EXIT_FILE=""
pass "compose run --rm preserves the streamed output and workload exit status"

docker volume inspect "${PROJECT}_data" >/dev/null
docker run --rm -v "${PROJECT}_data":/data "$IMAGE" cat /data/index.html | grep -q compose-ready || fail "named volume did not retain content"
pass "named PVC-backed volume"

PVC_BEFORE=""
if [[ "${DINK_E2E_KUBECTL:-0}" == 1 ]]; then
  : "${DINK_E2E_NAMESPACE:?set DINK_E2E_NAMESPACE for kubectl volume teardown checks}"
  command -v kubectl >/dev/null || fail "kubectl is required for volume teardown checks"
  KUBECTL_USED=1
  PVC_BEFORE="$(kubectl -n "$DINK_E2E_NAMESPACE" get pvc -l 'dink.io/managed=true,dink.io/kind=volume' -o name | sort)"
fi
docker run --rm --name "$RMNAME" -v "$RMVOL:/data" "$IMAGE" sh -c 'printf rm-pod-proof >/data/proof'
RM_REMOVED=0
for _ in $(seq 1 120); do
  if ! docker inspect "$RMNAME" >/dev/null 2>&1; then
    RM_REMOVED=1
    break
  fi
  sleep 0.5
done
[[ "$RM_REMOVED" == 1 ]] || fail "docker run --rm did not remove its container record within 60 seconds"
docker volume rm "$RMVOL" >/dev/null || fail "docker volume rm failed after the --rm container exited"
if docker volume inspect "$RMVOL" >/dev/null 2>&1; then
  fail "removed --rm volume is still inspectable"
fi
if [[ "${DINK_E2E_KUBECTL:-0}" == 1 ]]; then
  PVC_REMOVED=0
  for _ in $(seq 1 45); do
    PVC_AFTER="$(kubectl -n "$DINK_E2E_NAMESPACE" get pvc -l 'dink.io/managed=true,dink.io/kind=volume' -o name | sort)"
    NEW_PVCS="$(comm -13 <(printf '%s\n' "$PVC_BEFORE") <(printf '%s\n' "$PVC_AFTER") | sed '/^$/d')"
    if [[ -z "$NEW_PVCS" ]]; then
      PVC_REMOVED=1
      break
    fi
    sleep 1
  done
  if [[ "$PVC_REMOVED" != 1 ]]; then
    kubectl -n "$DINK_E2E_NAMESPACE" get pvc -l 'dink.io/managed=true,dink.io/kind=volume' >&2 || true
    fail "the --rm container's Pod or PVC was not deleted; the PVC still exists"
  fi
fi
pass "docker run --rm deletes its Pod and lets the named volume's PVC be removed"

"${COMPOSE[@]}" exec -T client cat /etc/resolv.conf </dev/null | grep -q '^nameserver' || fail "compose exec -T with closed stdin produced no output"
pass "compose exec -T with closed stdin"

printf 'compose-stdin-payload' | "${COMPOSE[@]}" exec -T client cat | grep -q compose-stdin-payload || fail "compose exec -T did not forward piped stdin"
pass "compose exec -T forwards piped stdin"

if [[ "${DINK_E2E_KUBECTL:-0}" == 1 ]]; then
  : "${DINK_E2E_NAMESPACE:?set DINK_E2E_NAMESPACE for kubectl isolation checks}"
  command -v kubectl >/dev/null || fail "kubectl is required for isolation checks"
  command -v envsubst >/dev/null || fail "envsubst is required for isolation checks"
  KUBECTL_USED=1
  export PROJECT FIXTURE IMAGE
  envsubst < isolation.yaml | kubectl -n "$DINK_E2E_NAMESPACE" apply -f - >/dev/null
  kubectl -n "$DINK_E2E_NAMESPACE" wait --for=condition=Ready "pod/$FIXTURE" --timeout=120s >/dev/null
  POD_IP="$(kubectl -n "$DINK_E2E_NAMESPACE" get pod "$FIXTURE" -o jsonpath='{.status.podIP}')"
  SERVICE_IP="$(kubectl -n "$DINK_E2E_NAMESPACE" get service "$FIXTURE" -o jsonpath='{.spec.clusterIP}')"
  KUBE_DNS_IP="$(kubectl -n "$DINK_E2E_NAMESPACE" exec "$FIXTURE" -- cat /etc/resolv.conf | awk '$1 == "nameserver" { print $2; exit }')"
  WEB_IP="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$WEB_ID")"
  [[ -n "$WEB_IP" ]] || fail "could not read the web Pod IP through docker inspect"
  [[ -n "$POD_IP" && -n "$SERVICE_IP" && -n "$KUBE_DNS_IP" ]] || fail "could not read isolation fixture addresses"

  # Positive controls first: if the fixture cannot reach itself, the negative
  # assertions below would pass for the wrong reason.
  kubectl -n "$DINK_E2E_NAMESPACE" exec "$FIXTURE" -- wget -T 3 -qO- "http://127.0.0.1:8081/" | grep -q unrelated-object || \
    fail "isolation positive control: fixture cannot reach its own Pod IP"
  pass "isolation positive control: fixture reaches its own Pod IP"
  kubectl -n "$DINK_E2E_NAMESPACE" exec "$FIXTURE" -- wget -T 3 -qO- "http://$SERVICE_IP:8081/" | grep -q unrelated-object || \
    fail "isolation positive control: fixture cannot reach its own Service IP"
  pass "isolation positive control: fixture reaches its own Service IP"
  kubectl -n "$DINK_E2E_NAMESPACE" exec "$FIXTURE" -- nslookup "$FIXTURE.$DINK_E2E_NAMESPACE.svc.cluster.local" 2>/dev/null | grep -q '^Name:' || \
    fail "isolation positive control: fixture cannot resolve its own Service DNS"
  pass "isolation positive control: fixture resolves its own Service DNS"

  # Reachability from a dink container to unrelated same-namespace objects
  # must fail. A timeout, refused connection, and DNS failure all count.
  if docker exec "$CLIENT_ID" wget -T 3 -qO- "http://$POD_IP:8081/" >/dev/null 2>&1; then
    fail "dink container reached an unrelated same-namespace Pod IP"
  fi
  pass "unrelated same-namespace Pod IP denied"
  if docker exec "$CLIENT_ID" wget -T 3 -qO- "http://$SERVICE_IP:8081/" >/dev/null 2>&1; then
    fail "dink container reached an unrelated same-namespace Service IP"
  fi
  pass "unrelated same-namespace Service IP denied"
  if docker exec "$CLIENT_ID" nslookup "$FIXTURE" 2>/dev/null | grep -q '^Name:'; then
    fail "unrelated Service short name resolved inside a dink network"
  fi
  pass "unrelated same-namespace short DNS name does not resolve"

  # A dink workload must not use cluster DNS directly. The fixture's positive
  # control above proves that the same nameserver answers for an unrelated Pod;
  # the dink client must not be able to reach it even when addressed explicitly.
  KUBE_DNS_OUT="$(timeout 6 docker exec "$CLIENT_ID" nslookup "$FIXTURE.$DINK_E2E_NAMESPACE.svc.cluster.local" "$KUBE_DNS_IP" 2>&1 || true)"
  if grep -q '^Name:' <<<"$KUBE_DNS_OUT"; then
    fail "dink workload resolved a Kubernetes Service through kube-dns at $KUBE_DNS_IP"
  fi
  pass "dink workload cannot query kube-dns directly"

  # The reverse direction must also fail: an unrelated Pod cannot reach a dink
  # service pod, and cannot resolve its scoped private name.
  if kubectl -n "$DINK_E2E_NAMESPACE" exec "$FIXTURE" -- wget -T 3 -qO- "http://$WEB_IP:8080/" >/dev/null 2>&1; then
    fail "unrelated Pod reached a dink workload Pod IP"
  fi
  pass "unrelated Pod -> dink workload Pod IP denied"
  if kubectl -n "$DINK_E2E_NAMESPACE" exec "$FIXTURE" -- nslookup web.dink.local 2>/dev/null | grep -q '^Name:'; then
    fail "scoped dink DNS name resolved from an unrelated Pod"
  fi
  pass "unrelated Pod cannot resolve scoped dink DNS"
else
  skip "same-namespace isolation: set DINK_E2E_KUBECTL=1 with KUBECONFIG/DINK_E2E_NAMESPACE"
fi

"${COMPOSE[@]}" down --remove-orphans
docker volume inspect "${PROJECT}_data" >/dev/null || fail "named volume was removed by compose down without -v"
pass "compose down keeps the named volume"
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
if docker volume inspect "${PROJECT}_data" >/dev/null 2>&1; then
  fail "compose down -v did not remove the named volume"
fi
pass "compose down -v"

echo "E2E PASS (project $PROJECT)"
