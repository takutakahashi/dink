# dink E2E harness

The daemon scenarios exercise a **running** dink daemon through the Docker CLI.
They use cluster credentials directly only when `DINK_E2E_KUBECTL=1` requests
Kubernetes checks.

## Container image

Run `./e2e/image-smoke.sh` with Docker Buildx connected to a Docker daemon on
`linux/amd64`. This builds the repository Dockerfile, runs `dink --help` inside
the image, and removes the test image tag. GitHub Actions runs the same check
after Gitleaks and publishes `linux/amd64` and `linux/arm64` images to
`ghcr.io/<owner>/<repository>` on default-branch pushes. Published tags are
`latest` and `sha-<full-commit-sha>`.

## Compose lifecycle

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_IMAGE=busybox:1.37       # optional
./e2e/run.sh
```

`run.sh` covers:

- registry pull;
- container rename with ID preservation and old-name lookup removal;
- `compose up -d --wait` with a readiness dependency and short-name DNS;
- named-volume data visible through `docker run -v`;
- `compose logs`;
- direct `docker exec` reading the scoped resolver and fetching over `web`;
- `docker top` listing a workload process;
- `compose run --rm --no-deps` (attach-before-start);
- short-lived `docker run --rm` with a named volume: its record must disappear,
  and with `DINK_E2E_KUBECTL=1` its Pod and PVC must also disappear so
  `docker volume rm` frees the name;
- `compose down` retaining the named volume and `compose down -v` removing it.

Same-namespace isolation (requires kubectl and the namespace used by dink):

```bash
export KUBECONFIG=/path/to/kubeconfig
export DINK_E2E_NAMESPACE=dink-dev
DINK_E2E_KUBECTL=1 ./e2e/run.sh
```

This creates one unrelated Pod and Service labeled
`dink-e2e/project=<random>` and expects egress from a dink workload to both
addresses to be denied, short DNS not to resolve, and the reverse direction
(unrelated Pod to the dink workload and scoped DNS) to be denied. The fixture
resolves its own Service through kube-dns as a positive control; the dink
workload then queries that same kube-dns IP explicitly and must not receive an
answer. The script deletes only its labeled fixture objects. The Compose exec
attached-stdin checks (closed stdin and piped stdin) run by default.

## Alias isolation on one daemon

Two Compose projects both define `web` and `client`; each client must resolve
its own `web` short name and `web.dink.local`, must not reach the other
project's workload IP, and project B must keep its alias after project A is
removed.

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/alias-isolation.sh
```

## Container statistics

Requires a daemon started with `--metrics-source=kubernetes` and a cluster
that serves `metrics.k8s.io/v1beta1` PodMetrics (normally metrics-server). The
daemon's namespaced Role needs `get` on `metrics.k8s.io` `pods`.

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/stats.sh
```

The scenario starts one container, checks the raw Docker-shaped one-shot
payload (container ID, `read`, CPU and memory fields, `online_cpus=1`, positive
memory usage), reads two streamed samples to confirm `precpu_stats` continuity
and a nondecreasing `total_usage`, runs `docker stats --no-stream`, then stops
the container and requires a 409. PID, block-I/O, and network counters are
expected to be zero because Kubernetes metrics do not provide them. The
scenario is live-verified on k3s against a cluster that serves PodMetrics,
including the bounded cold-start retry and the stopped-container 409.

## Container in-place resource update

Requires a cluster with the `pods/resize` subresource and in-place Pod vertical
scaling enabled. The daemon Role needs `update` on `pods/resize`. dink uses the
Kubernetes resize subresource and does not delete or recreate a running Pod.

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_KUBECTL=1
export KUBECONFIG=...
export DINK_E2E_NAMESPACE=dink-dev
./e2e/update.sh
```

The scenario starts a Guaranteed container with `--cpus 0.5 --memory 96m`, then
changes CPU and memory while checking that the container ID and Pod UID stay
the same. It lowers CPU and raises memory (a supported transition that the
kubelet should apply), then lowers memory while keeping QoS. If the kubelet
defers the memory decrease because usage exceeds the new limit, the scenario
requires an explicit `PodResizePending/Deferred` condition and reports that
honestly instead of claiming the decrease was applied. It also proves that an
unsupported `--cpu-shares` field is rejected atomically, that a
`BestEffort`→`Guaranteed` resize is rejected with a QoS explanation, and that
an update to a stopped container is persisted and applied to the next Pod. It
also creates a shared-network owner/member pair with explicit initial resources
and resizes only the member, checking that the member resources change, the
Burstable QoS class is unchanged, and the owner workload and `dink-gate` helper
resources stay untouched.

Without `DINK_E2E_KUBECTL=1`, the CLI, HostConfig, heartbeat, and stopped-start
checks still run; the Pod UID, spec resources, QoS class, and kubelet-reported
applied resources are inspected only in kubectl mode. The scenario never
creates or deletes the namespace and removes only its own containers.

## Container create resource fields

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/create-resources.sh
```

dink applies only `HostConfig.NanoCpus` and `HostConfig.Memory` at create.
Docker resource knobs that cannot be mapped safely to Kubernetes are rejected
atomically with `501` naming every field rather than silently ignored. That
covers CPU shares, CFS quota/period and realtime fields, CPU count/percent,
cpusets, cgroup parent, memory reservation/swap/swappiness/kernel memory, PIDs
limits, block-I/O weights and per-device rates, and Windows-only I/O maximums.
Zero, empty, and omitted values remain accepted, as do Docker CLI's default
sentinels `PidsLimit=&0`, `MemorySwap=0`, and `MemorySwappiness=&-1` (a zero or
negative PIDs limit means unlimited and `-1` swappiness means unset). The
scenario proves a supported create still runs, both CLI and raw-API rejection
paths name each field, a combined request returns one atomic error, and a
rejected create leaves no container record.

## Container list ordering and filters

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/ps-filters.sh
```

The scenario creates three containers and one exited container, then checks
that `docker ps -a` is newest-first, `--last N` returns the newest N including
stopped containers, `before`/`since` are exclusive and resolve names or ID
prefixes, `status` implies all, and `exited`/`name` select the expected
container. It also confirms unknown and malformed filter values are rejected.

## Two dink instances in one namespace

Start a second daemon with the same kubeconfig/namespace and a different
`--scope`, then:

```bash
export DOCKER_HOST=unix:///tmp/dink-a.sock
export DOCKER_HOST_B=unix:///tmp/dink-b.sock
./e2e/two-instances.sh
```

The script verifies each instance lists only its own containers, volumes, and
networks, cross-instance inspect/volume/network access is denied, and workload
traffic between the two instances' networks is denied.

## Root generation after deleting an instance root

`root-generation.sh` deletes daemon A's root ConfigMap with foreground cascade
and checks that the running daemon fails closed instead of writing against the
dead ownership anchor. It then recreates the same name/metadata with a new UID
and checks for the second refusal path, while daemon B stays writable.

```bash
export DOCKER_HOST=unix:///tmp/dink-a.sock
export DOCKER_HOST_B=unix:///tmp/dink-b.sock
export DINK_E2E_NAMESPACE=dink-dev
export DINK_E2E_SCOPE_A=one              # daemon A's --scope
./e2e/root-generation.sh
```

This scenario is destructive: **restart daemon A afterwards** so it adopts the
recreated root generation. It requires `kubectl`, `jq`, and `curl`, plus
ConfigMap list/get/create/delete and PVC list permission. Only an owned volume
record and its PVC are created
before deletion; the script removes its temporary directory and any sibling
test volume it created. Use a disposable namespace.

## Image save/load across daemons

`image-save.sh` constructs a self-contained `FROM scratch` archive with a
static probe and a unique custom file, loads it into daemon A, saves it through
`GET /images/get`, loads daemon B from that archive, and runs it with
`--pull=never`. It checks that B could not see the image before import, that
both daemons report the same Docker config ID, that the archive contains
`manifest.json` plus a complete OCI image layout, that every OCI manifest,
config and layer descriptor matches its blob SHA-256 and size, and that the
custom file content survives.

```bash
export DOCKER_HOST=unix:///tmp/dink-a.sock
export DOCKER_HOST_B=unix:///tmp/dink-b.sock
./e2e/image-save.sh
```

Both daemons need the registry push/runtime handoff described above, and B
must run with a different `--scope` in the same namespace. The runtime digest
B pushes must be pullable by kubelet. The script requires `jq` and
`sha256sum` for OCI layout verification. Set `DINK_E2E_REGISTRY_CATALOG` to an
unauthenticated registry base URL (for example `http://127.0.0.1:5000`) to also
prove that the two scopes wrote distinct instance-hashed repositories; the
check needs `curl`, `jq`, and `sha256sum`. Without it, the script prints an
explicit skip. It never creates Kubernetes objects and removes only its own
tag on each daemon.

## Image push

`image-push.sh` tags a pulled image with a nested destination repository and a
non-latest tag, runs `docker push` (Docker CLI sends the repository in the path
and the tag in the query), then removes the local tag and pulls the destination
back from the registry. The returned image ID must match the source.

```bash
DOCKER_HOST=unix:///tmp/dink.sock \
DINK_E2E_PUSH_REPOSITORY=127.0.0.1:5000/dink \
./e2e/image-push.sh
```

The repository must be reachable by the daemon and accept the request
credentials (anonymous is suitable only for a disposable loopback test
registry). The supervisor verified the scenario live on k3s with a disposable
registry, including the nested non-latest tag and source-tag preservation.

## Registry distribution metadata

`distribution.sh` pushes a single-platform image to a nested repository, then
removes the local tag and asks `GET /distribution/{name}/json` for that tag.
The endpoint must resolve the repository directly against the registry, so the
response carries the pushed manifest digest, media type, size, and the platform
recorded in the image configuration. It also requests the same manifest by full
and 12-character image ID and checks that both map to the recorded immutable
digest. A malformed `X-Registry-Auth` must be ignored, and an unknown tag must
return `404` with Docker's `No such image` message.

```bash
DOCKER_HOST=unix:///tmp/dink.sock \
DINK_E2E_PUSH_REPOSITORY=127.0.0.1:5000/dink \
./e2e/distribution.sh
```

The daemon needs its normal `--registry-push` handoff for the destination
registry, and plain HTTP requires the explicit test-only
`--registry-allow-http` flag. Multi-platform indexes (all children, with
variant, OS version, and OS features) are covered by unit tests because the
scenario deliberately pushes a single-platform image.

## Published ports

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_HOST_PORT=28080       # optional; must be free on the daemon host
DINK_E2E_LOCAL_HOST=1 ./e2e/published-port.sh
```

The listener is created on the daemon host, so only set `DINK_E2E_LOCAL_HOST=1`
when the daemon and the CLI run on the same machine.

## Daemon restart

After a restart, re-run `./e2e/run.sh` with the same `DOCKER_HOST`. dink
reconstructs its owned records from ConfigMaps, restores published ports, and
re-syncs DNS on startup. A restart-specific script is not provided because
restarting the daemon is an operator action; the expected checks are:

```bash
docker ps -a
docker volume ls
docker network ls
docker exec <running-client> cat /etc/resolv.conf
docker compose up --wait
```

## Compose build through BuildKit

`build.sh` needs a daemon started with the opt-in managed BuildKit builder and
a registry handoff:

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_BUILD_IMAGE=dink-e2e-build:latest
./e2e/build.sh
```

It compiles a tiny static probe, builds a `FROM scratch` image with
`docker compose build`, runs it with `compose run`, then rebuilds with a changed
build argument and verifies that the same tag resolves to the newest image while
the previous image ID stays inspectable. Start dink with `--buildkit-image`
(managed rootless builder) plus `--buildkit-push` and `--buildkit-runtime` (or the
`--registry-push`/`--registry-runtime` defaults). The builder must be able to
push to `--buildkit-push`; kubelet must be able to pull the resulting digest from
`--buildkit-runtime`. A build-only deployment can name
`--registry-runtime-secret` (or use `--registry-push-auth-file` for runtime
verification) without `--registry-push`; the general `/images/load` backend
stays disabled. With the managed transport enabled, Buildx's `docker`
driver probes `POST /grpc` and selects it, so the ordinary Compose build runs
through dink. If the transport gate is closed (endpoint-only or missing registry
handoff), `/grpc` returns the required 501 and Buildx falls back client-side to
its `docker-container` driver; dink refuses that privileged builder container
and schedules no Pod for it. The harness snapshots existing `buildx_buildkit_*`
containers before each build and fails if one appears, so the no-fallback
guarantee is asserted rather than assumed. It never starts a builder itself.

The checked-in harness uses an unauthenticated disposable registry. An
authenticated variant was live-verified separately on k3s with synthetic Basic
auth: the daemon used only `--buildkit-push`/`--buildkit-runtime` (no general
`--registry-push`) plus real operator `--buildkit-push-secret` and
`--registry-runtime-secret` Secrets, the client's `DOCKER_CONFIG` was empty,
and the private registry returned 401 for an unauthenticated `/v2/` control.
Build, image inspect, Compose run, `docker run --pull=never`, a same-tag
rebuild that kept the previous image ID, and a Compose rerun all passed before
the namespace was deleted. The operator credential only answers BuildKit's
`/session` Credentials request for the configured builder registry; it is never
the client's session auth and is not persisted. Keep any such registry and
Secrets disposable and scoped to the test namespace.

## Read-only binds, configs and secrets

`mounts.sh` requires a daemon started with `--bind-source-root` for this E2E
directory and for Docker Compose's config/secret staging directory. dink does
not copy files from the CLI host; the daemon must be able to read each source.

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/mounts.sh
```

It runs a Compose service with a read-only directory bind, a read-only
single-file bind, a Compose config, and a Compose secret, checks all four
contents, and verifies that a writable host bind is rejected. Every accepted
source is snapshotted into a Pod-scoped Kubernetes Secret; no `hostPath` is
created. The live pass for this scenario is supervisor-verified on k3s, including the
symlink and out-of-root rejections and cleanup of mount Secrets.

## Container archive and `docker cp`

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/archive.sh
```

The scenario uses a running BusyBox container and the normal Docker CLI. It
uploads and downloads a nested file whose path contains spaces, checks exact
content and mode `0640`, verifies that `docker cp ... -` emits a valid tar
archive, and confirms unrelated container files are unchanged. dink streams the
tar through the owned workload Pod; it never reads the daemon or node
filesystem. It also checks directory-contents (`container:/dir/.`) extraction
with root-relative members and copying into an existing local directory.

The image must contain a `tar` executable. Upload archives may be identity tar
or gzip/bzip2/xz-compressed tar. Both the wire bytes and decoded tar bytes are
bounded by `--container-archive-max-bytes`, and the decoded tar is validated
before execution; absolute paths, traversal, symlinks, hardlinks, devices, and
FIFOs are rejected. The scenario additionally sends a gzip-compressed archive
through the raw v1.53 PUT route and verifies the extracted content.
`noOverwriteDirNonDir` and `copyUIDGID` are implemented and unit-tested; a
separate live API probe covered the file-over-directory rejection and an
explicit-root `copyUIDGID` conversion, while this scenario does not exercise
those flags and non-root or name-based ownership resolution remain pending.
The scenario also issues raw
v1.53 `HEAD`/`GET` requests: `HEAD` must return the base64
`X-Docker-Container-Path-Stat` header, `GET` must return `application/x-tar`
with the requested member, and both must return `409` with a not-running
message after the container stops. Copying from a stopped container is an
explicit known gap because dink's stop deletes the Pod and retains no
filesystem; the script verifies that this path fails explicitly. The full
scenario, including directory contents, existing local destinations, gzip
upload, and export exclusions, is live-verified.

## Container commit

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_COMMIT_REPOSITORY=127.0.0.1:5000/dink   # or DINK_E2E_PUSH_REPOSITORY
./e2e/commit.sh
```

The daemon needs a working `--registry-push` handoff, and kubelet must be able
to pull the resulting runtime image (a separate `--registry-runtime` is
allowed). Use `--registry-allow-http` only with a disposable test registry.
`DINK_E2E_COMMIT_REPOSITORY` (or `DINK_E2E_PUSH_REPOSITORY`) names that
registry base; the scenario appends a unique `commit-proof` repository and
tag. The container image must provide `tar`.

The scenario starts a BusyBox container with a named volume and tmpfs, writes
a rootfs sentinel plus sentinels through both mounts, and commits with
`--no-pause`. It checks the returned `sha256:` config ID, the inspect Author,
and a `RepoDigest` carrying the manifest digest separately from the config ID.
It runs the result with `--pull=never`, then extracts the saved layer and
requires the rootfs file while rejecting the volume, tmpfs, and
kubelet-generated `/etc/hosts`, `/etc/hostname`, and `/etc/resolv.conf`
members. Finally it stops the container and issues a raw v1.53 commit, which
must return 501 with the non-retained-filesystem explanation. The equivalent
probe was live-verified on k3s; the script requires `jq`, `tar`, and `curl`.

## Container filesystem diff

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/diff.sh
```

The container image must provide `tar`, and the daemon must be able to read the
image's immutable runtime digest from its configured registry handoff. dink
has no daemon-side writable layer: it reconstructs the base tree from the
image manifest digest's layer tars and AUFS whiteouts, then streams metadata
from the owned Kubernetes Pod using the same exclusions as `docker export`.
No host filesystem is read.

The scenario creates files under `/tmp`, appends to and chmods `/etc/passwd`,
deletes `/etc/group`, and writes sentinels through a named volume and tmpfs.
It requires `A` (add), `C` (modify), and `D` (delete) entries, surviving
ancestor directories, ascending path order, and no false modifications of
untouched base files. Named-volume, tmpfs, `/proc`, `/sys`, `/dev`, the dink
gate, and kubelet-generated `/etc/hosts`, `/etc/hostname`, and
`/etc/resolv.conf` must stay hidden. It also checks that the container ID and
Pod start time do not change, then stops the container and requires the raw
v1.53 changes request to return `409` with a running-container explanation.

Limits: the container must be running because stop deletes its Pod and
writable filesystem; an image without an immutable registry digest returns
`501`, and a registry read failure returns `502`. Directories may be
synthesized when a tar omits a parent. The base tree is rebuilt per request,
so very large images can be expensive and hit the explicit entry/byte caps
instead of exhausting the daemon. File contents are never read, so edits that
preserve size and mtime are not reported; capability/xattr-only changes are
also outside the standard-tar metadata comparison.

## Container kill signals

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/kill-signal.sh
```

The scenario runs a shell that traps `SIGTERM` and exits `7`, sends
`docker kill -s TERM`, and checks that the trap exit status survives through
`docker wait` and inspect. It also verifies that killing an already-stopped
container returns `409`, that an unknown signal name returns `400`, and that
the default `SIGKILL` path reports `137`. Non-SIGKILL signals are delivered by
executing `kill -<number> 1` in the owned workload container, so the image must
provide `kill`; this scenario is implemented but not yet live-verified.

## Container pause limitation

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/pause.sh
```

dink does not have a cgroup freezer or an injected workload supervisor. A
normal Kubernetes container runs its workload as PID 1, and Linux ignores
`SIGSTOP` sent to that namespace init from inside the same PID namespace. The
scenario therefore asserts the honest result for an ordinary BusyBox
workload: both `docker pause` and the raw route return `501` with the PID-1 /
freezer explanation, every process that the attempt stopped is resumed, and
inspect/list/exec keep reporting the running container. It also checks that a
second pause does not return a stale "already paused" conflict and that
`docker unpause` reports the container was never paused. The paused
inspect/list shape and exec `409` behavior are unit-tested for a runtime that
can freeze the init; a live positive pause needs a cgroup freezer or a
workload supervisor.

## Operator-mapped writable PVC binds

Plain writable host binds are rejected. To exercise the explicit operator
mapping, mount one pre-existing PVC into the daemon Pod and start dink with:

```bash
--bind-pvc-mapping /var/lib/dink/shared=operator-pvc:compose-projects
```

The test runner must see that same PVC at the same canonical root. Then run:

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_BIND_ROOT=/var/lib/dink/shared
export DINK_E2E_BIND_PVC=operator-pvc
./e2e/writable-pvc.sh
```

Set `DINK_E2E_KUBECTL=1` with `KUBECONFIG` and `DINK_E2E_NAMESPACE` to also
compare the PVC UID, labels, annotations, owner references, and deletion state
before and after the run. The harness never creates or deletes the PVC and
removes only its own temporary directory and containers. The direct form is
live-verified in both directions, and `docker inspect` must report the mount
as `Mode=rw` with `RW=true`.

Compose short and long writable bind syntax uses the same backend:

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_BIND_ROOT=/var/lib/dink/shared
export DINK_E2E_BIND_PVC=operator-pvc
./e2e/writable-compose.sh
```

It checks both short `SOURCE:TARGET:rw` and long `type: bind` mounts, the
`rw`/`RW=true` inspect fields, workload-to-runner and runner-to-workload
writes, and `compose down`. It passed live on k3s, with the operator PVC's
identity, metadata, spec and data unchanged afterwards.

## Compose scale and DNS membership

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/scale.sh
```

The scenario starts `web` at three replicas and then scales it down to two. It
parses the complete IPv4 address set behind the `web` alias (never substring
matching) and compares it to the exact sorted set of replica Pod IPs. It also
fetches HTTP from every replica before and after scale-down, so a DNS entry that
does not serve traffic cannot pass.

## Ephemeral published ports

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/ports.sh
```

The Compose fixture publishes a bare `8080` target (empty `HostPort`, wildcard
host IP) and `127.0.0.1::8081` (empty `HostPort`, loopback host IP), and runs a
separate HTTP server on each container port. dink must allocate two distinct
host ports atomically, report each key separately through inspect, `docker ps`,
and `docker port`, serve each payload through its own allocation, and preserve
both allocations across a restart.

Live HTTP runs by default when `DOCKER_HOST` is a unix socket or loopback TCP
address. Set `DINK_E2E_LIVE_HTTP=0` for a remote daemon, or `1` to force it.

## Shared network mode

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/network-mode.sh
```

The fixture creates the owner and every `network_mode: service:web` peer before
starting the owner, so dink can place them in one Pod. The script starts the
owner alone, starts the peer's independent gate, verifies the same Pod IP and
loopback HTTP from peer logs and `docker exec`, then stops, restarts, and removes
the peer while checking that the owner keeps serving. It also verifies that a
dynamic `container:<id>` join after the owner Pod exists is rejected with 409.

Kubernetes regular-container membership is immutable. Create all
`network_mode` members before starting the owner; late joins are intentionally
unsupported rather than silently mapped to a separate Pod or ordinary network.

## Compose build dependency

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
export DINK_E2E_DEPS_BASE=dink-e2e-deps-base:latest
export DINK_E2E_DEPS_APP=dink-e2e-deps-app:latest
./e2e/build-deps.sh
```

This requires the same explicit BuildKit and registry handoff as `build.sh`.
It builds a base service and an app whose build uses
`additional_contexts: dep: service:base`, then checks that the app copied a file
from the base context and that `compose run app` executes.

## Reserved slots

Run `DINK_BIN=./dink ./e2e/reserved-slots.sh` with jq to check the CLI's
offline Role output for two independent scopes. It requires no cluster or
credentials and does not exercise admission or Kubernetes authorization.
