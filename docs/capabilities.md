# dink capability catalog

This catalog distinguishes behavior verified against a live Docker CLI / k3s
environment from behavior that exists in code but has only unit coverage, and
from behavior that is intentionally unsupported.

## Live-verified flows

The following were exercised by the supervisor against a user-authorized k3s
cluster with the Docker CLI 29.x and Docker Compose 5.8.1:

- API negotiation (`docker version` reports API 1.53) and `docker info`.
- Public registry pull, including anonymous `X-Registry-Auth` empty-object
  handling. (Private-registry pull is implemented but not live-verified; see
  the unit-tested section below.)
- `docker image load` of a Docker-save archive, pushed by dink to a
  scope-local registry repository and then run with `--pull=never` using the
  runtime manifest digest. Loading a second archive under the same tag moved
  the tag to the newest image while the previous image ID remained
  inspectable. Repository-prefix isolation across namespaces and recreated
  instances is unit-tested only.
- `docker image save` to a hybrid Docker-save archive with `manifest.json` and
  a complete OCI image layout (`oci-layout`, `index.json`, and blobs), then
  `docker image load` of that archive into a second daemon with a different
  scope. The OCI index descriptor and every referenced manifest, config, and
  layer blob are checked for their recorded SHA-256 digest and size. The second
  daemon could not inspect the source image before import, then loaded the same
  Docker config ID and ran the custom file contents with `--pull=never`. Both
  daemons removed only their own tag. A checked-in two-daemon scenario is
  `e2e/image-save.sh`. Multi-name selection, deduplication by image ID, and
  credential lookup for a private runtime registry are unit-tested only.
- `docker image push` to a nested repository with a non-latest tag, including
  Docker CLI's repository-in-path plus `tag` query convention. The pushed
  digest was pullable and runnable, the tag was absent from a second dink
  scope before import, and removing the pushed destination alias retained the
  source image's original tag. The checked-in scenario is
  `e2e/image-push.sh`.
- Direct `docker run --rm` with a synthetic image process whose exit status is
  nonzero. Docker CLI registers a `condition=removed` wait while the container
  is still `Created`; dink retains the terminal result by accepted container ID
  across the later start generation, so the CLI reports the process status
  instead of a fabricated zero. The checked-in `e2e/run.sh` exercises exit 23,
  and the supervisor re-ran the direct and Compose forms after the fix.
- Container lifecycle: `create`, `start`, `ps`, `logs`, `exec`, `rm`, and plain
  `docker create busybox:1.37 true` with the CLI's default HostConfig
  (`OomKillDisable=false`, null `Ulimits`).
- Running-container `docker cp` upload/download, including a nested path with
  spaces and mode `0640`, and `docker cp ... -` stdout tar output.
  Directory-contents (`path/.`) archives use root-relative members with the
  Docker-style `./` prefix and work when copying into an existing local
  directory; the supervisor live-verified both after the checked-in assertion
  was normalized to accept `name` and `./name`. Stopped-container copy remains
  an explicit gap because stop deletes the Pod.
- Canonical short-name handling for `busybox:1.37` across pull/create/inspect.
- Canonical nested and escaped image routes: the Docker CLI inspected
  `busybox`, `docker.io/library/busybox`, `index.docker.io/library/busybox`,
  and `registry-1.docker.io/library/busybox` as the same ID, including literal
  `/images/<repository>/<name>/json` paths. Tagging an alias and removing that
  alias left the original short name and image ID inspectable; removing the
  last tag removed the image record.
- Compose `up --wait` with two services, a readiness dependency, a named
  volume, and both healthy/running states.
- Scoped DNS: short service alias (`web`) and `web.dink.local` resolve to the
  workload Pod IP; an HTTP request through the alias returns volume-backed
  content.
- Custom scoped DNS domains: dink started with `--dns-domain proof.dink.test`
  and `--cluster-domain isolated.cluster.test`. Workload `resolv.conf` searched
  only `proof.dink.test`; short and fully qualified aliases resolved to the
  expected Pod IP, the configured cluster suffix returned NXDOMAIN, and direct
  kube-dns egress remained denied. Unit tests cover the generated Corefile,
  workload search list, and domain validation.
- Container statistics: with a disposable Role and `--metrics-source=kubernetes`,
  the supervisor live-verified a one-shot response with container identity and
  nonzero memory, streamed CPU continuity, and `docker stats --no-stream`.
  PodMetrics publication initially lagged several polls; the current daemon
  waits up to 30s only for explicitly transient missing-metrics responses,
  returns authorization/API-discovery failures immediately, and advertises
  `Retry-After: 2` if the bounded wait times out. The bounded-wait addition
  is unit-tested and live-verified on k3s: the checked-in scenario completed
  with exit 0, retrying only the transient cold-start 503, and still returned
  409 for a stopped container.
- First-request service discovery: three freshly created Compose clients each
  resolved `web` and received the expected HTTP body on their first request
  with no retry loop. The checked-in Compose scenario starts three parallel
  one-shot clients to assert the same behavior.
- `docker compose run -T --rm --no-deps ...`: attach-before-start upgrades and
  the process output/exit status are delivered.
- Predeclared Compose `network_mode: service:web` groups: the supervisor
  verified owner-only start while the peer remained created, peer start using
  the same Pod IP, peer logs and `docker exec` reaching the owner over
  loopback, and `docker stop` of the peer leaving the owner's HTTP service
  reachable. The supervisor subsequently verified peer restart and cleanup,
  and an independent natural-exit case where the peer exited 23 while the
  owner stayed running. `docker logs` for that exited peer was fixed to use
  the owned retained Pod and exact member container. The checked-in
  `e2e/network-mode.sh` extension then passed live, including wait=23,
  inspect exited/23, retained logs, owner survival, removal, and cleanup.
- `docker compose down -v`.
- `docker exec -i` and default `docker compose exec -T` with attached stdin,
  including closed (`</dev/null`, `docker exec -i` returns exit 0 with output)
  and piped stdin (`printf payload | docker compose exec -T client cat`).
  The fix reads post-upgrade input from the raw hijacked connection instead of
  net/http connReader, whose EOF handling canceled the Kubernetes stream.
- Same-namespace isolation: from a dink workload, an unrelated Pod IP and an
  unrelated Service IP time out, and an unrelated short DNS name does not
  resolve. The fixture resolves its own Service through kube-dns as a positive
  control, while a dink workload cannot query that kube-dns nameserver
  directly. From an unrelated Pod, a dink workload IP is unreachable and the
  scoped `web.dink.local` name does not resolve. Workload NetworkPolicies allow
  DNS only to the dink-owned scoped resolver; the resolver alone has upstream
  kube-dns egress.
- Two dink daemons in one namespace, each with a distinct `--scope`, can run
  identically named networks/workloads and receive distinct Docker object IDs.
  Cross-scope raw `DELETE` of the other instance's objects returns 404, scoped
  DNS serves only each scope's own content, and cross-scope Pod IP traffic
  times out in both directions (independently confirmed live by the
  supervisor).
- Published ports: both a concrete `-p 127.0.0.1:<host>:<container>` mapping
  and Compose's empty `HostPort` requests (bare `8080` and
  `127.0.0.1::8081`) are served by daemon-owned TCP listeners that forward
  through the Kubernetes `pods/portforward` subresource. For empty
  `HostPort`, dink binds port 0, records the kernel allocation per target
  key, reports it through inspect/`docker ps`/`docker port`, and reuses the
  same allocation on stop/start. Repeated HTTP requests before and after a
  graceful daemon restart reached the Pods, and no NodePort, LoadBalancer, or
  Service was created.
- Compose scale and DNS membership: `--scale web=3` produced exactly three
  distinct Pod IPs under the service alias; every replica served HTTP. Scaling
  to two removed one original IP from DNS and left exactly the two remaining
  IPs, with both still serving HTTP.
- Compose build dependency: `additional_contexts: dep: service:base` built
  the base service first, the app stage built `FROM dep` and copied a file
  contributed by the base context, and `compose run app` executed the result.
- Operator-mapped writable PVC binds: with `--bind-pvc-mapping
  ROOT=PVC:SUBPATH`, a container started with a writable bind below `ROOT`
  reads and writes the same files as the daemon-side PVC mount in both
  directions. `docker inspect` reports `Mode=rw` and `RW=true` for writable
  binds and `ro`/`false` for read-only ones; this was fixed from a live-found
  hardcoded-`ro` regression. The supervisor verified the two-way shared
  read/write behavior with a daemon Pod and workload Pod on one local-path
  RWO PVC. The checked-in `e2e/writable-pvc.sh` and Compose wrapper
  `e2e/writable-compose.sh` both passed live: the Compose short and long
  syntaxes reported `rw`/`RW=true`, and writes were visible in both directions
  while the services ran. The operator PVC identity, metadata, spec and data
  were unchanged after teardown.
- Read-only operator-mapped PVC binds: a `:ro`/`ReadOnly=true` source below an
  authorized mapping uses that same live PVC `subPath` rather than a snapshot.
  The supervisor verified on k3s that operator-side edits were visible in the
  running workload, writes were denied, `docker inspect` reported `Mode=ro`
  and `RW=false`, and the operator PVC UID, metadata and spec were unchanged.
- Same-tag Compose rebuild is live-verified: the tag moved to the newest build,
  the older image ID stayed inspectable, and `compose run` used the new image.
  This used the explicit rootless BuildKit test fixture described below; it is
  not a dink deployment default.
- Graceful daemon restart: after restart, `docker info` remained available,
  container and network object IDs were unchanged, the named PVC retained its
  content, scoped DNS still resolved, published ports were restored, and
  cleanup succeeded. A half-closed proxy direction no longer panics or
  truncates the upstream response.
- Wait handshake: `POST /containers/{id}/wait` returns response headers before
  the container exits, allowing Compose to register the wait and then start.
  `not-running` resolves immediately for a created but never-started container
  with exit code 0 (matching Moby's `!state.Running` condition), `next-exit`
  blocks while the container is created or running and resolves once a new
  execution exits (reporting the observed code). A `next-exit` wait registered
  while the container is already exited also blocks for the next exit or
  removal, matching Moby's `conditionAlreadyMet` behavior; it never returns the
  old status immediately. `removed` resolves on record removal and reports the
  terminal result stored for that accepted container ID, including a result
  produced by a later start generation in the Docker CLI `run --rm` flow. The
  auto-remove watcher retains the final exit status keyed by container ID and
  start generation before deleting the record, so an already-accepted wait
  reports the real code. Explicit removal retains the exit status for waiters
  that were already accepted. A new wait on a container that was explicitly
  removed still returns 404, and an accepted wait whose record vanishes
  without a retained status reports an error rather than a fabricated zero
  exit. Retained statuses are bounded to 1024 entries and 10 minutes. The
  generation-crossing `removed` handshake and already-exited `next-exit`
  blocking are unit-tested, and the direct `docker run --rm` CLI path is
  live-verified.
- TTY resize: `POST /exec/{id}/resize` forwards width/height changes from the
  Docker client to the active Kubernetes SPDY exec terminal-size queue. The
  supervisor live-verified `stty` reading back 37 rows by 91 columns after an
  HTTP exec start plus resize. `POST /containers/{id}/resize` is wired to the
  active attach stream; queue adaptation, parameter validation, TTY/running
  guards, and route-to-runtime propagation are unit-tested. Container-attach
  resize over the attach-before-start log path remains a documented limitation
  when no stdin attach stream exists.
- Ordinary `docker compose build` through Buildx (v5.8.1 client): `/_ping`,
  HTTP `UPGRADE /grpc`, Control/Solve, the LLBBridge gateway, and read-only
  containerd Content RPCs. dink translates the default Docker driver's `moby`
  output exporter into a digest-pinned `image` export to its scoped build
  repository, confirms the unique scoped tag resolves to the same manifest
  digest through the runtime-visible repository alias (using runtime pull
  credentials and TLS, since the daemon generally cannot reach the
  builder-visible address), registers the local tag, fetches the returned image
  config by immutable index digest (skipping attestation manifests), and
  materializes workloads from the runtime digest. Zero-exporter Solve requests used by
  Buildx Bake pass through after entitlement validation. Default provenance was
  enabled during the passing live runs. The current gate accepts `/grpc` and
  `/session` only for the opt-in managed rootless builder (`--buildkit-image`)
  together with the registry handoff; an endpoint-only external backend
  returns 501 on both routes by design. The supervisor live-verified the
  managed path end to end on k3s after the runtime-alias tag verifier landed:
  rootless Pod Ready with the explicit setuid-helper option and the
  operator-scoped test seccomp/AppArmor profiles, registry-selector egress,
  immutable tag/digest confirmation, local inspect, Compose run,
  `docker run --pull=never`, a second Pod run, and a same-tag rebuild that
  preserved the old image ID. An earlier run used a supervisor-supplied
  external rootless fixture before the gate changed.
- Repeated Compose build with one tag: the tag resolves to the newest image,
  the older config ID remains inspectable, and `compose run` executes the new
  image. This was verified live with the default Docker Buildx driver against
  a test-only rootless BuildKit Pod (Unconfined seccomp/AppArmor scoped to that
  disposable Pod; no host namespaces, host paths, service-account token, or
  privileged container). That fixture is not a dink deployment default.
- Read-only Compose host sources are snapshots: directory binds
  (`HostConfig.Binds`) and file-backed configs/secrets (`HostConfig.Mounts`
  type bind) are copied into Pod-scoped, instance-owned Kubernetes Secrets and
  projected read-only; no `hostPath` is emitted. The checked-in
  `e2e/mounts.sh` passed on k3s: directory bind, single-file bind, Compose
  `configs:`, `secrets:`, in-root symlink escape, out-of-root source, and
  writable-bind rejection. No mount Secrets remained after teardown.
- DNS/CoreDNS reload fix, PVC name consistency, image inspect timestamps, and
  the `OomKillDisable`/canonical-reference fixes above were each re-verified
  live after landing.

## Implemented with unit tests (live status noted per item)
- `docker events` streaming (filtered event subscriptions, slow-consumer drop
  behavior). Filter matching follows the Docker daemon: `event` is exact unless
  the query names `health_status`, `exec_create`, or `exec_start` (then prefix
  matches), object filters match the actor ID or name by prefix, `image`
  matches the ID/name and tag-stripped variants, and repeated `label` filters
  must all match. Container events carry the container labels, and exec
  lifecycle events use Docker's `exec_create: <cmd>`, `exec_start: <cmd>`, and
  `exec_die` actions. The daemon retains the last 256 events (like Docker's
  event ring) so `--since`/`--until` replays buffered events before switching
  to the live stream; the snapshot and subscription are taken under one lock,
  so a racing event is neither duplicated nor dropped, and `since` after
  `until` returns 400.
- Detached exec stdout/stderr frame capture (attached and non-interactive exec
  are live-verified).
- `docker logs --follow`, `--since`, `--until`, `--tail`, `--timestamps`
  (logs are multiplexed unless the container has a TTY). The Docker CLI sends
  `--since`/`--until` as fractional Unix timestamps (`seconds.nanoseconds`) and
  converts RFC3339 input into that form, so both encodings are accepted. Kubelet
  can only select by whole seconds, so dink requests timestamps internally and
  applies the exact nanosecond bounds to the stream (hiding the timestamps
  unless `--timestamps` was requested). Unit-tested for RFC3339, fractional and
  integer forms and for the live and retained filters. The Docker CLI fractional
  boundary and `--since`/`--tail`/`--follow` against a stopped container whose
  Pod was deleted are live-verified.
- Attach of an already-running container through Kubernetes SPDY attach, including
  the Docker WebSocket variant (`GET /containers/{id}/attach/ws`). The
  WebSocket endpoint uses the same attach lease, ownership checks, and
  stdin/stdout bridge; its stream is raw binary messages rather than Docker
  multiplexed frames. Unit-tested for handshake, log replay, stdin/stdout
  bridging, and missing-container rejection.
- Named-volume create/list/inspect/delete/prune and anonymous volumes, backed
  by PVCs.
- Networks create/list/inspect/delete/connect/disconnect/prune, internal
  networks, aliases, and multiple-network membership.
- Standalone Engine config and secret create/list/inspect/update/delete
  (secret bytes live in Kubernetes Secrets; config bytes live in ConfigMaps).
  Secret inspect matches API v1.53 and never returns the create-only
  `Spec.Data`; it reports the `file` driver instead. Updates persist a
  monotonically increasing `Version.Index`, require `?version=`, and reject a
  stale or non-numeric version and renames. Only `Labels` are mutable: an update
  may echo the current create-only payload (config `Data`/`Templating`, secret
  `Data`/driver) but a changed payload is rejected with 400. The backing data
  object must still be owned by this dink instance. Unit-tested and
  live-verified on k3s by a raw API probe: secret inspect omits `Spec.Data`,
  omitted `?version` and changed payloads return 400, a label-only update bumps
  the version with 200, and a stale version returns 400.
- Owned DNS ConfigMap compare-and-update retries Kubernetes resourceVersion
  conflicts; a forced-conflict-then-success regression verifies that the retry
  reconciles the desired hosts data without losing instance ownership.
- Compose read-only bind/config/secret projection into Pod-scoped Secrets,
  explicit authorized roots, symlink rejection, snapshot size/file limits,
  idempotent re-materialization on start, and removal with the container.
- Container archive/copy (`HEAD`, `GET`, and `PUT
  /containers/{id}/archive`) for running containers. dink streams tar through
  the owned Pod's workload container and never reads the daemon or node
  filesystem. Uploads accept identity tar bodies and gzip, bzip2, or xz
  compressed bodies. The configured limit applies independently to the wire
  body and the decoded tar stream; compressed input is decoded into a private
  staging file and the resulting tar is fully validated before execution.
  Absolute member paths, traversal, symlinks, hardlinks, devices, FIFOs, and
  unsafe path syntax are rejected. The container image must provide `tar` in
  `PATH`. Running-container copy, `path/.` directory contents, and copying into
  an existing local directory are live-verified and checked in. Docker emits
  directory-contents members as `./name`, so the E2E assertion accepts both
  `name` and `./name` spellings. Raw v1.53 `HEAD`/`GET` is live-verified too:
  `HEAD` returns the base64 `X-Docker-Container-Path-Stat` header, `GET`
  returns `application/x-tar`, and both verbs return `409` with a not-running
  message once the container stops.
- Container export (`GET /containers/{id}/export`) streams a `tar -C / -cf - .`
  archive of the owned running Pod's workload filesystem. It excludes the live
  pseudo-filesystems (`/proc`, `/sys`, `/dev`), dink's shared-network gate
  volume (`/dink`), every volume/bind/config/secret/tmpfs mount recorded for
  the container, and kubelet-generated `/etc/hosts`, `/etc/hostname`, and
  `/etc/resolv.conf` files, matching Docker export's omission of volume data and
  avoiding unbounded procfs traversal. The image directory hidden beneath a
  mount cannot be recovered from inside the container, so it is absent rather
  than filled with stale content. It reads the first tar header before sending
  `200` so a missing `tar` executable or a failed exec returns an explicit
  `500`, never a false-success archive. If the tar process fails after the
  `200` has been committed, dink aborts the connection instead of finishing
  the chunked body, so a truncated stream is not reported as a clean success.
  Running-only; stopped export has no retained filesystem. Unit-tested
  (including a real-tar rootfs-present / volume-sentinel-absent check and the
  post-header abort) and live-verified through the checked-in archive
  scenario, which confirms a rootfs file survives while named-volume data and
  live pseudo-filesystems are omitted. Independent k3s checks also covered
  both tmpfs spellings, a glob-metacharacter mount target excluding only its
  literal tree, and a tar failure after the 200 response aborting the transfer
  instead of appearing as a complete archive.
- Container rename (`POST /containers/{id}/rename`) updates name lookup without
  changing the Docker container ID, rejects a name already used by another
  owned container, validates DNS-label names, and publishes a `rename` event.
  Unit-tested; the main `e2e/run.sh` lifecycle also exercises it.
- Container listing (`GET /containers/json`) returns the newest-created
  container first, like Docker, and supports `all`, `limit`, and the `name`
  (regular expression matching the name with or without its leading slash),
  `id`, `label`, `status` (implies `all`), `health`, `exited`, `ancestor`,
  `network`, `volume`, `publish`, `expose`, and `is-task` filters.
  `since`/`before` resolve an exact ID, ID prefix, or name and act as exclusive
  bounds in the sorted list; a positive `limit` includes stopped containers
  like Docker's `--last`. Unknown filter keys and malformed status, health,
  exit-code, port, or boolean values return 400. `ancestor` matches the
  recorded container image ID directly; dink does not retain a local image
  parent graph, so an ancestor reached only through a derived image does not
  match. Unit-tested, with a checked-in `e2e/ps-filters.sh` scenario for the
  live CLI paths.
- Container top (`GET /containers/{id}/top`) runs `ps -ef`, or the bounded
  `ps_args` query value, in the owned running Pod's workload container and
  returns Docker-shaped `Titles`/`Processes` arrays. It requires the image to
  provide `ps`; missing commands and output over 1 MiB are reported explicitly.
  The row-shape fix (pad every row to `len(Titles)`, keep command plus arguments
  in the final cell, and filter the probe `ps`) is unit-tested. The checked-in
  `e2e/run.sh` lifecycle is live-verified for both the CLI `docker top` output
  and the raw `GET /top?ps_args=-ef` response, which must return
  `Titles`/`Processes` with the same number of string cells per row.
- Private-registry pull with registry credentials kept in a namespaced
  Kubernetes Secret (never a ConfigMap). Anonymous public pull is live-verified;
  this credentialed path is unit-tested only.
- Image list/inspect/history/tag/delete/prune and `RepoDigests` using the
  manifest digest (the config digest remains the Docker image ID). Pull/create/
  inspect short-name canonicalization and tag-scoped delete are live-verified.
  Inspect reports `RootFS.Layers` from the OCI config's `rootfs.diff_ids`, and
  history walks the OCI history newest-first with per-layer manifest sizes,
  `empty_layer` handling, the image ID/tags on the newest entry, and platform
  selection. The RootFS/history mapping is unit-tested but its `docker image
  inspect`/`docker history` CLI output has not yet been re-verified live.
  Tag removal is scoped to the exact canonical tag: other tags, the Docker
  image ID, and the backing record remain, and the record is removed only with
  the last tag (or an explicit ID/digest request). ID deletion with multiple
  repository tags requires `force`, matching Docker's conflict rule;
  unit-tested.
- `POST /images/{name}/push` re-reads the recorded immutable manifest digest
  and pushes it to the repository/tag selected by the path plus Docker CLI's
  `tag` query parameter. It accepts nested repository paths and registry ports,
  streams Docker-style progress/errors, and uses `X-Registry-Auth` only for the
  push request; it never persists destination credentials. Live-verified by the
  supervisor against a disposable registry, including a nested non-latest tag,
  the returned digest, cross-scope absence before pull, pull/run with the same
  image ID, and preservation of the source tag after destination removal.
- `GET /distribution/{name}/json` resolves a repository/tag directly against
  the registry on every call and returns the descriptor media type, immutable
  digest, and size together with the platforms recorded by the registry. A
  multi-platform index contributes every child descriptor with its OS,
  architecture, variant, OS version, and OS features; a single manifest
  contributes the platform recorded in its image configuration. Named
  references never fall back to local tag records, so a locally shadowed or
  unpulled tag still reports the registry state. A request naming a full or
  abbreviated Docker image ID uses that record's immutable manifest digest.
  `X-Registry-Auth` is honored when present and malformed values are ignored
  for Docker compatibility, and the same explicit plaintext-registry policy as
  the other registry paths applies. Unit-tested with a multi-platform index, a
  locally shadowed tag, full/short image IDs, authenticated and anonymous
  registries, malformed auth, plain-HTTP refusal, and error mapping. The
  checked-in `e2e/distribution.sh` scenario covers registry-direct tag
  resolution, image-ID resolution, malformed auth, and an unknown tag.
- `POST /images/load` accepts both Docker-save archives (manifest.json)
  and OCI image-layout archives (index.json + oci-layout), parses them without
  extracting members, rejects unsafe paths/links/unsupported tar members,
  enforces a body-size limit, pushes to a configured scoped repository,
  verifies the referenced descriptor and registry manifest digest, and
  persists tags separately from the immutable runtime digest. It preserves the
  OCI config digest as the Docker image ID while RepoDigests and runtime
  references use the source manifest/index digest. Repository prefixes hash the
  namespace, owned root ConfigMap UID, and scope, so two namespaces and
  recreated instances cannot share a prefix
  (unit-tested). Repeated loads with one tag move the tag to the newest image
  while preserving the older image by ID. Live load/run and same-tag
  replacement are verified, and a genuine crane OCI-layout archive with no
  manifest.json loaded with the expected config ID and source manifest digest
  and ran with --pull=never. Repository-prefix isolation across namespaces and
  recreated instances remains unit-tested only.
- `POST /images/create?fromSrc=-` implements local `docker import`: the
  supplied root filesystem tar is spooled and validated without extracting any
  member, built as one OCI layer, and pushed through the configured registry
  handoff. Identity, gzip, bzip2, xz, and zstd inputs are accepted; bzip2 and xz
  are decoded into a bounded identity-tar staging file before validation so the
  decoded size is limited as well as the wire size. URL sources, unsafe paths,
  and unsupported `--change` instructions are rejected explicitly. The
  supported changes are CMD, ENTRYPOINT, ENV, LABEL, EXPOSE, USER, WORKDIR,
  VOLUME, STOPSIGNAL, and MAINTAINER; an empty repository creates an untagged
  image. Unit-tested only; it requires `--registry-push` and has no checked-in
  live scenario yet.
- `POST /commit` creates an image from a running owned container. The rootfs
  archive uses the same bounded, mount-excluding export stream as
  `GET /containers/{id}/export` (including omission of kubelet-generated
  `/etc/hosts`, `/etc/hostname`, and `/etc/resolv.conf`), is fed directly into
  the registry-backed image importer, and never reads the daemon or node
  filesystem. Container configuration is seeded from image defaults and the
  stored container config; `repo`/`tag`, `comment`, `author`, repeated
  `changes`, and an optional body config are honored; image inspect exposes the
  OCI top-level author for commit, pull, and build records. Committing a stopped
  container returns 501 because dink does not retain a stopped Pod filesystem.
  The container image must provide `tar`.
  Requires `--registry-push`. A k3s live probe verified that `--no-pause`
  commit retains the author and a `sha256:` config ID, that `--pull=never`
  runs the committed rootfs, and that `docker image save` omits named-volume,
  tmpfs, and kubelet-generated `/etc` files while keeping the rootfs sentinel.
  The same probe verified that a raw commit of a stopped container returns
  HTTP 501. These checks are now checked in as `e2e/commit.sh`.
- Push authentication from an explicitly configured static Docker config file,
  with no ambient Docker config or credential-helper execution. Non-loopback
  pushes require authentication; anonymous push is accepted only for loopback
  test registries. A runtime pull Secret can be named for kubelet; for loaded
  images dink records only the Secret name and never reads its contents. For a
  managed BuildKit handoff, dink reads the same operator Secret (or the
  explicitly configured static auth file when no Secret is set) in memory to
  verify the scoped build tag and fetch the image configuration through the
  runtime-visible registry. It never mounts the Secret into the builder, stores
  it in a ConfigMap or image record, or logs it. A build-only deployment may set
  the runtime Secret or runtime auth file without `--registry-push`; the
  general `/images/load` and `/images/import` backends remain disabled because
  no push repository is configured. Unit-tested.
- Stop/kill/restart with graceful period handling, `wait` conditions
  `not-running`, `next-exit`, and `removed`, and container prune. `kill`
  accepts every standard Linux signal name (`TERM`, `SIGTERM`) or number.
  SIGKILL keeps the synchronous stop path and its exit-code handling; other
  signals are delivered to PID 1 by executing `kill -<number> 1` in the owned
  workload container, so the image must provide a `kill` executable and the
  process must be able to signal its init PID (normally the same user). Missing
  `kill` is reported explicitly instead of silently doing nothing. Unit-tested.
- `docker run --rm` auto-removal runs the same removal path as `DELETE`: it
  deletes the owned Pod by UID, closes port publishers, reconciles DNS and exec
  records, removes mount Secrets, and deletes the record. A start-generation
  guard prevents a stale watcher from deleting a restarted container, and
  startup reconciliation resumes watchers after a daemon restart (cleaning up
  records whose Pod is already gone). The final exit status is retained before
  record deletion so a concurrent wait cannot observe a zero exit. Compose
  `run -T --rm` and the direct `docker run --rm` path both return the real
  nonzero exit status after the removed-wait generation fix; the latest
  checked-in E2E rerun passed the direct exit-23 assertion. Unit-tested and
  live-verified: a named PVC retained content
  across containers and was physically removed after `--rm` plus `docker
  volume rm`. This is what frees a PVC held by a short-lived `--rm` Pod.
- Ownership checks on every Kubernetes get/list/create/update/delete and on
  streaming/port-forward calls (expected Pod UID plus instance scope).
- Root-generation liveness: every mutating HTTP route re-reads the cached root
  ConfigMap under the daemon mutation lock and refuses with 409 if it was
  removed, is terminating, has a different UID, or no longer matches the
  scope. Archive upload and BuildKit image registration perform the same check
  outside the global lock. A running daemon therefore cannot create new
  ownerReferences against a deleted instance; restart it to provision a new
  root generation. Unit-tested and live-verified on k3s by an equivalent
  ad-hoc probe: foreground deletion removes the owned records, the old daemon
  returns 409 both while the root is missing and after the same name is
  recreated with a new UID, and a sibling scope in the same namespace stays
  writable. Read-only routes such as `docker info` keep working while mutations
  fail. `e2e/root-generation.sh` automates these assertions but has not itself
  been re-run against this exact commit. A separate live restart of the daemon
  adopted the new root UID and both volume and network creation succeeded. A
  narrow race remains between the
  check and an object create; Kubernetes foreground garbage collection removes
  such a new dependent.
- Cross-instance ownership isolation between two dink scopes in one namespace,
  including distinct IDs for identical names and cross-scope traffic denial
  (unit tests and live-verified).
- Ephemeral published ports: empty `HostPort` requests bind port 0 atomically,
  the effective allocation is persisted separately from the user request,
  reused across stop/start, rolled back on partial failure, and reported per
  target key (unit tests plus a live E2E).
- BuildKit gateway image resolution and cache policy: locally known tags are
  rewritten to builder-visible immutable digests for `ResolveImageConfig`;
  cache imports allow registry refs only, and cache exports are limited to
  inline or the scoped build repository (unit-tested).
- Compose `network_mode: service:<name>`/`container:<id>` for members created
  before the owner starts: one owner Pod with a static BusyBox shim, read-only
  staged tools, writable per-member gate state, and one gated container per
  member. The shim explicitly invokes the bundled BusyBox for `sleep`/`rm`, so
  scratch and non-static joiner images do not need shell utilities. A member
  reports Running only after its own `<base>.ready` acknowledgement; lifecycle
  operations bind to the current owner Pod UID, and stopping/removing one peer
  does not delete the owner Pod. Container logs resolve the owned retained Pod
  and exact member container without requiring the member to still be Running,
  so a naturally exited peer remains readable while the owner Pod exists.
  Unit-tested and exercised by the checked-in E2E; the supervisor live-verified
  owner-only start, peer start, same-Pod loopback logs/exec, peer stop, and a
  peer natural exit at code 23 with `wait`/inspect reporting that exit, plus
  the post-fix logs regression.
- Compose scale and DNS membership: one A record per live replica, exact
  address-set resync on scale-down, and HTTP from every replica (unit-tested
  and live-verified).
- Two Compose projects with identical aliases on one daemon, alias reuse across
  projects, multi-network DNS peers, and removal/resync behavior (unit tests;
  live-verified by the supervisor).
- Attach/auto-remove completion handoff: an accepted attach holds a lease and
  `--rm` auto-remove waits for it (bounded to 10s) before deleting the backing
  Pod, so the log stream can flush. Waiting attaches abort promptly when their
  container record is removed, and live log streams are canceled when the
  exact backing Pod UID disappears. An attach that races `docker start -a` or
  `restart -a` against a stopped record keeps waiting for the replacement Pod
  instead of failing. Unit-tested.

## Known limitations and missing behaviors

- Legacy build transport: `POST /build` always returns 501. `/grpc` and
  `/session` return 501 unless dink has both an opt-in managed rootless
  builder (`--buildkit-image`) and a registry handoff (`--buildkit-push` or
  `--registry-push` plus `--buildkit-runtime` or `--registry-runtime`). An
  endpoint-only external backend has no dink-verified ownership/readiness
  anchor, so it is refused on both routes. dink never starts a privileged
  builder as a fallback. Buildx's `docker` driver probes `/grpc` and, on any
  non-101 (including the required 501), tries its client-side
  `docker-container` driver; dink rejects that privileged container with an
  explicit error, stores no record, and schedules no Pod, and the build E2E
  asserts no `buildx_buildkit_*` container appears. Solve
  translation accepts the Docker driver's `moby` exporter and the standard
  `image` exporter (or a zero-exporter internal Solve); explicit user pushes,
  other or multiple exporters, digest-pinned outputs, and entitlement
  overrides are rejected. Control/Solve and LLBBridge are proxied only to the
  UID-verified managed backend; containerd Content is read-only
  (`Info`/`Read`) so provenance can be fetched without exposing content
  mutation or a node containerd socket.
- The managed builder's plain-HTTP registry override is keyed by the full
  builder-visible authority (`host:port`), so a registry on a non-default port
  is not silently spoken to over TLS. Registry egress defaults to an `ipBlock`
  for the resolved host; because some CNIs do not match Pod-to-Pod traffic that
  way, an operator can supply `--buildkit-registry-namespace` and
  `--buildkit-registry-pod-selector key=value[,key=value]`. dink then adds a
  namespace/Pod selector peer and fails closed if it matches no Pod, rather
  than publishing a policy that blocks every push.
- Managed builder admission: the default profile is non-root UID/GID 1000
  with no token, `hostPath`, host namespaces, or privileged container, and a
  `RuntimeDefault` seccomp/AppArmor profile. The supervisor confirmed that a
  k3s PodSecurity `baseline` namespace rejects the test-required Unconfined
  profile with the Pod create `Forbidden` surfaced verbatim and creates no
  Pod. An opt-in `--buildkit-allow-setuid-helper` clears `no_new_privs` and
  adds only `SETUID`/`SETGID` for runtimes whose rootless setup needs setuid
  `newuidmap`/`newgidmap`; it is never a silent fallback, the validator fails
  closed without it, rejects extra capabilities, and never relaxes
  init/ephemeral containers. The managed positive path is live-verified on k3s
  with this option and the operator-scoped test seccomp/AppArmor profiles.
- `--buildkit-push-secret` reads an operator-created `dockerconfigjson` Secret
  in memory and uses it only as a `/session` auth fallback for the exact
  builder-visible registry authority. Buildx client credentials are queried
  first and take precedence; the client's own session credentials are
  forwarded unmodified, and the operator credential only answers a missing
  credential for that exact authority. It is never written back into the
  session. Basic and identity-token auth use the `Credentials` path, and a
  static registry token gets a scoped temporary signing authority generated in
  memory. The Secret is never mounted into the builder Pod, copied into a
  ConfigMap or record, logged, or placed in session metadata, and client tokens
  are neither injected nor persisted. Authenticated managed builds are
  live-verified on k3s with only `--buildkit-push`/`--buildkit-runtime` (no
  general `--registry-push`) and real operator `--buildkit-push-secret` plus
  `--registry-runtime-secret` Secrets: Buildx ran with an empty
  `DOCKER_CONFIG`, the disposable private registry rejected an unauthenticated
  `/v2/` control with 401, and build, image inspect, Compose run,
  `docker run --pull=never`, a same-tag rebuild that retained the previous
  image ID, and a Compose rerun all passed. The fixture used synthetic Basic
  auth and was disposable; the fallback credential is operator-supplied, never
  the client's session credential.
- Many official Docker Engine API families remain unimplemented and return
  501 unless noted: `checkpoint`, registry `search`, Swarm mutations, plugin
  mutations, volume drivers, and the legacy `POST /build` route.
  `POST /auth` validates supplied credentials against an explicitly
  configured registry host (the push, runtime, or BuildKit endpoint) with a
  real registry `/v2/` handshake. It never stores them; malformed bodies,
  unconfigured hosts, and flows without a basic username/password (such as
  anonymous or token-only logins) return 400, so `docker login` is honest
  rather than a blanket success. `GET /system/df` emits the API v1.53 usage
  shape (`ImageUsage`, `ContainerUsage`, `VolumeUsage`, `BuildCacheUsage`)
  and honors the repeatable `type` filter (also accepted as `type[]`, the
  spelling the generated API docs use for array parameters) and the
  `verbose` item listing.
  Because dink caches no local image or writable container layers, those
  sizes are reported as zero; volume bytes use Docker's unknown-size sentinel
  (`UsageData.Size=-1`) and a reference count, and `BuildCacheUsage` is always
  empty because builds run on the managed rootless BuildKit builder. `docker info` reports
  `Swarm.LocalNodeState=inactive`; Swarm object reads (`/swarm`, `/services`,
  `/nodes`, `/tasks`) return Docker's standard 503 not-a-manager response.
  `GET /plugins` returns the empty installed set and plugin inspect returns
  404; installing, enabling, disabling, or removing plugins is unsupported.
  `GET /images/get` emits a hybrid Docker-save archive containing both
  `manifest.json` for Docker clients and an OCI image layout with
  `oci-layout`, `index.json`, and content-addressed blobs. It requires a
  recorded immutable registry digest; multi-platform export beyond the
  selected immutable image is not implemented.
- `docker create` from a local image that was never pulled or loaded through
  dink is not supported. Images must come from a registry pull or a configured
  `/images/load` registry handoff.
- `docker import` requires the configured registry handoff. It accepts a local
  archive on stdin in identity, gzip, bzip2, xz, or zstd form and rejects URL
  sources, unsafe tar members, and Dockerfile `--change` instructions outside
  CMD, ENTRYPOINT, ENV, LABEL, EXPOSE, USER, WORKDIR, VOLUME, STOPSIGNAL, and
  MAINTAINER. Importing an untagged archive, compressed inputs, and the full
  change set are unit-tested, not live-verified.
- `/images/load` accepts Docker-save (manifest.json) and OCI image-layout
  (index.json) archives. Registry push authentication uses a static
  operator-provided Docker config file; private-registry push authentication has
  not been live-verified, and no credential-helper or token-service flow is
  supported. The registry client selects HTTP automatically for loopback and
  RFC1918 addresses, so dink rejects those configured push/runtime registries
  unless the test-only `--registry-allow-http` flag is set; with that explicit
  opt-in it also permits plain HTTP for another configured test host. Pull
  references outside the configured registries stay HTTPS-only, and there is no
  custom CA option yet.
- Host paths are never mounted as `hostPath`. Read-only absolute bind
  sources are accepted only below an explicit, repeatable
  `--bind-source-root`. dink pins the authorized directory handle at startup,
  rejects symlink path components, snapshots regular files into a Pod-scoped
  Kubernetes Secret, and projects the result read-only. Secret contents are not
  written to ConfigMaps. The default snapshot limit is 512 KiB and 4096 files
  per mount (`--bind-source-max-bytes`); Kubernetes Secret size limits apply.
  This is snapshot semantics, not a live directory mount: host changes after
  container start are not observed.
- Plain writable, bidirectional, and live host binds are rejected. Live
  read/write semantics require an explicit operator mapping,
  `--bind-pvc-mapping ROOT=PVC:SUBPATH`. The operator must ensure `ROOT` is
  the daemon-mounted instance of that pre-existing PVC and that untrusted
  daemon-side users cannot modify it. dink pins the PVC UID at startup,
  rechecks it before materialization, rejects replacement/deletion and unsafe
  sources, and never creates, mutates, adopts, or deletes the PVC. A read-only
  bind below a mapping is projected as the same live PVC `subPath` with
  read-only mount and claim flags; only sources outside every mapping remain
  snapshots. The direct mapping is live-verified in both directions and
  `e2e/writable-pvc.sh` and the Compose wrapper `e2e/writable-compose.sh` both
  passed live. Read-only mapped precedence was fixed from review, covered by
  unit tests for both `Binds` and `Mounts`, and then verified live by the
  supervisor: edits stayed visible, writes failed, inspect reported `ro`/false,
  and the PVC was unchanged.
- Compose configs and secrets arrive as file-backed read-only binds. Because
  the Engine API payload has no reliable config-vs-secret discriminator, dink
  protects both by snapshotting them as Kubernetes Secrets. The daemon must be
  able to read the source paths; a remotely running daemon cannot read a local
  Compose project path unless the same directory is available to it and
  authorized.
- Host networking, host PID/IPC namespaces, privileged containers, added
  capabilities beyond `NET_BIND_SERVICE`, host devices, and service-account
  token injection are rejected or not offered.
- Published ports accept a concrete IPv4 host address (including `0.0.0.0`)
  or an empty `HostPort` for an atomic ephemeral allocation. The requested
  `HostConfig.PortBindings` is left unchanged; the effective allocation is
  persisted separately under `NetworkSettings.Ports` and reused on restart.
  `PublishAllPorts` is rejected; each exposed port must be requested
  explicitly. Each mapping is a daemon-owned listener plus Kubernetes
  port-forward; NodePort/LoadBalancer Services are not used. The TCP proxy
  preserves half-close (a client `CloseWrite` does not truncate the upstream
  response) and closes both directions on cancellation.
- Shared `network_mode` is limited to members predeclared before the owner Pod
  starts. Kubernetes regular-container membership is immutable, so a dynamic
  `container:<id>`/`service:<name>` join to a live owner Pod returns 409 rather
  than creating an independent Pod or silently using an ordinary network.
  Deleting the owner Pod ends the whole group; peer records remain independent
  for inspect/logs/exec/remove, but peers cannot outlive the owner's Pod
  generation. Restarting a peer requires the current owner Pod UID. This is not
  Docker's independent-container lifecycle model. On `docker stop` (and for a
  shared member stop) dink captures a bounded, timestamped tail (up to 2000
  lines / 256 KiB) into the container record before deleting the Pod, and
  `docker logs --tail/--since/--until/--timestamps` is served from that tail
  after the Pod is gone. The capture is best-effort; timestamped output and
  `--tail`/`--follow` with the Docker CLI's fractional `--since` bound were
  live-verified after Pod deletion. `--until` is filtered from the stored
  timestamps but remains unit-tested only. Lines emitted during termination
  after the capture runs, or a Pod lost to eviction/OOM before any capture, are
  not recovered.
- `pause`/`unpause` are explicit about the missing cgroup freezer. dink runs
  unprivileged and does not inject a workload supervisor, so the workload is
  normally PID 1 of its container PID namespace. Linux ignores `SIGSTOP` sent
  to the namespace init from a process in the same PID namespace. dink detects
  that condition, resumes every process it had already stopped, and returns
  501 explaining that Docker-compatible pause needs a cgroup freezer or a
  workload supervisor. It never records a paused container while the init
  keeps running; a missing `sh` or `kill` returns 400 before any state is
  recorded. Signalling is not fire-and-forget: a bounded verification pass
  re-reads each visible process state and only reports success once the
  snapshot is stopped (`T`/`t`/`Z`) or resumed. Processes that disappear
  between enumeration and signalling are tolerated, but a surviving process
  that could not be signalled or did not reach the requested state is reported
  as a failure, and a failed pause is rolled back. For a runtime where the
  namespace init is stoppable (or was already stopped), the successful path
  records the paused state: inspect reports `Status: "paused"` with
  `Running: true` and `Paused: true`, the list endpoint reports
  `State: "paused"` with the Docker-style `Status: "Paused"` (other states use
  `Up ...`/`Exited (...)` summaries), and exec create and start both return 409
  so a pre-existing exec instance cannot start during the freeze. That success
  shape and exec rejection are unit-tested; the live E2E asserts the 501 and
  rollback behavior for an ordinary PID-1 workload. Members of a grouped
  (shared network) container are rejected with 501 because their gate process
  tracks member exit.
- In-place `POST /containers/{id}/update` supports only CPU and memory. A
  non-zero `NanoCpus` must be an exact multiple of 1 milli-CPU (Kubernetes CPU
  precision), and `Memory` is a byte count. Supported values are applied as
  both requests and limits so the Pod QoS class does not change; the handler
  also rejects a resize that would change QoS (409) before writing. Recognized
  but unsupported mutable Resources fields and `RestartPolicy` are rejected
  atomically with 501 naming every field, and invalid values return 400.
  Running containers use the Kubernetes `pods/resize` subresource (verb
  `update`) without deleting or recreating the Pod; the Pod UID and container
  ID stay unchanged. For a shared-network container, only that member's
  container resources change; the Pod QoS class, owner workload and gate
  helper remain untouched. A stopped container has no Pod, so the update persists only
  `HostConfig` and the next start creates a Pod with those resources. The
  kubelet may defer a memory limit decrease while usage is above the new
  limit; inspect reports the desired `HostConfig`, while Pod
  `PodResizePending`/`PodResizeInProgress` conditions report actual progress.
  The daemon Role needs `update` on `pods/resize` only for this route.
- `docker create` applies only `HostConfig.NanoCpus` and `HostConfig.Memory`.
  Every other recognized Docker resource knob is rejected atomically with 501
  naming each field instead of being silently ignored: `CpuShares`,
  `CpuQuota`, `CpuPeriod`, `CpuRealtimePeriod`, `CpuRealtimeRuntime`,
  `CpuCount`, `CpuPercent`, `CpusetCpus`, `CpusetMems`, `CgroupParent`,
  `MemoryReservation`, `MemorySwap`, `MemorySwappiness` other than Docker's
  unset sentinel `-1`, `KernelMemory`, `KernelMemoryTCP`, a positive
  `PidsLimit`, `BlkioWeight`, `BlkioWeightDevice`, the four
  `BlkioDevice{Read,Write}{Bps,IOps}` rates, and
  `IOMaximumIOps`/`IOMaximumBandwidth`. Zero, empty, and omitted values remain
  accepted. Docker CLI always sends `PidsLimit=&0`, `MemorySwap=0`, and
  `MemorySwappiness=&-1`; zero or negative `PidsLimit` means unlimited and
  `-1` swappiness means unset. This keeps Compose and CLI resource
  configuration honest without claiming to enforce a cgroup or host-level
  limit that Kubernetes cannot represent through dink's Pod model.
- `docker checkpoint`, Swarm operations, plugin lifecycle operations, and
  volume drivers are not implemented.
  Listing/inspecting the (always empty) plugin set and inactive Swarm reads are
  supported as described above.
- Container archive/copy and `docker export` (`GET /containers/{id}/export`)
  are running-container-only and require a `tar` executable in the container
  image. Export streams `tar -C / -cf - .` through the owned Pod and returns an
  explicit 500 when the image has no `tar`; it never reads the daemon or node
  filesystem. Stop deletes the backing Pod, so `docker cp` or `docker export`
  from a stopped container has no retained filesystem and fails explicitly.
  Upload rejects symlinks and hardlinks. `noOverwriteDirNonDir` is enforced by
  an in-container pre-extraction type check, and `copyUIDGID` resolves the
  container's effective user (config or image default) and rewrites tar
  ownership. Preflight and ownership lookup run through `/bin/sh`; images
  without it fail explicitly with 501. A live k3s API probe verified the
  file-over-directory rejection and preservation of the existing directory,
  plus `copyUIDGID` for explicit root (`0:0`) converting archive ownership
  `1234:2345` to `0:0`. Non-root and name-based ownership resolution remain
  unit-tested only.
- `GET /containers/{id}/changes` (`docker diff`) is implemented for running
  containers without a runtime-specific writable-layer API. dink reconstructs
  the base filesystem from the image's immutable registry manifest digest
  (layer tars plus AUFS whiteouts) and compares it with metadata streamed from
  the owned Pod using the same exclusions as `docker export`. Named-volume,
  tmpfs, pseudo-filesystem, dink gate, and kubelet-generated `/etc` mount
  contents stay hidden, and untouched base files are not reported as modified.
  An image without an immutable registry digest returns 501; a registry read
  failure returns 502. Stop deletes the Pod and its writable rootfs, so a
  stopped container returns 409 instead of a fabricated diff. The comparison
  never reads the daemon or node filesystem. Because the live stream is a
  standard tar and file contents are never read, capability/xattr-only changes
  are not compared; Docker also ignores content, so size/mtime-preserving edits
  are likewise not reported.
- Kubernetes attach/log streams do not preserve stdout/stderr separation when
  the attach-before-start path falls back to logs; combined output is emitted
  on the stdout stream. TTY streams are raw and non-TTY exec streams are
  multiplexed.
- The attach-before-start log replay reads from the start of the container log.
  An attach to an already-running container uses Kubernetes attach.
- The WebSocket attach endpoint carries raw binary WebSocket messages, not the
  Docker multiplexed stream framing used by the hijacked attach endpoint. It is
  intended for clients using Docker's `attach/ws` API; `docker attach` itself
  uses the hijacked endpoint.
- DNS for unknown names under the scoped private domain (`*.dink.local`) is not
  forwarded, but CoreDNS `hosts` has no SOA, so the response is SERVFAIL rather
  than NXDOMAIN for names not present in the zone. `cluster.local` is explicitly
  denied with NXDOMAIN. Known aliases resolve normally.
- A multi-network container gets one scoped resolver for its canonical network
  set; it cannot union ordered resolvers from unrelated zones because NXDOMAIN
  from the first resolver is final. Alias visibility is the intersection of the
  zones represented by the shared network set. Workload Pod DNS search lists
  contain only the dink private domain, not Kubernetes `svc`/cluster suffixes.
  `--cluster-domain` must name the cluster's actual DNS domain; that domain is
  denied by the scoped resolver rather than forwarded. Dynamic joins to an
  existing shared network namespace after Pod start are not supported.
- A Compose service alias is a DNS record set, not a load balancer: dink
  publishes one A record per live replica and relies on client retry/selection.
  Scale-down and container removal resync all intersecting zones.
- NetworkPolicy isolation assumes a CNI that enforces NetworkPolicy. Without
  trusted Pod/Service CIDRs, external egress is closed; this is a fail-closed
  policy, not a promise that arbitrary outbound connectivity works.
- There is no daemon-level TLS, authorization, or user model. The socket is
  created mode 0700 by default; loopback TCP is the only alternative. Treat the
  daemon as a privileged local API.
- `docker compose down` cannot remove objects created by a different dink
  scope; cross-instance operations return not-found/conflict by design.
