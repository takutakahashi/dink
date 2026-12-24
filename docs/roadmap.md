# Roadmap and security boundary

## Same-namespace trust assumption

dink relies on a trusted Kubernetes namespace and trusted namespace writers for
its isolation claims. The live isolation tests prove that an ordinary unrelated
workload and a separate non-adversarial dink instance cannot reach dink Pods or
resolve dink-private aliases. They do not prove tenancy against an adversarial
Kubernetes API writer.

Kubernetes NetworkPolicies are additive. A writer that can create or modify
Policies can add an allow rule, and dink cannot subtract it. Such a writer can
also forge the `dink.io/*` labels and owner references that dink uses for
ownership checks, or create other objects that affect the namespace. dink's
per-object ownership checks prevent it from adopting or mutating foreign
objects; they cannot protect the namespace from a writer with broader
Kubernetes permissions.

For strong same-namespace tenancy, an operator would need admin-managed RBAC and
admission controls that:

- reserve and protect dink-managed labels, annotations, owner references, and
  generated object names;
- prevent non-dink writers from adding allow rules that broaden access to dink
  Pods;
- constrain which identities may create Policy, Pod, Service, and Secret
  objects in the dink namespace;
- validate the complete policy set, not only the Policies dink emits; and
- be tested adversarially in an isolated cluster.

This is not implemented. Do not install cluster-wide policy or weaken a shared
cluster to compensate; use a dedicated namespace and, where tenancy matters, a
dedicated cluster.

## Instance root deletion

Deleting the root ConfigMap while a daemon is running is a lifecycle boundary,
not a supported online reset. Mutating requests fail closed with 409 until the
daemon is restarted, because the cached root UID is the ownership anchor for
every generated object. Restarting after cleanup creates or adopts the new root
generation. Stop the daemon first for predictable teardown. The pre-mutation
check leaves a narrow race with object creation; foreground deletion causes
Kubernetes to garbage-collect a dependent created in that window.

This refusal path is live-verified on k3s by an equivalent ad-hoc probe: a live
volume create succeeds, foreground deletion of the root removes the owned
records, the old daemon returns 409 while the root is missing and again after
the same name/metadata is recreated with a new UID, and a sibling scope in the
same namespace stays writable, while read-only routes such as `docker info`
continue to answer. A separate live restart adopted the new UID and both volume
and network creation succeeded again. That scenario is destructive by design;
restart the affected daemon afterwards so it adopts the recreated generation.
`e2e/root-generation.sh` automates these assertions but has not itself been
re-run against this exact commit.

## Compatibility backlog

The following Docker Engine API families remain incomplete or unsupported:

- Container diff and in-place update. `pause`/`unpause` remain partial: dink
  signals and verifies the visible processes, but a plain Kubernetes container
  runs its workload as PID 1 and an in-namespace `SIGSTOP` cannot stop the
  namespace init. dink resumes anything it already stopped and returns 501
  instead of reporting a partial freeze. Genuine Docker pause semantics need a
  cgroup freezer or an injected workload supervisor; the paused inspect/list
  shape and exec 409 rejection are unit-tested for that future runtime.
  Streaming stats is implemented through the optional configured Kubernetes
  metrics source and live-verified; `POST /commit` is implemented and
  live-verified for running containers with the registry image handoff,
  including mount and kubelet-generated-file exclusions, but cannot commit a
  stopped container because no filesystem is retained.
- Container archive/copy and `GET /containers/{id}/export` support running
  containers only and require `tar` in the container image. Export streams a
  `tar -C / -cf - .` archive from the owned Pod and returns an explicit 500 if
  the image has no `tar`; if the tar process fails after the 200 response has
  started, the connection is aborted so a truncated stream does not look like
  a complete archive. Named-volume and tmpfs mounts are excluded, including
  literal glob-metacharacter targets, while a similarly named rootfs tree
  remains. Stop deletes the backing Pod, so there is no retained stopped
  filesystem to copy or export. Upload rejects symlinks and hardlinks. The
  Docker `noOverwriteDirNonDir` flag and explicit-root `copyUIDGID` path are
  live-verified on k3s, as are the raw archive `HEAD`/`GET` response shape and
  the stopped-container `409`; non-root and name-based ownership resolution
  remain unit-tested only.
- Registry search and distribution metadata. Docker-save image export
  (`GET /images/get`) and `POST /images/{name}/push` are implemented for images
  with a recorded immutable digest; nested-repository push was live-verified on
  k3s. `GET /distribution/{name}/json` resolves named repository/tags directly
  against the registry and reports every platform in an index or the platform
  recorded in a single manifest; it is unit-tested and has a checked-in live
  scenario, while registry search itself is still missing.
- `docker import` accepts a local filesystem archive on stdin in identity,
  gzip, bzip2, xz, or zstd form and requires the configured registry handoff.
  Bzip2 and xz are decoded into a bounded identity-tar staging file before
  validation and upload. URL import and Dockerfile `--change` instructions
  outside the implemented set are rejected explicitly rather than partially
  applied.
- Legacy `POST /build` and the legacy HTTP `/session` build path; modern
  Compose/Buildx `/grpc` requires the opt-in managed rootless BuildKit builder
  (`--buildkit-image` plus the push/runtime handoff). An explicitly configured
  external endpoint alone is refused with 501 rather than trusted.
- Swarm operations, plugin lifecycle operations, checkpoint, and volume
  drivers. Inactive Swarm object reads return 503 and the plugin list is empty;
  there is no Swarm or plugin backend.
- Writable bidirectional host binds without an operator-mapped shared PVC;
  ordinary host binds remain snapshot or read-only semantics as documented.
- Dynamic joins to an already-created shared `network_mode` Pod; all members
  must be declared before the owner starts.
- Container logs after the backing Kubernetes Pod has been deleted are served
  best-effort from a bounded (2000-line / 256 KiB) timestamped tail captured on
  `docker stop`. The Docker CLI `--since`, `--tail`, and `--follow` paths for
  that retained log are live-verified. Post-capture termination output, and
  Pods lost to eviction/OOM without a capture, are not recoverable.
