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

## Removed from remaining scope

The following work is deliberately excluded from the remaining Kubernetes
engine scope. Existing behavior is preserved, and these are not gaps to close
in this effort:

- `pause`/`unpause`. The existing explicit 501 and process-rollback behavior
  for an ordinary PID-1 workload stays as documented. Genuine Docker pause
  would require a cgroup freezer or an injected workload supervisor.
- Swarm operations. Inactive Swarm reads stay at Docker's standard 503; there
  is no Swarm backend.
- Plugin lifecycle operations. The plugin list stays empty and plugin
  mutations stay explicit 501s; there is no plugin backend.
- Docker logs `--since`. The existing retained-log filtering (`--since`,
  `--tail`, `--follow`, and `--until` where documented) stays unchanged. No
  additional `--since` or log-window behavior is planned here.

## Compatibility backlog

The following Docker Engine API families remain incomplete or unsupported:

- In-place CPU/memory update is implemented for the supported subset only.
  `POST /containers/{id}/update` accepts `NanoCpus` at exact milli-CPU
  precision and `Memory` in bytes, applies both as requests and limits, and
  preserves the Pod QoS class. Any other mutable Resources field or
  RestartPolicy value is rejected atomically with 501 naming the field(s);
  invalid values return 400 and a QoS-changing resize returns 409 before a
  write. Running containers use the Kubernetes `pods/resize` subresource
  without deleting or recreating the Pod. A stopped container has no Pod, so
  the update persists `HostConfig` only and the next start creates a Pod with
  those resources. Kubelet may defer a memory limit decrease while usage is
  above the target; the requested spec remains recorded and the Pod resize
  conditions report the actual progress.
  The same honesty applies at create: only `NanoCpus` and `Memory` are applied,
  and every other recognized resource field is rejected atomically with 501
  naming all fields rather than being silently ignored, including the CFS,
  cpuset, cgroup-parent, swappiness, kernel-memory, blkio-device, and
  Windows-only count/percent/IO fields. Zero, empty, and omitted values remain
  accepted, including Docker CLI's `PidsLimit=&0`, `MemorySwap=0`, and
  `MemorySwappiness=&-1` defaults.
- `docker diff` (`GET /containers/{id}/changes`) is implemented for running
  containers without a runtime-specific writable-layer API. dink reconstructs
  the base tree from the image's immutable registry manifest digest and
  compares it with metadata streamed from the owned Pod using the same
  exclusions as `docker export`, so named-volume, tmpfs, pseudo-filesystem,
  dink gate, and kubelet-generated `/etc` contents stay hidden. An image
  without an immutable digest returns 501 and a registry read failure returns
  502. A stopped container returns 409 because stop deletes the Pod and its
  writable rootfs; `docker cp`, `docker export`, and `docker commit` share that
  stopped-filesystem limitation.
  Supporting stopped-container diff, commit, or export would require retaining
  a rootfs snapshot across Pod deletion, which implies a per-container PVC
  plus a storage lifecycle and cleanup policy. That is a separate
  stop-semantics change and is not implemented here.
- Streaming stats is implemented through the optional configured Kubernetes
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
- Checkpoint operations and volume drivers. Swarm and plugin behavior is
  covered by the removed-scope section above.
- Writable bidirectional host binds without an operator-mapped shared PVC;
  ordinary host binds remain snapshot or read-only semantics as documented.
- Dynamic joins to an already-created shared `network_mode` Pod; all members
  must be declared before the owner starts.
- Container logs after the backing Kubernetes Pod has been deleted are served
  best-effort from a bounded (2000-line / 256 KiB) timestamped tail captured on
  `docker stop`. The Docker CLI `--since`, `--tail`, and `--follow` paths for
  that retained log are live-verified. Post-capture termination output, and
  Pods lost to eviction/OOM without a capture, are not recoverable.
