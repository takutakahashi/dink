# dink

dink is an independent Docker Engine API compatibility layer backed by
Kubernetes. It is not Docker, containerd, or a Kubernetes distribution. Clients
such as the Docker CLI and Docker Compose talk to dink over a Unix socket or a
loopback TCP listener; dink materializes each workload as a Pod in one
pre-existing Kubernetes namespace and scopes every object it touches to one
dink instance.

The API version reported by dink is `1.53` (minimum accepted `1.40`).

## Build and run

```bash
mise exec go@1.25 -- go build ./cmd/dink

./dink \
  --listen unix:///tmp/dink.sock \
  --kubeconfig ~/.kube/config \
  --namespace dink-dev \
  --scope default \
  --pod-cidrs 10.42.0.0/16 \
  --service-cidrs 10.43.0.0/16 \
  --cluster-domain cluster.local \
  --shim-image busybox:1.37-musl \
  --bind-source-root /home/me/compose-projects
```

Point a Docker CLI at it:

```bash
DOCKER_HOST=unix:///tmp/dink.sock docker version
DOCKER_HOST=unix:///tmp/dink.sock docker compose up --wait
```

`--pod-cidrs` and `--service-cidrs` are optional. When either is omitted, dink
keeps external egress closed for dink workloads (Pod-to-Pod traffic inside dink
networks and the scoped DNS resolver remain allowed). Supplying both lets dink
generate an IPBlock exception for cluster-internal ranges so that external
egress is possible. Invalid, IPv6, or `/0` CIDRs are rejected.

`--dns-domain` defaults to `dink.local` and controls the private aliases dink
publishes. `--cluster-domain` defaults to `cluster.local`; change it when the
cluster uses a different DNS suffix. Both must be DNS subdomains, and neither may
be a suffix of the other. Workloads may query only the dink scoped resolver, not
kube-dns directly. `--shim-image` defaults to the static
`busybox:1.37-musl` image and is used only to stage the per-member process gate
for predeclared `network_mode` groups.

Concurrent `docker wait` calls poll one container record and its Pod. The dink
Kubernetes client therefore defaults to 50 QPS with a burst of 100 instead of
client-go's 5 QPS default, which throttled Compose waits for several seconds.
Use `--kube-qps` and `--kube-burst` to match the API server's capacity when
running many containers against one daemon.

`docker image load` uses an explicit registry handoff; it does not keep image
layers inside dink or access a node container runtime. Configure a push
repository and, when kubelet reaches the registry through a different address,
a runtime repository:

```bash
export DINK_REGISTRY_PUSH=127.0.0.1:5000/dink
export DINK_REGISTRY_RUNTIME=registry.dink.svc:5000/dink
export DINK_REGISTRY_PUSH_AUTH_FILE=/var/run/dink/registry-auth/config.json
export DINK_REGISTRY_RUNTIME_SECRET=dink-runtime-pull
./dink ... \
  --registry-push "$DINK_REGISTRY_PUSH" \
  --registry-runtime "$DINK_REGISTRY_RUNTIME" \
  --registry-push-auth-file "$DINK_REGISTRY_PUSH_AUTH_FILE" \
  --registry-runtime-secret "$DINK_REGISTRY_RUNTIME_SECRET"

DOCKER_HOST=unix:///tmp/dink.sock docker image load < image.tar
```

dink appends a path derived from the namespace, the owned root ConfigMap UID,
and the scope, plus a stable image-identity hash, to each base repository. The
same scope in two namespaces, or a recreated instance after cleanup, therefore
gets a distinct repository prefix. dink pushes the manifest, verifies the
stored digest, records the user-facing tag, and materializes Pods with the
runtime repository digest. `--image-load-max-bytes` bounds the archive (4 GiB
by default).

`docker image save` re-reads only the recorded immutable manifest digest and
streams a hybrid archive containing the Docker-save `manifest.json` plus a
complete OCI image layout (`oci-layout`, `index.json`, and content-addressed
blobs). It never resolves a mutable user tag at save time. Saving requires a
pulled, loaded, or built image that has a recorded registry digest; images with
only a local tag are rejected with 409. The checked-in two-daemon scenario also
verifies every OCI manifest, config, and layer blob against its descriptor
digest and size.

`docker image push <repository>:<tag>` follows the same immutable-source rule:
dink re-reads the recorded manifest digest and writes it to the requested
destination. Docker CLI sends the repository in the path and may send the tag
in the `tag` query; both nested repository paths and registry ports are
accepted. Destination authentication comes only from the request's
`X-Registry-Auth` header and is never persisted. A checked-in scenario,
`e2e/image-push.sh`, exercises a nested non-latest destination against a
disposable registry; the supervisor verified the full push/pull/run path live
on k3s.

Push authentication is read only from the explicitly configured static Docker
config JSON file (normally an operator-mounted Kubernetes Secret; never a
ConfigMap and never ambient `~/.docker/config.json`). Credential helpers are not
executed. Anonymous push is accepted only for a loopback registry, for
disposable test registries; a non-loopback push registry requires
`--registry-push-auth-file`. When `--registry-runtime` or `--buildkit-runtime`
is private, configure `--registry-runtime-secret` with the name of an
operator-created `kubernetes.io/dockerconfigjson` Secret in the same namespace.
For images loaded through `/images/load`, dink records only the Secret name for
kubelet and never reads its contents. For a managed BuildKit build, dink reads
the same Secret in memory to verify the pushed scoped tag and fetch the image
configuration through the runtime-visible registry; it never mounts the Secret
into the builder, copies it into a ConfigMap or image record, or logs it.
`--registry-push-auth-file` can supply the same runtime credentials when no
runtime Secret is configured. A build-only deployment can set either option
without `--registry-push`; `/images/load` and `/images/import` stay disabled
because the general backend still has no push repository.

## Compose builds and read-only host inputs

Compose builds use the Buildx `/grpc` transport. dink serves that transport
only for an opt-in **managed rootless builder** together with a registry
handoff; without both, `/grpc` and `/session` return 501. An endpoint-only
external backend (`--buildkit-endpoint`) has no verified ownership/readiness
anchor, so it is intentionally not accepted on either route.

```bash
./dink ... \
  --buildkit-image moby/buildkit:v0.26.1-rootless \
  --buildkit-push registry.dink.svc:5000/builds \
  --buildkit-runtime 127.0.0.1:5000/builds
```

dink creates an owned builder Pod, Service, and NetworkPolicy before the Pod
can start. The Pod runs as non-root UID/GID 1000 with no service-account token,
no `hostPath`, no host namespaces, and a `RuntimeDefault` seccomp/AppArmor
profile by default. Some runtimes cannot create an unprivileged user namespace
and need the setuid `newuidmap`/`newgidmap` helpers; for those, an operator can
opt in explicitly:

```bash
  --buildkit-allow-setuid-helper
```

That option clears `no_new_privs` and adds only `SETUID`/`SETGID` to the
builder container. It never enables a privileged container, host namespaces,
`hostPath`, or token mounts, and it is not a fallback: without the flag the
strict profile is enforced and the Pod fails admission/startup clearly.

`--buildkit-push` is the registry base the builder can push to;
`--buildkit-runtime` is the same repository as kubelet reaches it. dink
translates the default `moby` exporter to a digest-pinned OCI image export,
then verifies the allocated scoped tag through the runtime-visible address (the
daemon normally cannot reach the builder-only address) using runtime pull
credentials and TLS options before it registers the requested tag locally and
uses the immutable runtime digest in Pods. `h2c://` endpoints are accepted only
on loopback, and the managed builder needs TLS unless the test-only flags are
set.
Because the registry client switches to HTTP by itself for loopback and RFC1918
addresses, dink rejects those configured registries unless
`--registry-allow-http` is passed, and the builder needs
`--buildkit-insecure-registry` for a plaintext registry; that override is keyed by the full
registry authority (`host:port`), so a registry on `:5000` is not mistaken for
its default-port HTTPS endpoint. When the registry is a Pod behind a Service
and the CNI does not match Pod-to-Pod traffic against an `ipBlock`, give dink
an explicit egress selector; it adds a namespace/Pod selector and refuses the
policy if no Pod matches:

```bash
  --buildkit-registry-namespace dink-e2e \
  --buildkit-registry-pod-selector app=test-registry
```

The legacy `POST /build` route remains 501.

Buildx's `docker` driver selects itself by probing `POST /grpc`; any response
other than a successful upgrade, including the required 501 when the managed
transport is not configured, makes Buildx choose its client-side
`docker-container` driver instead. dink cannot suppress that attempt from the
response alone, but it fails closed: it rejects the privileged
`buildx_buildkit_*` builder container with an explicit error, stores no
container record, and schedules no Pod on its behalf. The build E2E asserts
that no such fallback container appears.

`--buildkit-push-secret` names an operator-created `dockerconfigjson` Secret
for authenticated managed-builder pushes. dink reads and validates the Secret
at startup, keeps only the credential for the exact builder-visible registry
authority in memory, and never mounts it into the builder, copies it into a
ConfigMap, records it, or logs it. During a Buildx `/session`, the client's
Buildx credentials are queried first and forwarded unmodified; the operator
credential is used only to answer an empty credential for that same registry
authority and is never written back into the session. Basic and identity token
credentials use BuildKit's `Credentials` path, while a static registry token is
served through a scoped temporary signing authority generated in memory. Client
credentials are never replaced, injected, or persisted. This path is
implemented and unit-tested; live verification against an authenticated
registry is tracked in `e2e/scenarios/catalog.yaml`.

Read-only Compose `volumes:` (directory or file), `configs:`, and `secrets:`
are snapshotted into Pod-scoped Kubernetes Secrets. Authorize only the
daemon-local roots from which dink may read:

```bash
./dink ... --bind-source-root /home/me/compose-projects
```

The directory handle is pinned at startup, symlinks are rejected, and each
snapshot is limited by `--bind-source-max-bytes` (default 512 KiB) and 4096
files. The source paths must be readable by the daemon, not merely by the CLI
host. This is snapshot semantics rather than a live bind mount: host changes
after start are not observed.

`docker cp` and the container archive API are supported for running containers.
dink streams tar through the owned workload Pod and never reads the daemon or
node filesystem. Uploads accept an identity tar stream and gzip, bzip2, or xz
wrappers. Both the wire body and the decoded tar are bounded by
`--container-archive-max-bytes` (default 1 GiB); compressed input is decoded to
a private staging file, fully validated before extraction, and then replayed as
plain tar. Archives reject absolute paths, traversal, symlinks, hardlinks,
devices, and FIFOs. The container image must include `tar`.
Stopped-container copy is not supported because stop deletes the Pod and keeps
no filesystem snapshot. The running-only copy path enforces
`noOverwriteDirNonDir` with an in-container pre-extraction check and implements
`copyUIDGID` by resolving the container's effective user (container config or
image default) and rewriting extracted tar ownership. Preflight and
ownership lookup run through `/bin/sh`; images without it fail explicitly
with 501. A live k3s API probe verified `noOverwriteDirNonDir` rejects a
file-over-directory copy with HTTP 400 while preserving the directory, and
verified `copyUIDGID` for an explicit root workload user (`0:0`) by converting
tar ownership `1234:2345` to `0:0` with identical content. Non-root and
name-based ownership resolution remain unit-tested only.

`docker commit` is implemented for running containers and requires the
configured registry handoff. Its rootfs archive uses the same mount and
pseudo-filesystem exclusions as `docker export`, including kubelet-generated
`/etc/hosts`, `/etc/hostname`, and `/etc/resolv.conf`. The container image
must provide `tar`. Committing a stopped container is not supported and returns
501 because dink retains no stopped filesystem. `e2e/commit.sh` reproduces the
live-verified commit path: author and config ID retention, running the
committed rootfs with `--pull=never`, the saved-layer exclusions, and the
stopped-container 501.

Plain writable, bidirectional, and live host binds are rejected. An operator
can opt into live read/write semantics without `hostPath` by mounting one
operator-owned PVC into the daemon Pod and declaring the same mount explicitly:

```bash
./dink ... \
  --bind-pvc-mapping /var/lib/dink/shared=operator-pvc:compose-projects
```

`ROOT` must be the directory where that exact PVC is mounted in the daemon
Pod. dink fetches the named PVC, pins its UID at startup, rechecks the same UID
before every workload materialization, and rejects deletion or replacement. A
source under the mapping is projected as a read/write
`PersistentVolumeClaim` `subPath`; it is never copied, and dink never creates,
labels, annotates, owner-references, adopts, or deletes the PVC. Symlink path
components, sources outside every mapping, and absolute or parent-traversing
mapping subpaths are rejected. The direct mapping is live-verified in both
directions; `docker inspect` reports writable binds as `Mode=rw`, `RW=true`.
Read-only binds below a mapped root use the same live PVC `subPath` with
read-only mount and claim flags, so host edits remain visible and writes fail;
the snapshot `--bind-source-root` path is only a fallback for sources outside
every mapping. That read-only precedence is unit-tested and live-verified:
operator edits were visible, writes failed, inspect reported `Mode=ro` with
`RW=false`, and the PVC was unchanged.
Both `e2e/writable-pvc.sh` and the Compose wrapper `e2e/writable-compose.sh`
have passed live. The operator must guarantee that the mapping root is not
writable by untrusted daemon-side users and that the daemon and workload Pods
actually share the PVC; use a named dink volume when that mapping is not
available.

## Container statistics

`docker stats` and `GET /containers/{id}/stats` need an explicit Kubernetes
metrics source:

```bash
./dink ... --metrics-source=kubernetes
```

dink reads `metrics.k8s.io/v1beta1` PodMetrics through its existing API
connection and reports the container's CPU and memory usage in Docker's
response shape. Without the flag the route returns 501 and names the
prerequisite; a stopped container returns 409 and an unavailable metrics API
returns 503. metrics.k8s.io exposes CPU as a nanocore gauge, not the cumulative
counter Docker expects, so dink accumulates a monotonic
`cpu_stats.total_usage` across streamed samples and normalizes `online_cpus`
to 1; `precpu_stats` carries the previous sample. PID, block-I/O, and network
counters are reported as zero because Kubernetes metrics do not provide them,
and the memory limit comes from the Pod spec. If the backing Pod is replaced
with a new UID, the stream ends rather than reporting the new generation's
metrics as the old container. The metrics source was live-verified with a
disposable Role on k3s. The first PodMetrics object lagged the container by
several polls, so dink now waits up to 30s only for explicitly transient
missing-metrics responses and sets `Retry-After: 2` if that bounded wait
times out. Authorization and API-discovery failures still return immediately.
The bounded-wait addition is unit-tested and live-verified: `e2e/stats.sh`
completed on k3s, retrying only the transient cold-start 503 and still returning
409 for stopped containers.

## Namespace and cleanup contract

- dink **requires an existing namespace**; it never creates, deletes, or
  enumerates the namespace itself.
- The caller provisions credentials scoped to that namespace. dink only needs
  namespaced access plus the Pod subresources listed below.
- All dink objects carry `dink.io/managed=true`,
  `dink.io/instance=<root ConfigMap UID>`, `dink.io/kind=<kind>`, and
  `dink.io/scope-hash=<scope digest prefix>`. Every mutation verifies
  ownership, name derivation, and (where applicable) owner references before
  acting.
- Each `--scope` has one root ConfigMap named
  `dink-instance-<digest(scope)>` with label `dink.io/kind=instance`. Records,
  workloads, networks, policies and Secrets are directly owner-referenced by
  that ConfigMap. The scoped DNS Deployment is also directly owned; its
  ReplicaSets and resolver Pods are owned indirectly through the normal
  Kubernetes Deployment chain.
- **Stop the dink daemon before deleting its root ConfigMap.** A running daemon
  re-reads the root for every mutating request and returns 409 if the root is
  missing, terminating, or has a different UID. This prevents new
  ownerReferences to a deleted instance. Restarting after cleanup provisions a
  fresh root generation. The refusal path is covered by
  `e2e/root-generation.sh`, which deletes and recreates a live root; restart
  that daemon afterwards.
- To clean up a dink instance, stop the daemon, then delete the root ConfigMap
  with foreground cascade and wait for direct dependents to disappear. The DNS
  Deployment's ReplicaSets and resolver Pods are indirect dependents (owned via
  the Deployment chain), so they can be removed asynchronously after the
  Deployment; verify they are gone before reusing names or declaring teardown
  complete. Then remove the namespace separately if it is no longer needed:

```bash
kubectl -n "$NS" get configmap -l dink.io/kind=instance
kubectl -n "$NS" delete configmap <root-configmap> --cascade=foreground --wait=true
kubectl -n "$NS" delete namespace "$NS"   # only when the caller owns the namespace
```

`docker compose down -v` removes the Compose workload objects, networks, and
volumes that dink owns. It does not delete the namespace or another instance's
objects.

## Kubernetes access requirements

The daemon's identity needs the following namespaced permissions (a Role and
RoleBinding, not a ClusterRole):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: dink
rules:
  - apiGroups: [""]
    resources: ["configmaps", "pods", "services", "persistentvolumeclaims", "secrets"]
    verbs: ["get", "list", "create", "update", "delete"]
  - apiGroups: [""]
    resources: ["pods/log"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods/attach", "pods/exec", "pods/portforward"]
    verbs: ["create", "get"]
  - apiGroups: [""]
    resources: ["pods/resize"]
    verbs: ["update"]
  - apiGroups: ["apps"]
    resources: ["deployments"]
    verbs: ["get", "list", "create", "update", "delete"]
  - apiGroups: ["networking.k8s.io"]
    resources: ["networkpolicies"]
    verbs: ["get", "list", "create", "update", "delete"]
  - apiGroups: ["metrics.k8s.io"]
    resources: ["pods"]
    verbs: ["get"]
```

`pods/attach`, `pods/exec`, and `pods/portforward` are used for streaming and
published ports. `pods/resize` with `update` is only needed for in-place CPU and
memory updates through `POST /containers/{id}/update`; dink never deletes or
recreates a running Pod for that operation. `secrets` is only needed for
private-registry pulls and the standalone config/secret APIs; anonymous pulls
do not read or create Secrets. The `metrics.k8s.io` rule is only needed with
`--metrics-source=kubernetes`; without it the stats route returns 501 rather
than reading node data.

### Trust assumptions

dink is an API adapter, not a multi-tenant security boundary.

- The namespace, the daemon's service account, and admission policy are trusted
  operator inputs. Anyone who can call dink can create Pods with the permissions
  of the configured service account and image; grant dink only to users who may
  run workloads in that namespace.
- NetworkPolicy enforcement depends on the cluster CNI. dink emits default-deny
  ingress/egress policies scoped to each dink network, but a CNI that does not
  enforce NetworkPolicy cannot provide the stated isolation. NetworkPolicies
  are additive: another namespace writer can add a broader allow policy, forge
  dink ownership labels/owner references, or otherwise modify namespace state.
  The live isolation results cover ordinary unrelated workloads and a separate
  non-adversarial dink instance, not an adversarial Kubernetes API writer.
  Strong same-namespace tenancy is not implemented; it requires operator-owned
  RBAC/admission that protects dink-managed labels, owner fields, and policy
  scope, and should be validated in an isolated cluster.
- The scoped CoreDNS Deployment runs without a service-account token and without
  Kubernetes API access. Its records are statically reconciled into a ConfigMap
  and mounted read-only.
- Workload NetworkPolicies allow DNS traffic only to the dink-owned scoped
  resolver. The resolver alone may reach kube-dns. Workload DNS search lists
  contain only dink's private domain, and `--cluster-domain` is denied rather
  than forwarded so a workload cannot use cluster DNS as an isolation escape.
- dink never uses `hostPath`, host networking, host PID/IPC namespaces, host
  ports reserved as NodePorts, privileged containers, or service-account token
  injection. Read-only host inputs are snapshotted into owned Secrets rather
  than mounted from the node. Published ports, including empty `HostPort`
  ephemeral allocations, are daemon-owned TCP listeners proxied through the
  Kubernetes port-forward subresource, not NodePorts.
- Registry credentials are stored only in Kubernetes Secrets for image pulls,
  never in ConfigMaps. Anonymous pulls create no Secret. Push credentials are
  resolved from the explicitly configured auth file and kept in daemon memory;
  the runtime pull Secret is referenced by name only.
- Images are pulled from registries. `docker image load` and successful
  Compose builds are handed off through an instance- and scope-isolated,
  digest-verified registry repository. BuildKit is an opt-in managed rootless
  builder with a registry handoff; endpoint-only external backends are refused
  on `/grpc` and `/session`, and dink never creates a privileged builder.
  `docker image save` is implemented for images with an immutable registry
  digest. The legacy `POST /build` endpoint is not implemented.

## Capabilities

See [docs/capabilities.md](docs/capabilities.md) for the endpoint and behavior
catalog, including which flows have been verified against a live k3s cluster
and which are implemented but not yet live-verified.
See [docs/roadmap.md](docs/roadmap.md) for the remaining compatibility scope and
the same-namespace security boundary.

## End-to-end tests

The harness lives in [`e2e/`](e2e/README.md). It uses the Docker CLI against a
running dink daemon and never deploys dink or creates namespaces itself.

```bash
export DOCKER_HOST=unix:///tmp/dink.sock
./e2e/run.sh
```

Additional checked-in scenarios cover two-project DNS alias isolation,
cross-instance ownership, Compose scale/DNS membership, ephemeral published
ports, read-only binds/configs/secrets, operator-mapped writable PVC binds,
container archive/copy, BuildKit builds and build dependencies, and predeclared
shared-loopback `network_mode` groups with an explicit late-join rejection. See the E2E README and
[`e2e/scenarios/catalog.yaml`](e2e/scenarios/catalog.yaml) for entrypoints,
prerequisites, and timeouts.

## Development

```bash
mise exec go@1.25 -- go build ./...
mise exec go@1.25 -- go vet ./...
mise exec go@1.25 -- go test ./... -count=1
```

## Reserved slots (opt-in)

Use a fresh unique scope per session and one daemon per scope. A trusted
provisioner can render the Role offline before starting dink.

```bash
dink --namespace workloads --scope session-abc --reserved-slots 20 --print-slot-role
```

Bind the Role to that session's daemon ServiceAccount only. Start dink with
the same namespace, scope and slot count, omitting `--print-slot-role`.
Keep the count fixed for the lifetime of the root ConfigMap. Remove the
binding before deleting the root and Role.

The limit (1–256, default 0 disables slots) applies separately to container,
image, volume, exec, network and DNS records. Each record occupies a named
ConfigMap. Enumeration costs one GET per slot. A full pool returns HTTP 409.
The ConfigMap name is reused for its associated Pod, PVC, network policy or
DNS resources. Deleting the record frees the slot. Track UIDs across name
reuse. This profile excludes BuildKit, bind mounts, registry Secrets,
standalone configs/secrets, resize and Kubernetes metrics.

**Shared namespaces require admission enforcement.** Kubernetes RBAC cannot
restrict top-level create by name. Enforce allowed names and ownership per
authenticated daemon, including workload templates, referenced volumes,
service accounts, selectors and network policies. Prevent token mounts,
privileged workloads and cross-scope references. The Role alone does not
establish tenant isolation.
