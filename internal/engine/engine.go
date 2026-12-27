package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	rest "k8s.io/client-go/rest"
)

const (
	apiVersion    = "1.53"
	minAPIVersion = "1.40"

	baseLabel      = "dink.io/managed"
	ownerLabel     = "dink.io/instance"
	kindLabel      = "dink.io/kind"
	scopeHashLabel = "dink.io/scope-hash"
	workloadLabel  = "dink.io/workload"
	networkLabel   = "dink.io/network"
	dnsLabel       = "dink.io/dns"
	containerLabel = "dink.io/container"
)

type object = map[string]any

type Config struct {
	Namespace             string
	Scope                 string
	ReservedSlots         int
	CoreDNSImage          string
	DNSDomain             string
	ClusterDomain         string
	ClusterDNSNamespace   string
	ShimImage             string
	VolumeSize            string
	BindRoots             []string
	BindPVCMappings       []string
	BindSourceMaxBytes    int64
	PodCIDRs              []string
	ServiceCIDRs          []string
	RegistryPush          string
	RegistryRuntime       string
	RegistryPushAuthFile  string
	RegistryRuntimeSecret string
	RegistryAllowHTTP     bool
	ImageLoadMaxBytes     int64
	ArchiveMaxBytes       int64
	MetricsSource         string

	BuildKitEndpoint            string
	BuildKitCAFile              string
	BuildKitCertFile            string
	BuildKitKeyFile             string
	BuildKitServerName          string
	BuildKitPush                string
	BuildKitRuntime             string
	BuildKitImage               string
	BuildKitSeccompProfile      string
	BuildKitAppArmorProfile     string
	BuildKitInsecureRegistry    bool
	BuildKitPushSecret          string
	BuildKitAllowSetuidHelper   bool
	BuildKitRegistryNamespace   string
	BuildKitRegistryPodSelector string
}

type Dependencies struct {
	Client     kubernetes.Interface
	RestConfig *rest.Config
	Runtime    Runtime
	Images     ImageBackend
	DNS        NetworkDNS
	Ports      PortForwarder
	Metrics    MetricsSource
	Logf       func(string, ...any)
}

type Engine struct {
	client    kubernetes.Interface
	namespace string
	scope     string
	root      *core.ConfigMap
	ctx       context.Context
	cfg       Config
	runtime   Runtime
	images    ImageBackend
	dns       NetworkDNS
	ports     PortForwarder
	metrics   MetricsSource
	logf      func(string, ...any)
	mux       *http.ServeMux
	mutate    sync.Mutex

	bindRoots              []*bindRootHandle
	bindPVC                []*bindPVCMapping
	buildkit               *BuildKitProxy
	managedBuildKit        *managedBuildKit
	buildPushRepository    string
	buildRuntimeRepository string
	buildRuntimeAuth       *RegistryAuth

	streamMu         sync.Mutex
	streams          map[string][]io.Closer
	pubMu            sync.Mutex
	publishers       map[string][]Publisher
	eventMu          sync.Mutex
	events           map[chan Event]struct{}
	eventHistory     []Event
	exitMu           sync.Mutex
	exitHistory      []exitRetention
	attachMu         sync.Mutex
	attaches         map[string]int
	attachDone       map[string]chan struct{}
	statsMu          sync.Mutex
	statsCursors     map[string]statsCursor
	statsInterval    time.Duration
	statsInitialWait time.Duration
	resizeMu         sync.Mutex
	resizes          map[string]*resizeQueue
}

func (e *Engine) instanceID() types.UID { return e.root.UID }

func digest(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		_, _ = io.WriteString(h, part)
		_, _ = io.WriteString(h, "\x00")
	}
	return hex.EncodeToString(h.Sum(nil))
}

func generatedName(kind, identity string) string {
	return "dink-" + kind + "-" + digest(identity)[:24]
}

// buildKitTransportConfigured reports whether dink will build a BuildKit
// proxy. Only a managed builder is eligible for the HTTP transport gate; an
// external endpoint keeps the shared registry flags valid for compatibility
// but cannot serve /grpc or /session.
func buildKitTransportConfigured(cfg Config) bool {
	return cfg.BuildKitImage != "" || cfg.BuildKitEndpoint != ""
}

// resolvedBuildKitRegistryBases applies the documented precedence for the
// builder-visible push repository and the kubelet-visible runtime repository:
// explicit --buildkit-* flags win over the general registry backend defaults.
func resolvedBuildKitRegistryBases(cfg Config) (pushBase, runtimeBase string) {
	pushBase = cfg.BuildKitPush
	if pushBase == "" {
		pushBase = cfg.RegistryPush
	}
	runtimeBase = cfg.BuildKitRuntime
	if runtimeBase == "" {
		runtimeBase = cfg.RegistryRuntime
	}
	return pushBase, runtimeBase
}

// validateRegistryHandoffConfig separates the general /images/load registry
// backend from the BuildKit image handoff. A runtime pull Secret (or static
// auth file) may be used by a managed BuildKit-only deployment even when
// --registry-push is absent; /images/load and /images/import remain disabled
// because the general backend still has no push repository.
func validateRegistryHandoffConfig(cfg Config) error {
	_, buildRuntime := resolvedBuildKitRegistryBases(cfg)
	buildConsumesRuntime := cfg.BuildKitImage != "" && buildRuntime != ""

	if cfg.RegistryRuntime != "" && cfg.RegistryPush == "" && cfg.BuildKitImage == "" {
		return errors.New("registry runtime repository requires registry push repository; use --buildkit-runtime for a BuildKit-only handoff")
	}
	if cfg.RegistryPushAuthFile != "" && cfg.RegistryPush == "" && !buildConsumesRuntime {
		return errors.New("registry push authentication requires registry push repository or a managed BuildKit runtime repository")
	}
	if cfg.RegistryRuntimeSecret != "" {
		if problems := validation.IsDNS1123Subdomain(cfg.RegistryRuntimeSecret); len(problems) != 0 {
			return fmt.Errorf("invalid registry runtime pull Secret name: %s", strings.Join(problems, "; "))
		}
		if cfg.RegistryPush == "" && !buildConsumesRuntime {
			return errors.New("registry runtime pull Secret requires --registry-push for image load or a managed BuildKit build with --buildkit-runtime/--registry-runtime")
		}
	}
	return nil
}

func New(ctx context.Context, cfg Config, deps Dependencies) (*Engine, error) {
	if deps.Client == nil {
		return nil, errors.New("Kubernetes client is required")
	}
	if cfg.ReservedSlots < 0 || cfg.ReservedSlots > 256 {
		return nil, errors.New("reserved-slots must be between 0 and 256")
	}
	if cfg.ReservedSlots > 0 && (buildKitTransportConfigured(cfg) || len(cfg.BindRoots) > 0 || len(cfg.BindPVCMappings) > 0 || cfg.RegistryRuntimeSecret != "" || cfg.MetricsSource != "") {
		return nil, errors.New("reserved slots do not support BuildKit, bind mounts, registry secrets or metrics")
	}
	if cfg.Namespace == "" || cfg.Scope == "" {
		return nil, errors.New("namespace and scope are required")
	}
	if cfg.CoreDNSImage == "" {
		cfg.CoreDNSImage = "coredns/coredns:1.11.3"
	}
	if cfg.DNSDomain == "" {
		cfg.DNSDomain = "dink.local"
	}
	if cfg.ClusterDomain == "" {
		cfg.ClusterDomain = "cluster.local"
	}
	cfg.DNSDomain = strings.TrimSuffix(cfg.DNSDomain, ".")
	cfg.ClusterDomain = strings.TrimSuffix(cfg.ClusterDomain, ".")
	if problems := validation.IsDNS1123Subdomain(cfg.DNSDomain); len(problems) != 0 {
		return nil, fmt.Errorf("invalid dns domain %q: %s", cfg.DNSDomain, strings.Join(problems, "; "))
	}
	if problems := validation.IsDNS1123Subdomain(cfg.ClusterDomain); len(problems) != 0 {
		return nil, fmt.Errorf("invalid cluster domain %q: %s", cfg.ClusterDomain, strings.Join(problems, "; "))
	}
	if cfg.DNSDomain == cfg.ClusterDomain ||
		strings.HasSuffix(cfg.DNSDomain, "."+cfg.ClusterDomain) ||
		strings.HasSuffix(cfg.ClusterDomain, "."+cfg.DNSDomain) {
		return nil, fmt.Errorf("dns domain %q must not overlap cluster domain %q", cfg.DNSDomain, cfg.ClusterDomain)
	}
	if cfg.VolumeSize == "" {
		cfg.VolumeSize = "1Gi"
	}
	if cfg.ImageLoadMaxBytes <= 0 {
		cfg.ImageLoadMaxBytes = 4 << 30
	}
	if cfg.BindSourceMaxBytes <= 0 {
		cfg.BindSourceMaxBytes = defaultBindSourceMaxBytes
	}
	if cfg.ArchiveMaxBytes <= 0 {
		cfg.ArchiveMaxBytes = defaultArchiveMaxBytes
	}
	switch cfg.MetricsSource {
	case "", "kubernetes":
	default:
		return nil, fmt.Errorf("unsupported metrics source %q: only \"kubernetes\" is supported", cfg.MetricsSource)
	}
	metrics := deps.Metrics
	if metrics == nil && cfg.MetricsSource == "kubernetes" {
		source, err := newKubernetesMetricsSource(deps.RestConfig)
		if err != nil {
			return nil, err
		}
		metrics = source
	}
	bindRoots, err := openBindRoots(cfg.BindRoots)
	if err != nil {
		return nil, err
	}
	bindPVC, err := openBindPVCMappings(ctx, deps.Client, cfg.Namespace, cfg.BindPVCMappings)
	if err != nil {
		closeBindRoots(bindRoots)
		return nil, err
	}
	if err := validateRegistryHandoffConfig(cfg); err != nil {
		closeBindRoots(bindRoots)
		closeBindPVCMappings(bindPVC)
		return nil, err
	}
	if cfg.ClusterDNSNamespace == "" {
		cfg.ClusterDNSNamespace = "kube-system"
	}
	if cfg.ShimImage == "" {
		// The shared-network shim executes inside the joiner's image rootfs,
		// which may be FROM scratch or use a different libc. Use a static
		// BusyBox build rather than the dynamically linked default tag.
		cfg.ShimImage = "busybox:1.37-musl"
	}
	logf := deps.Logf
	if logf == nil {
		logf = log.Printf
	}

	root, err := ensureRoot(ctx, deps.Client, cfg.Namespace, cfg.Scope, cfg.ReservedSlots)
	if err != nil {
		return nil, err
	}
	e := &Engine{
		client: deps.Client, namespace: cfg.Namespace, scope: cfg.Scope, root: root, cfg: cfg, bindRoots: bindRoots, bindPVC: bindPVC,
		ctx:     ctx,
		runtime: deps.Runtime, images: deps.Images, dns: deps.DNS, ports: deps.Ports, metrics: metrics, logf: logf,
		mux: http.NewServeMux(), streams: map[string][]io.Closer{},
		publishers: map[string][]Publisher{}, events: map[chan Event]struct{}{},
	}
	if e.images == nil {
		backend, err := newRegistryImageBackend(cfg, string(root.UID))
		if err != nil {
			return nil, err
		}
		e.images = backend
	}
	if e.dns == nil {
		e.dns = NewKubeDNS(e, deps.Client, cfg.Namespace)
	}
	identity := registryInstanceIdentity(cfg.Namespace, string(root.UID), cfg.Scope)
	if cfg.BuildKitImage != "" && cfg.BuildKitEndpoint != "" {
		return nil, errors.New("configure either --buildkit-image (managed rootless builder) or --buildkit-endpoint (external builder), not both")
	}
	if cfg.BuildKitImage == "" && cfg.BuildKitPushSecret != "" {
		return nil, errors.New("--buildkit-push-secret is only valid with --buildkit-image; an external builder owns its own credentials")
	}
	if cfg.BuildKitImage == "" && cfg.BuildKitAllowSetuidHelper {
		return nil, errors.New("--buildkit-allow-setuid-helper is only valid with --buildkit-image")
	}
	if buildKitTransportConfigured(cfg) {
		pushBase, runtimeBase := resolvedBuildKitRegistryBases(cfg)
		if pushBase == "" || runtimeBase == "" {
			return nil, errors.New("BuildKit builds require --buildkit-push and --buildkit-runtime (or registry push/runtime defaults) so built images can be handed off")
		}
		if err := validateRegistryTransport(pushBase, cfg.RegistryAllowHTTP); err != nil {
			return nil, err
		}
		if err := validateRegistryTransport(runtimeBase, cfg.RegistryAllowHTTP); err != nil {
			return nil, err
		}
		pushRepository, err := scopedRepository(pushBase, identity, "build")
		if err != nil {
			return nil, err
		}
		runtimeRepository, err := scopedRepository(runtimeBase, identity, "build")
		if err != nil {
			return nil, err
		}
		parsedRuntime, err := parseRepositoryBase(runtimeBase)
		if err != nil {
			return nil, err
		}
		if cfg.RegistryRuntimeSecret == "" {
			runtimeAuth, err := registryAuthForHost(cfg.RegistryPushAuthFile, parsedRuntime.RegistryStr())
			if err != nil {
				return nil, err
			}
			if runtimeAuth == nil && !isLoopbackRegistry(parsedRuntime.RegistryStr()) {
				return nil, errors.New("built images require --registry-runtime-secret or static credentials for the runtime registry in --registry-push-auth-file")
			}
			e.buildRuntimeAuth = runtimeAuth
		}
		e.buildPushRepository = pushRepository.Name()
		e.buildRuntimeRepository = runtimeRepository.Name()
		endpoint := cfg.BuildKitEndpoint
		var managed *managedBuildKit
		var backendCheck func(context.Context) error
		var backendVerified func(context.Context) bool
		if cfg.BuildKitImage != "" {
			registryHost, registryPort, err := registryHostPort(pushBase)
			if err != nil {
				return nil, err
			}
			registrySelector, err := parseRegistryPodSelector(cfg.BuildKitRegistryPodSelector)
			if err != nil {
				return nil, err
			}
			managed, err = e.ensureManagedBuildKit(ctx, managedBuildKitConfig{
				Image: cfg.BuildKitImage, SeccompProfile: cfg.BuildKitSeccompProfile, AppArmorProfile: cfg.BuildKitAppArmorProfile,
				InsecureRegistry: cfg.BuildKitInsecureRegistry, RegistryAuthority: pushRepository.RegistryStr(),
				RegistryHost: registryHost, RegistryPort: registryPort,
				RegistryNamespace: cfg.BuildKitRegistryNamespace, RegistryPodSelector: registrySelector,
				PushSecret: cfg.BuildKitPushSecret, AllowSetuidHelper: cfg.BuildKitAllowSetuidHelper,
			}, deps.RestConfig)
			if err != nil {
				return nil, err
			}
			endpoint = managed.Endpoint()
			backendCheck = managed.Check
			backendVerified = managed.Ready
		}
		var pushAuth *RegistryAuth
		if managed != nil {
			pushAuth = managed.pushAuth
		}
		buildkit, err := NewBuildKitProxy(ctx, BuildKitOptions{
			Endpoint: endpoint, CAFile: cfg.BuildKitCAFile, CertFile: cfg.BuildKitCertFile,
			KeyFile: cfg.BuildKitKeyFile, ServerName: cfg.BuildKitServerName,
			BuildRepository: pushRepository.Name(), RuntimeRepository: runtimeRepository.Name(),
			OnBuild: e.registerBuiltImage, FetchConfig: e.fetchBuiltImageConfig,
			ResolveLocalImage: e.resolveLocalImageReference,
			BackendCheck:      backendCheck, BackendVerified: backendVerified,
			VerifyBuiltTag: e.verifyBuiltTag, PushAuth: pushAuth,
		})
		if err != nil {
			return nil, err
		}
		e.buildkit = buildkit
		e.managedBuildKit = managed
	}
	if e.runtime == nil || e.ports == nil {
		if deps.RestConfig == nil {
			return nil, errors.New("REST config is required when runtime or port forwarder dependencies are not supplied")
		}
		runtime, err := NewKubeRuntime(deps.Client, cfg.Namespace, deps.RestConfig, root.UID, digest(cfg.Scope)[:16])
		if err != nil {
			return nil, err
		}
		ports, err := NewKubePortForwarder(deps.Client, cfg.Namespace, deps.RestConfig, root.UID, digest(cfg.Scope)[:16])
		if err != nil {
			return nil, err
		}
		if e.runtime == nil {
			e.runtime = runtime
		}
		if e.ports == nil {
			e.ports = ports
		}
	}
	e.routes()
	if err := e.reconcile(ctx); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Engine) Close() {
	e.streamMu.Lock()
	for id, closers := range e.streams {
		for _, closer := range closers {
			_ = closer.Close()
		}
		delete(e.streams, id)
	}
	e.streamMu.Unlock()
	e.pubMu.Lock()
	for id, publishers := range e.publishers {
		for _, publisher := range publishers {
			_ = publisher.Close()
		}
		delete(e.publishers, id)
	}
	e.pubMu.Unlock()
	if e.buildkit != nil {
		_ = e.buildkit.Close()
	}
	closeBindRoots(e.bindRoots)
	e.bindRoots = nil
	closeBindPVCMappings(e.bindPVC)
	e.bindPVC = nil
}

func ensureRoot(ctx context.Context, client kubernetes.Interface, namespace, scope string, slots int) (*core.ConfigMap, error) {
	annotations := map[string]string{"dink.io/scope": scope}
	if slots > 0 {
		annotations["dink.io/reserved-slots"] = fmt.Sprint(slots)
	}
	name := generatedName("instance", scope)
	maps := client.CoreV1().ConfigMaps(namespace)
	root, err := maps.Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		root, err = maps.Create(ctx, &core.ConfigMap{
			ObjectMeta: meta.ObjectMeta{
				Name: name,
				Labels: map[string]string{
					baseLabel: "true", kindLabel: "instance", scopeHashLabel: digest(scope)[:16],
				},
				Annotations: annotations,
			},
		}, meta.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			root, err = maps.Get(ctx, name, meta.GetOptions{})
		}
	}
	if err != nil {
		return nil, err
	}
	if root.Labels[baseLabel] != "true" || root.Labels[kindLabel] != "instance" ||
		root.Annotations["dink.io/scope"] != scope || root.Labels[scopeHashLabel] != digest(scope)[:16] {
		return nil, fmt.Errorf("ConfigMap %s exists but is not the dink instance for scope %q", name, scope)
	}
	if root.Annotations["dink.io/reserved-slots"] != annotations["dink.io/reserved-slots"] {
		return nil, fmt.Errorf("reserved slot count differs from existing scope %q", scope)
	}
	if root.UID == "" {
		return nil, fmt.Errorf("dink instance ConfigMap %s has no UID; refusing to operate without ownership identity", name)
	}
	return root, nil
}

func (e *Engine) metadata(kind, identity string) meta.ObjectMeta {
	return meta.ObjectMeta{
		Name: generatedName(kind, string(e.root.UID)+"/"+identity),
		Labels: map[string]string{
			baseLabel: "true", ownerLabel: string(e.root.UID), kindLabel: kind,
			scopeHashLabel: digest(e.scope)[:16],
		},
		OwnerReferences: []meta.OwnerReference{{
			APIVersion: "v1", Kind: "ConfigMap", Name: e.root.Name, UID: e.root.UID,
		}},
	}
}

func (e *Engine) owns(value meta.Object, kind string) bool {
	labels := value.GetLabels()
	if labels[baseLabel] != "true" || labels[ownerLabel] != string(e.root.UID) || labels[kindLabel] != kind {
		return false
	}
	if labels[scopeHashLabel] != digest(e.scope)[:16] {
		return false
	}
	for _, owner := range value.GetOwnerReferences() {
		if owner.UID == e.root.UID && owner.Name == e.root.Name && owner.Kind == "ConfigMap" && owner.APIVersion == "v1" {
			return true
		}
	}
	return false
}

func (e *Engine) ownedSelector(kind string) string {
	return baseLabel + "=true," + ownerLabel + "=" + string(e.root.UID) + "," + kindLabel + "=" + kind
}

func (e *Engine) store(ctx context.Context, kind, identity string, value any) (*core.ConfigMap, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	object := e.metadata(kind, identity)
	if e.cfg.ReservedSlots > 0 {
		name, exists, err := e.resolveSlot(ctx, kind, identity)
		if err != nil {
			return nil, err
		}
		if exists {
			return nil, fail(409, "duplicate %s record", kind)
		}
		object.Name = name
	}
	name := object.Name
	maps := e.client.CoreV1().ConfigMaps(e.namespace)
	existing, err := maps.Get(ctx, name, meta.GetOptions{})
	if err == nil {
		if !e.owns(existing, kind) {
			return nil, fail(409, "Kubernetes object %s is not owned by this dink instance", name)
		}
		return nil, fail(409, "dink %s record %s already exists", kind, identity)
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	return maps.Create(ctx, &core.ConfigMap{ObjectMeta: object, Data: map[string]string{"name": identity, "record": string(data)}}, meta.CreateOptions{})
}

func (e *Engine) updateRecord(ctx context.Context, record *core.ConfigMap, value any) error {
	if !e.owns(record, record.Labels[kindLabel]) {
		return fail(409, "refusing to update an unowned Kubernetes object")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	copy := record.DeepCopy()
	if copy.Data == nil {
		copy.Data = map[string]string{}
	}
	copy.Data["record"] = string(data)
	updated, err := e.client.CoreV1().ConfigMaps(e.namespace).Update(ctx, copy, meta.UpdateOptions{})
	if err != nil {
		return err
	}
	*record = *updated
	return nil
}

func (e *Engine) records(ctx context.Context, kind string) ([]core.ConfigMap, error) {
	if e.cfg.ReservedSlots > 0 {
		if kind == "secret" || kind == "config" {
			return nil, nil
		}
		items, _, err := e.scanSlots(ctx, kind)
		return items, err
	}
	list, err := e.client.CoreV1().ConfigMaps(e.namespace).List(ctx, meta.ListOptions{LabelSelector: e.ownedSelector(kind)})
	if err != nil {
		return nil, err
	}
	selected := make([]core.ConfigMap, 0, len(list.Items))
	for i := range list.Items {
		record := list.Items[i]
		if e.owns(&record, kind) && record.Name == e.metadata(kind, record.Data["name"]).Name {
			selected = append(selected, record)
		}
	}
	return selected, nil
}

func (e *Engine) getRecord(ctx context.Context, kind, identity string) (*core.ConfigMap, error) {
	if e.cfg.ReservedSlots > 0 {
		items, err := e.records(ctx, kind)
		if err != nil {
			return nil, err
		}
		for i := range items {
			if items[i].Data["name"] == identity {
				return &items[i], nil
			}
		}
		return nil, fail(404, "no such %s: %s", kind, identity)
	}
	record, err := e.client.CoreV1().ConfigMaps(e.namespace).Get(ctx, e.metadata(kind, identity).Name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fail(404, "no such %s: %s", kind, identity)
	}
	if err != nil {
		return nil, err
	}
	if !e.owns(record, kind) {
		return nil, fail(409, "Kubernetes object %s is not owned by this dink instance", record.Name)
	}
	return record, nil
}

func (e *Engine) removeRecord(ctx context.Context, record *core.ConfigMap) error {
	if record == nil {
		return nil
	}
	if !e.owns(record, record.Labels[kindLabel]) {
		return fail(409, "refusing to delete an unowned Kubernetes object")
	}
	err := e.client.CoreV1().ConfigMaps(e.namespace).Delete(ctx, record.Name, meta.DeleteOptions{
		Preconditions: &meta.Preconditions{UID: &record.UID, ResourceVersion: &record.ResourceVersion},
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

type responseError struct {
	code    int
	message string
}

func (e responseError) Error() string { return e.message }

func fail(code int, format string, args ...any) error {
	return responseError{code: code, message: fmt.Sprintf(format, args...)}
}

func statusOf(err error) int {
	var response responseError
	if errors.As(err, &response) {
		return response.code
	}
	return 0
}

func jsonResponse(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func decode(w http.ResponseWriter, r *http.Request, value any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	if err := decoder.Decode(value); err != nil {
		return fail(400, "invalid request: %v", err)
	}
	return nil
}

func (e *Engine) handle(pattern string, write bool, handler func(http.ResponseWriter, *http.Request) error) {
	e.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		if write {
			e.mutate.Lock()
			defer e.mutate.Unlock()
			// The instance root is the ownership anchor for every object this
			// daemon creates. Foreground deletion removes it (and its
			// dependents) while the daemon may still be running; creating a
			// new object with an ownerReference to that UID would be rejected
			// or immediately garbage-collected. Fail closed and require a
			// restart so a new generation is provisioned deliberately.
			if err := e.ensureRootAlive(r.Context()); err != nil {
				e.respondHandlerError(w, err)
				return
			}
		}
		if err := handler(w, r); err != nil {
			e.respondHandlerError(w, err)
		}
	})
}

func (e *Engine) respondHandlerError(w http.ResponseWriter, err error) {
	status := 500
	var response responseError
	switch {
	case errors.As(err, &response):
		status = response.code
	case apierrors.IsNotFound(err):
		status = 404
	case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err):
		status = 409
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		status = 400
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return
	}
	if status == http.StatusNotModified {
		w.WriteHeader(status)
		return
	}
	jsonResponse(w, status, object{"message": err.Error()})
}

// ensureRootAlive verifies that the cached instance root is still the live
// ownership anchor. A root that is terminating (foreground deletion) or whose
// UID changed must not receive new owner-referenced objects. This deliberately
// does not auto-create a replacement: callers restart the daemon to adopt a
// fresh instance generation, which also prevents stale in-memory records from
// being attributed to a new root.
func (e *Engine) ensureRootAlive(ctx context.Context) error {
	if e.root == nil || e.root.Name == "" || e.root.UID == "" {
		return fail(500, "dink has no instance root; restart the daemon")
	}
	live, err := e.client.CoreV1().ConfigMaps(e.namespace).Get(ctx, e.root.Name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fail(409, "dink instance root %s was removed; restart the dink daemon to create a new instance", e.root.Name)
	}
	if err != nil {
		return err
	}
	if live.UID != e.root.UID {
		return fail(409, "dink instance root %s now belongs to a different instance; restart the dink daemon to adopt the new instance", e.root.Name)
	}
	if live.DeletionTimestamp != nil {
		return fail(409, "dink instance root %s is being deleted; restart the dink daemon after cleanup to create a new instance", e.root.Name)
	}
	if live.Labels[baseLabel] != "true" || live.Labels[kindLabel] != "instance" ||
		live.Annotations["dink.io/scope"] != e.scope || live.Labels[scopeHashLabel] != digest(e.scope)[:16] {
		return fail(409, "dink instance root %s is no longer the live root for scope %q; restart the dink daemon", e.root.Name, e.scope)
	}
	return nil
}

var versionPrefix = regexp.MustCompile(`^/v1\.[0-9]+`)

func (e *Engine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if versionPrefix.MatchString(r.URL.Path) {
		r = r.Clone(r.Context())
		r.URL.Path = versionPrefix.ReplaceAllString(r.URL.Path, "")
		if r.URL.Path == "" {
			r.URL.Path = "/"
		}
		// Preserve the escaped form when it is present. Clearing RawPath would
		// turn percent-encoded path separators into literal separators before
		// ServeMux matching; Docker SDK image references may be URL-escaped as
		// well as sent literally. If RawPath cannot be stripped consistently,
		// drop it and let net/http derive it from the decoded Path.
		if r.URL.RawPath != "" {
			if versionPrefix.MatchString(r.URL.RawPath) {
				r.URL.RawPath = versionPrefix.ReplaceAllString(r.URL.RawPath, "")
				if r.URL.RawPath == "" {
					r.URL.RawPath = "/"
				}
			} else {
				r.URL.RawPath = ""
			}
		}
	}
	w.Header().Set("API-Version", apiVersion)
	w.Header().Set("OSType", "linux")
	w.Header().Set("Docker-Experimental", "false")
	e.mux.ServeHTTP(w, r)
}

func (e *Engine) routes() {
	e.handle("GET /_ping", false, ping)
	e.handle("HEAD /_ping", false, ping)
	e.handle("GET /version", false, e.version)
	e.handle("GET /info", false, e.info)
	e.handle("POST /auth", false, e.registryLogin)
	e.handle("POST /auth/logout", false, func(w http.ResponseWriter, r *http.Request) error {
		// dink never persists client credentials, so logout only has to
		// acknowledge the request. Anonymous pulls remain available.
		w.WriteHeader(http.StatusNoContent)
		return nil
	})
	e.containerRoutes()
	e.imageRoutes()
	e.handle("POST /commit", true, e.commitContainer)
	e.volumeRoutes()
	e.networkRoutes()
	e.configSecretRoutes()
	e.buildRoutes()
	e.systemRoutes()
	e.swarmRoutes()
	e.pluginRoutes()
	e.handle("/", false, func(w http.ResponseWriter, r *http.Request) error {
		return fail(501, "Docker Engine API endpoint %s %s is not supported by dink", r.Method, r.URL.Path)
	})
}

func ping(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Builder-Version", "dink")
	w.WriteHeader(200)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte("OK"))
	}
	return nil
}

func (e *Engine) version(w http.ResponseWriter, r *http.Request) error {
	jsonResponse(w, 200, object{
		"Version": "dink", "ApiVersion": apiVersion, "MinAPIVersion": minAPIVersion,
		"Os": "linux", "Arch": runtime.GOARCH, "KernelVersion": "kubernetes",
		"Components": []object{{"Name": "Engine", "Version": "dink", "Details": object{"ApiVersion": apiVersion}}},
	})
	return nil
}

func (e *Engine) info(w http.ResponseWriter, r *http.Request) error {
	jsonResponse(w, 200, object{
		"ID": string(e.root.UID), "Name": e.scope, "ServerVersion": "dink", "OSType": "linux",
		"Architecture": runtime.GOARCH, "Driver": "kubernetes", "DockerRootDir": "",
		"KernelVersion": "kubernetes", "OperatingSystem": "kubernetes", "RegistryConfig": object{},
		"SecurityOptions": []string{"dink:no-privileged", "dink:no-host-namespaces", "dink:no-hostPath", "dink:no-service-account-token"},
		"Swarm": object{
			"NodeID": "", "NodeAddr": "", "LocalNodeState": "inactive", "ControlAvailable": false,
			"Error": "", "RemoteManagers": nil, "Nodes": 0, "Managers": 0, "Cluster": nil,
		},
	})
	return nil
}

func (e *Engine) swarmRoutes() {
	notManager := func(w http.ResponseWriter, r *http.Request) error {
		return fail(503, "This node is not a swarm manager. Use \"docker swarm init\" or \"docker swarm join\" to connect this node to swarm and try again.")
	}
	for _, pattern := range []string{
		"GET /swarm", "GET /swarm/join-tokens",
		"GET /services", "GET /services/{id}", "GET /nodes", "GET /nodes/{id}", "GET /tasks", "GET /tasks/{id}",
	} {
		e.handle(pattern, false, notManager)
	}
}

func (e *Engine) pluginRoutes() {
	e.handle("GET /plugins", false, func(w http.ResponseWriter, r *http.Request) error {
		jsonResponse(w, 200, []object{})
		return nil
	})
	e.handle("GET /plugins/{name...}", false, func(w http.ResponseWriter, r *http.Request) error {
		value := r.PathValue("name")
		if name, ok := trimImageAction(value, "json"); ok {
			return fail(404, "plugin %s is not installed", name)
		}
		return fail(404, "plugin %s is not installed", value)
	})
	e.handle("POST /plugins/prune", true, func(w http.ResponseWriter, r *http.Request) error {
		jsonResponse(w, 200, object{"PluginsDeleted": []string{}, "SpaceReclaimed": 0})
		return nil
	})
}

func newID() string {
	id := make([]byte, 32)
	if _, err := rand.Read(id); err != nil {
		panic(err)
	}
	return hex.EncodeToString(id)
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func queryTrue(r *http.Request, name string) bool {
	value := r.URL.Query().Get(name)
	return value == "1" || value == "true" || value == "yes"
}

func poll(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		done, err := check()
		if done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
