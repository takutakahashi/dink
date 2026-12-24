package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	resource "k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
)

const buildKitContainerPort = 1234

// managedBuildKit is an opt-in rootless BuildKit Pod owned by the dink
// instance. It never uses host namespaces, hostPath, a service-account token,
// or a privileged container. The operator supplies the image and explicitly
// authorizes any relaxed seccomp/AppArmor profile for a test environment; the
// defaults are RuntimeDefault.
type managedBuildKit struct {
	client      kubernetes.Interface
	namespace   string
	podName     string
	podUID      types.UID
	instanceUID types.UID
	rootName    string
	scopeHash   string
	endpoint    string
	tunnel      *buildKitTunnel
}

type managedBuildKitConfig struct {
	Image            string
	SeccompProfile   string
	AppArmorProfile  string
	InsecureRegistry bool
	// RegistryAuthority is the exact host[:port] the builder uses to reach the
	// registry. BuildKit's [registry."..."] key must include a non-default port,
	// so it cannot be derived from RegistryHost alone.
	RegistryAuthority string
	RegistryHost      string
	RegistryPort      int32
	// RegistryNamespace and RegistryPodSelector describe the operator-owned
	// registry Pods the builder may reach. A podSelector peer is required on
	// CNIs where an ipBlock for a Pod IP does not match Pod-to-Pod traffic.
	RegistryNamespace   string
	RegistryPodSelector map[string]string
	PushSecret          string
	// AllowSetuidHelper lets the rootless builder clear no_new_privs and add
	// SETUID/SETGID so newuidmap/newgidmap can create a user namespace. It is
	// opt-in because it weakens the default pod profile; privileged, host
	// namespaces, hostPath and token mounts remain forbidden either way.
	AllowSetuidHelper bool
}

func (e *Engine) ensureManagedBuildKit(ctx context.Context, cfg managedBuildKitConfig, restConfig *restclient.Config) (*managedBuildKit, error) {
	if cfg.Image == "" {
		return nil, errors.New("a managed BuildKit image is required")
	}
	if restConfig == nil {
		return nil, errors.New("REST config is required for a managed BuildKit Pod")
	}
	seccomp, err := seccompProfileValue(cfg.SeccompProfile)
	if err != nil {
		return nil, err
	}
	appArmor, err := appArmorProfileValue(cfg.AppArmorProfile)
	if err != nil {
		return nil, err
	}
	configName := generatedName("buildkit-config", e.scope)
	configMeta := e.metadata("buildkit", "config")
	configMeta.Name = configName
	configMeta.Labels[kindLabel] = "buildkit"
	configData := managedBuildKitConfigData(cfg)
	configMaps := e.client.CoreV1().ConfigMaps(e.namespace)
	existingConfig, err := configMaps.Get(ctx, configName, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = configMaps.Create(ctx, &core.ConfigMap{ObjectMeta: configMeta, Data: map[string]string{"buildkitd.toml": configData}}, meta.CreateOptions{})
	} else if err == nil {
		if !e.owns(existingConfig, "buildkit") {
			return nil, fail(409, "managed BuildKit config name is occupied by an unowned object")
		}
		existingConfig.Data = map[string]string{"buildkitd.toml": configData}
		_, err = configMaps.Update(ctx, existingConfig, meta.UpdateOptions{})
	}
	if err != nil {
		return nil, err
	}
	if cfg.PushSecret != "" {
		secret, err := e.client.CoreV1().Secrets(e.namespace).Get(ctx, cfg.PushSecret, meta.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("read operator BuildKit push credentials Secret %q: %w", cfg.PushSecret, err)
		}
		if secret.Type != core.SecretTypeDockerConfigJson {
			return nil, fmt.Errorf("operator BuildKit push credentials Secret %q must have type %s", cfg.PushSecret, core.SecretTypeDockerConfigJson)
		}
		if _, ok := secret.Data[core.DockerConfigJsonKey]; !ok {
			return nil, fmt.Errorf("operator BuildKit push credentials Secret %q is missing key %s", cfg.PushSecret, core.DockerConfigJsonKey)
		}
		// dink only references the operator Secret. It never reads the
		// credential bytes into its records, ConfigMaps, or session path.
	}

	podMeta := e.metadata("buildkit", "builder")
	podMeta.Labels[workloadLabel] = "true"
	podName := podMeta.Name
	// The Service and NetworkPolicy are reconciled before the Pod exists so the
	// builder never runs for even one scheduling window without its egress
	// boundary and DNS/registry peer set.
	if err := e.ensureManagedBuildKitService(ctx, podMeta.Labels); err != nil {
		return nil, err
	}
	if err := e.ensureManagedBuildKitPolicy(ctx, podMeta.Labels, cfg); err != nil {
		return nil, err
	}
	pod, err := e.ensureManagedBuildKitPod(ctx, podMeta, cfg, seccomp, appArmor, configName)
	if err != nil {
		return nil, err
	}
	if err := waitForBuildKitPodReady(ctx, e.client, e.namespace, podName, pod.UID, e.root.Name, e.root.UID, digest(e.scope)[:16], nil, 3*time.Minute); err != nil {
		// A Pod that never becomes Ready is not adopted. Delete this owned
		// generation; the next start creates a fresh one after the operator has
		// corrected the admission/security prerequisite.
		_ = e.client.CoreV1().Pods(e.namespace).Delete(ctx, podName, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &pod.UID}})
		return nil, fmt.Errorf("managed BuildKit Pod did not become Ready (rootless builder admission or security profile prerequisite): %w", err)
	}
	tunnel, err := startBuildKitTunnel(ctx, e.client, restConfig, e.namespace, podName, pod.UID, e.root.Name, e.root.UID, digest(e.scope)[:16])
	if err != nil {
		return nil, err
	}
	return &managedBuildKit{
		client: e.client, namespace: e.namespace, podName: podName, podUID: pod.UID,
		instanceUID: e.root.UID, rootName: e.root.Name, scopeHash: digest(e.scope)[:16], endpoint: tunnel.endpointAddr(), tunnel: tunnel,
	}, nil
}

func (m *managedBuildKit) Endpoint() string { return m.endpoint }

// Check revalidates the owned builder before every RPC and session stream.
// The expected Pod UID is captured at creation, so a same-name replacement Pod
// (even one that copied the labels) is rejected until the daemon restarts.
func (m *managedBuildKit) Check(ctx context.Context) error {
	if m == nil {
		return errors.New("managed BuildKit backend is not configured")
	}
	// Refuse to look up or adopt anything without the complete ownership anchor.
	// An empty expected UID or scope hash must never match an unlabeled Pod.
	if m.podName == "" || m.podUID == "" || m.rootName == "" || m.instanceUID == "" || m.scopeHash == "" {
		return fail(409, "managed BuildKit ownership anchor is incomplete; refusing to use the backend")
	}
	pod, err := m.client.CoreV1().Pods(m.namespace).Get(ctx, m.podName, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fail(409, "managed BuildKit Pod disappeared; refusing to use a replacement generation")
	}
	if err != nil {
		return err
	}
	if pod.DeletionTimestamp != nil {
		return fail(409, "managed BuildKit Pod is terminating")
	}
	if pod.UID != m.podUID {
		return fail(409, "managed BuildKit Pod UID changed; refusing to adopt a replacement Pod")
	}
	if pod.Labels[baseLabel] != "true" || pod.Labels[ownerLabel] != string(m.instanceUID) ||
		pod.Labels[kindLabel] != "buildkit" || pod.Labels[scopeHashLabel] != m.scopeHash {
		return fail(409, "managed BuildKit Pod ownership labels do not match this instance")
	}
	if !ownedByRoot(pod, m.rootName, m.instanceUID) {
		return fail(409, "managed BuildKit Pod is missing the expected root ConfigMap owner reference")
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodReady && condition.Status == core.ConditionTrue {
			return nil
		}
	}
	return fail(503, "managed BuildKit Pod is not Ready")
}

func (m *managedBuildKit) Ready(ctx context.Context) bool {
	return m.Check(ctx) == nil
}

func ownedByRoot(value meta.Object, rootName string, rootUID types.UID) bool {
	if rootName == "" || rootUID == "" {
		return false
	}
	for _, owner := range value.GetOwnerReferences() {
		if owner.APIVersion == "v1" && owner.Kind == "ConfigMap" && owner.Name == rootName && owner.UID == rootUID {
			return true
		}
	}
	return false
}

func (m *managedBuildKit) Close() error {
	if m == nil || m.tunnel == nil {
		return nil
	}
	return m.tunnel.Close()
}

func (e *Engine) ensureManagedBuildKitPod(ctx context.Context, podMeta meta.ObjectMeta, cfg managedBuildKitConfig, seccomp *core.SeccompProfile, appArmor *core.AppArmorProfile, configName string) (*core.Pod, error) {
	runAsNonRoot := true
	runAsUser := int64(1000)
	runAsGroup := int64(1000)
	privileged := false
	allowPrivilegeEscalation := cfg.AllowSetuidHelper
	capabilities := &core.Capabilities{Drop: []core.Capability{"ALL"}}
	if cfg.AllowSetuidHelper {
		// newuidmap/newgidmap are setuid-root helpers; clearing no_new_privs
		// without SETUID/SETGID still fails in the container bounding set.
		capabilities.Add = []core.Capability{"SETUID", "SETGID"}
	}
	pod := &core.Pod{
		ObjectMeta: podMeta,
		Spec: core.PodSpec{
			RestartPolicy:                core.RestartPolicyAlways,
			AutomountServiceAccountToken: boolPtr(false),
			EnableServiceLinks:           boolPtr(false),
			SecurityContext: &core.PodSecurityContext{
				RunAsNonRoot: &runAsNonRoot, RunAsUser: &runAsUser, RunAsGroup: &runAsGroup,
				SeccompProfile: seccomp,
			},
			Volumes: []core.Volume{{
				Name: "config",
				VolumeSource: core.VolumeSource{ConfigMap: &core.ConfigMapVolumeSource{
					LocalObjectReference: core.LocalObjectReference{Name: configName},
				}},
			}},
			Containers: []core.Container{{
				Name:            "buildkit",
				Image:           cfg.Image,
				ImagePullPolicy: core.PullIfNotPresent,
				Args:            managedBuildKitArgs(cfg.InsecureRegistry),
				SecurityContext: &core.SecurityContext{
					Privileged: &privileged, AllowPrivilegeEscalation: &allowPrivilegeEscalation,
					Capabilities:    capabilities,
					AppArmorProfile: appArmor,
				},
				VolumeMounts: []core.VolumeMount{{Name: "config", MountPath: "/etc/dink-buildkit", ReadOnly: true}},
				Resources: core.ResourceRequirements{
					Requests: core.ResourceList{core.ResourceCPU: resourceQuantity("25m"), core.ResourceMemory: resourceQuantity("64Mi")},
					Limits:   core.ResourceList{core.ResourceCPU: resourceQuantity("500m"), core.ResourceMemory: resourceQuantity("256Mi")},
				},
				ReadinessProbe: &core.Probe{
					ProbeHandler:  core.ProbeHandler{Exec: &core.ExecAction{Command: []string{"buildctl", "debug", "workers"}}},
					PeriodSeconds: 2, TimeoutSeconds: 2,
				},
			}},
		},
	}
	if cfg.PushSecret != "" {
		pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{Name: "push-auth", VolumeSource: core.VolumeSource{Secret: &core.SecretVolumeSource{
			SecretName: cfg.PushSecret,
			Items:      []core.KeyToPath{{Key: core.DockerConfigJsonKey, Path: "config.json"}},
		}}})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, core.VolumeMount{Name: "push-auth", MountPath: "/home/user/.docker", ReadOnly: true})
		pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, core.EnvVar{Name: "DOCKER_CONFIG", Value: "/home/user/.docker"})
	}
	pods := e.client.CoreV1().Pods(e.namespace)
	existing, err := pods.Get(ctx, podMeta.Name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		created, err := pods.Create(ctx, pod, meta.CreateOptions{})
		if err != nil {
			// Preserve the API status verbatim. Forbidden/Invalid here usually
			// means the namespace admission policy does not accept a rootless
			// UID 1000 Pod or the explicitly authorized seccomp/AppArmor profile.
			return nil, fmt.Errorf("create rootless managed BuildKit Pod (admission prerequisite: allow runAsNonRoot UID/GID 1000 with the configured seccomp/AppArmor profile; no privileged fallback is attempted): %w", err)
		}
		if err := validateManagedBuildKitPodProfile(created, cfg.AllowSetuidHelper); err != nil {
			_ = pods.Delete(ctx, created.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &created.UID}})
			return nil, err
		}
		return created, nil
	}
	if err != nil {
		return nil, err
	}
	if !e.owns(existing, "buildkit") || existing.UID == "" {
		return nil, fail(409, "managed BuildKit Pod name is occupied by an unowned object")
	}
	// A Pod spec is immutable. If an existing owned builder is healthy, reuse
	// it; otherwise refuse to adopt a stale generation silently.
	if existing.Labels[kindLabel] != "buildkit" {
		return nil, fail(409, "managed BuildKit Pod has unexpected ownership labels")
	}
	if err := validateManagedBuildKitPodProfile(existing, cfg.AllowSetuidHelper); err != nil {
		return nil, err
	}
	return existing, nil
}

func (e *Engine) ensureManagedBuildKitService(ctx context.Context, labels map[string]string) error {
	serviceMeta := e.metadata("buildkit", "service")
	serviceMeta.Labels[kindLabel] = "buildkit"
	desired := &core.Service{
		ObjectMeta: serviceMeta,
		Spec: core.ServiceSpec{
			Type:     core.ServiceTypeClusterIP,
			Selector: labels,
			Ports:    []core.ServicePort{{Name: "grpc", Port: buildKitContainerPort, TargetPort: intstrFromInt(buildKitContainerPort)}},
		},
	}
	services := e.client.CoreV1().Services(e.namespace)
	existing, err := services.Get(ctx, serviceMeta.Name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = services.Create(ctx, desired, meta.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if !e.owns(existing, "buildkit") {
		return fail(409, "managed BuildKit Service name is occupied by an unowned object")
	}
	existing.Labels = serviceMeta.Labels
	existing.Annotations = serviceMeta.Annotations
	existing.Spec.Selector = desired.Spec.Selector
	existing.Spec.Ports = desired.Spec.Ports
	_, err = services.Update(ctx, existing, meta.UpdateOptions{})
	return err
}

// validateManagedBuildKitPod verifies the default (strict) admitted profile.
func validateManagedBuildKitPod(pod *core.Pod) error {
	return validateManagedBuildKitPodProfile(pod, false)
}

// validateManagedBuildKitPodProfile verifies the actual admitted Pod spec, not
// just the requested values, so an admission webhook cannot silently replace
// the rootless/security profile with a privileged or host-namespace Pod.
// allowSetuidHelper mirrors the explicit operator option: it only relaxes
// no_new_privs and the SETUID/SETGID bounding capabilities for the builder
// container. Privileged, host namespaces, hostPath and token mounts remain
// forbidden.
func validateManagedBuildKitPodProfile(pod *core.Pod, allowSetuidHelper bool) error {
	if pod == nil {
		return errors.New("managed BuildKit Pod is nil")
	}
	if pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC {
		return errors.New("managed BuildKit Pod must not use host namespaces")
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		return errors.New("managed BuildKit Pod must not mount a service-account token")
	}
	for _, volume := range pod.Spec.Volumes {
		if volume.HostPath != nil {
			return errors.New("managed BuildKit Pod must not use hostPath volumes")
		}
		if volume.Projected != nil {
			for _, source := range volume.Projected.Sources {
				if source.ServiceAccountToken != nil {
					return errors.New("managed BuildKit Pod must not project a service-account token")
				}
			}
		}
	}
	if pod.Spec.SecurityContext == nil || pod.Spec.SecurityContext.RunAsNonRoot == nil || !*pod.Spec.SecurityContext.RunAsNonRoot {
		return errors.New("managed BuildKit Pod must run as non-root")
	}
	if pod.Spec.SecurityContext.RunAsUser == nil || *pod.Spec.SecurityContext.RunAsUser == 0 {
		return errors.New("managed BuildKit Pod must use a nonzero runAsUser")
	}
	if pod.Spec.SecurityContext.RunAsGroup == nil || *pod.Spec.SecurityContext.RunAsGroup == 0 {
		return errors.New("managed BuildKit Pod must use a nonzero runAsGroup")
	}
	if len(pod.Spec.Containers) != 1 {
		return errors.New("managed BuildKit Pod must have exactly one container")
	}
	// Init and ephemeral containers never receive the setuid-helper relaxation.
	for _, container := range pod.Spec.InitContainers {
		if err := validateManagedBuildKitContainerSecurity(container, false); err != nil {
			return err
		}
	}
	for _, container := range pod.Spec.EphemeralContainers {
		if err := validateManagedBuildKitContainerSecurity(core.Container{
			Name: container.Name, Image: container.Image, SecurityContext: container.SecurityContext,
		}, false); err != nil {
			return err
		}
	}
	container := pod.Spec.Containers[0]
	if err := validateManagedBuildKitContainerSecurity(container, allowSetuidHelper); err != nil {
		return err
	}
	if allowSetuidHelper {
		security := container.SecurityContext
		if security == nil || security.AllowPrivilegeEscalation == nil || !*security.AllowPrivilegeEscalation {
			return errors.New("managed BuildKit Pod must allow the opted-in setuid uid/gid map helper")
		}
		added := map[core.Capability]bool{}
		if security.Capabilities != nil {
			for _, capability := range security.Capabilities.Add {
				added[capability] = true
			}
		}
		if !added["SETUID"] || !added["SETGID"] {
			return errors.New("managed BuildKit Pod must add SETUID and SETGID for the opted-in setuid uid/gid map helper")
		}
	}
	hasNoProcessSandbox := false
	for _, arg := range container.Args {
		if arg == "--oci-worker-no-process-sandbox" {
			hasNoProcessSandbox = true
		}
	}
	if !hasNoProcessSandbox {
		return errors.New("managed BuildKit Pod must use the rootless no-process-sandbox worker arguments")
	}
	return nil
}

// validateManagedBuildKitContainerSecurity rejects an admitted container that
// overrides the rootless profile with privilege, root UID, or unexpected
// privilege escalation. Nil optional fields are accepted so an operator can use
// a proven rootless image while Pod-level defaults remain in force.
func validateManagedBuildKitContainerSecurity(container core.Container, allowSetuidHelper bool) error {
	security := container.SecurityContext
	if security == nil {
		return nil
	}
	if security.Privileged != nil && *security.Privileged {
		return errors.New("managed BuildKit Pod must not be privileged")
	}
	if security.AllowPrivilegeEscalation != nil && *security.AllowPrivilegeEscalation && !allowSetuidHelper {
		return errors.New("managed BuildKit Pod must not allow privilege escalation without --buildkit-allow-setuid-helper")
	}
	if security.RunAsNonRoot != nil && !*security.RunAsNonRoot {
		return errors.New("managed BuildKit Pod must run as non-root")
	}
	if security.RunAsUser != nil && *security.RunAsUser == 0 {
		return errors.New("managed BuildKit Pod must use a nonzero runAsUser")
	}
	if security.Capabilities != nil {
		for _, capability := range security.Capabilities.Add {
			switch {
			case capability == "ALL" || capability == "SYS_ADMIN":
				return errors.New("managed BuildKit Pod must not add privileged capabilities")
			case allowSetuidHelper && (capability == "SETUID" || capability == "SETGID"):
				// Only the explicitly opted-in uid/gid map helpers may add these.
			default:
				return fmt.Errorf("managed BuildKit Pod must not add capability %s", capability)
			}
		}
	}
	return nil
}

func managedBuildKitArgs(insecure bool) []string {
	args := []string{
		"--oci-worker-no-process-sandbox",
		"--oci-worker-snapshotter=native",
		"--addr", "unix:///run/user/1000/buildkit/buildkitd.sock",
		"--addr", fmt.Sprintf("tcp://0.0.0.0:%d", buildKitContainerPort),
	}
	if insecure {
		args = append([]string{"--config", "/etc/dink-buildkit/buildkitd.toml"}, args...)
	}
	return args
}

func (e *Engine) ensureManagedBuildKitPolicy(ctx context.Context, labels map[string]string, cfg managedBuildKitConfig) error {
	udp, tcp := core.ProtocolUDP, core.ProtocolTCP
	policyMeta := e.metadata("buildkit", "policy")
	policyMeta.Labels[kindLabel] = "buildkit"
	policyMeta.Annotations = map[string]string{"dink.io/egress": "registry-and-external"}
	egress := []networkingv1.NetworkPolicyEgressRule{}
	if cfg.RegistryHost != "" {
		peers, err := e.managedBuildKitRegistryPeers(ctx, cfg)
		if err != nil {
			return err
		}
		egress = append(egress, networkingv1.NetworkPolicyEgressRule{To: peers, Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: intstrPtr(cfg.RegistryPort)}}})
	}
	// Base-image pulls need public egress and cluster DNS. External egress is
	// only enabled when the operator supplied both cluster CIDRs, exactly like
	// workload policy; otherwise the builder can reach only its registry.
	except, err := e.externalEgressCIDRs()
	if err != nil {
		return err
	}
	if len(except) > 0 {
		egress = append(egress, networkingv1.NetworkPolicyEgressRule{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0", Except: except}}}})
	}
	egress = append(egress, networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &meta.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": e.cfg.ClusterDNSNamespace}}, PodSelector: &meta.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: intstrPtr(53)}, {Protocol: &tcp, Port: intstrPtr(53)}},
	})
	desired := &networkingv1.NetworkPolicy{
		ObjectMeta: policyMeta,
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: meta.LabelSelector{MatchLabels: labels},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress:     []networkingv1.NetworkPolicyIngressRule{},
			Egress:      egress,
		},
	}
	policies := e.client.NetworkingV1().NetworkPolicies(e.namespace)
	existing, err := policies.Get(ctx, policyMeta.Name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = policies.Create(ctx, desired, meta.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if !e.owns(existing, "buildkit") {
		return fail(409, "managed BuildKit policy name is occupied by an unowned object")
	}
	existing.Labels = policyMeta.Labels
	existing.Annotations = policyMeta.Annotations
	existing.Spec = desired.Spec
	_, err = policies.Update(ctx, existing, meta.UpdateOptions{})
	return err
}

// managedBuildKitConfigData renders buildkitd's registry transport override.
// The TOML key is a registry authority (host[:port]); using the split host here
// silently made BuildKit speak HTTPS to a plain-HTTP test registry on :5000.
func managedBuildKitConfigData(cfg managedBuildKitConfig) string {
	if !cfg.InsecureRegistry {
		return ""
	}
	authority := cfg.RegistryAuthority
	if authority == "" {
		authority = cfg.RegistryHost
	}
	if authority == "" {
		return ""
	}
	return fmt.Sprintf("[registry.%q]\n  http = true\n", authority)
}

// managedBuildKitRegistryPeers renders the builder's registry egress peers.
// An explicit namespace/pod selector is preferred because several CNIs do not
// match Pod-to-Pod traffic against an ipBlock for the Pod's own address. The
// selector is verified to match at least one Pod, so a typo cannot silently
// create a policy that blocks every build push.
func (e *Engine) managedBuildKitRegistryPeers(ctx context.Context, cfg managedBuildKitConfig) ([]networkingv1.NetworkPolicyPeer, error) {
	if isLoopbackRegistry(cfg.RegistryHost) {
		return nil, fail(500, "managed BuildKit requires a non-loopback registry address reachable from the builder; %q is loopback", cfg.RegistryHost)
	}
	if len(cfg.RegistryPodSelector) > 0 {
		namespace := cfg.RegistryNamespace
		if strings.TrimSpace(namespace) == "" {
			namespace = e.namespace
		}
		selector := labels.SelectorFromSet(cfg.RegistryPodSelector).String()
		pods, err := e.client.CoreV1().Pods(namespace).List(ctx, meta.ListOptions{LabelSelector: selector})
		if err != nil {
			return nil, err
		}
		if len(pods.Items) == 0 {
			return nil, fail(500, "managed builder registry selector %q matches no Pods in namespace %q", selector, namespace)
		}
		return []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &meta.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": namespace}},
			PodSelector:       &meta.LabelSelector{MatchLabels: cfg.RegistryPodSelector},
		}}, nil
	}
	ips, err := net.LookupHost(cfg.RegistryHost)
	if err != nil {
		return nil, fail(500, "resolve builder-visible registry %q for the managed builder policy: %v; configure --buildkit-registry-pod-selector when the registry is a Pod behind a Service", cfg.RegistryHost, err)
	}
	peers := make([]networkingv1.NetworkPolicyPeer, 0, len(ips))
	for _, ip := range ips {
		parsed := net.ParseIP(ip)
		if parsed == nil || parsed.IsLoopback() {
			return nil, fail(500, "managed BuildKit requires a non-loopback registry address resolvable from the builder; %q resolved to %q", cfg.RegistryHost, ip)
		}
		prefix := 32
		if parsed.To4() == nil {
			prefix = 128
		}
		peers = append(peers, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: ip + "/" + strconv.Itoa(prefix)}})
	}
	return peers, nil
}

// parseRegistryPodSelector parses the explicit key=value[,key=value] operator
// input used for the managed builder's registry egress peer.
func parseRegistryPodSelector(value string) (map[string]string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	selector := map[string]string{}
	for _, pair := range strings.Split(value, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		key, labelValue, ok := strings.Cut(pair, "=")
		key, labelValue = strings.TrimSpace(key), strings.TrimSpace(labelValue)
		if !ok || key == "" {
			return nil, fail(500, "invalid --buildkit-registry-pod-selector entry %q; expected key=value", pair)
		}
		if problems := validation.IsQualifiedName(key); len(problems) > 0 {
			return nil, fail(500, "invalid registry selector label key %q: %s", key, problems[0])
		}
		if problems := validation.IsValidLabelValue(labelValue); len(problems) > 0 {
			return nil, fail(500, "invalid registry selector label value %q: %s", labelValue, problems[0])
		}
		selector[key] = labelValue
	}
	if len(selector) == 0 {
		return nil, fail(500, "--buildkit-registry-pod-selector did not contain any key=value entries")
	}
	return selector, nil
}

func seccompProfileValue(value string) (*core.SeccompProfile, error) {
	switch value {
	case "", "RuntimeDefault":
		return &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault}, nil
	case "Unconfined":
		return &core.SeccompProfile{Type: core.SeccompProfileTypeUnconfined}, nil
	case "Localhost":
		return &core.SeccompProfile{Type: core.SeccompProfileTypeLocalhost}, nil
	default:
		return nil, fmt.Errorf("unsupported BuildKit seccomp profile %q (use RuntimeDefault, Unconfined, or Localhost)", value)
	}
}

func appArmorProfileValue(value string) (*core.AppArmorProfile, error) {
	switch value {
	case "", "RuntimeDefault":
		return &core.AppArmorProfile{Type: core.AppArmorProfileTypeRuntimeDefault}, nil
	case "Unconfined":
		return &core.AppArmorProfile{Type: core.AppArmorProfileTypeUnconfined}, nil
	case "Localhost":
		return &core.AppArmorProfile{Type: core.AppArmorProfileTypeLocalhost}, nil
	default:
		return nil, fmt.Errorf("unsupported BuildKit AppArmor profile %q (use RuntimeDefault, Unconfined, or Localhost)", value)
	}
}

func resourceQuantity(value string) resource.Quantity {
	parsed, _ := resource.ParseQuantity(value)
	return parsed
}

// buildKitTunnel owns a loopback listener that proxies to the managed builder
// Pod through the Kubernetes port-forward subresource. The listener is
// reachable only from the dink process, and the forwarder targets the Pod UID
// that was verified at creation.
type buildKitTunnel struct {
	listener    net.Listener
	endpoint    string
	client      kubernetes.Interface
	namespace   string
	podName     string
	podUID      types.UID
	rootName    string
	instanceUID types.UID
	scopeHash   string
	stop        chan struct{}
	ready       chan struct{}
	done        chan struct{}
	closeOnce   sync.Once
	doneOnce    sync.Once
	mu          sync.Mutex
	forwarder   *portforward.PortForwarder
}

func startBuildKitTunnel(ctx context.Context, client kubernetes.Interface, restConfig *restclient.Config, namespace, pod string, uid types.UID, rootName string, instanceUID types.UID, scopeHash string) (*buildKitTunnel, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	tunnel := &buildKitTunnel{
		listener: listener, endpoint: listener.Addr().String(),
		client: client, namespace: namespace, podName: pod, podUID: uid,
		rootName: rootName, instanceUID: instanceUID, scopeHash: scopeHash,
		stop: make(chan struct{}), ready: make(chan struct{}), done: make(chan struct{}),
	}
	go tunnel.forward(ctx, client, restConfig, namespace, pod, uid, rootName, instanceUID, scopeHash)
	go tunnel.accept(ctx)
	return tunnel, nil
}

func (t *buildKitTunnel) endpointAddr() string { return t.endpoint }

func (t *buildKitTunnel) forward(ctx context.Context, client kubernetes.Interface, restConfig *restclient.Config, namespace, pod string, uid types.UID, rootName string, instanceUID types.UID, scopeHash string) {
	if err := waitForBuildKitPodReady(ctx, client, namespace, pod, uid, rootName, instanceUID, scopeHash, t.stop, 5*time.Minute); err != nil {
		t.finish()
		return
	}
	req := client.CoreV1().RESTClient().Post().Resource("pods").Namespace(namespace).Name(pod).SubResource("portforward")
	transport, upgrader, err := spdy.RoundTripperFor(restConfig)
	if err != nil {
		t.finish()
		return
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, req.URL())
	listening := make(chan struct{})
	forwarder, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("0:%d", buildKitContainerPort)}, t.stop, listening, io.Discard, io.Discard)
	if err != nil {
		t.finish()
		return
	}
	t.mu.Lock()
	t.forwarder = forwarder
	t.mu.Unlock()
	exited := make(chan struct{})
	go func() { defer close(exited); _ = forwarder.ForwardPorts() }()
	select {
	case <-listening:
		close(t.ready)
	case <-exited:
		t.finish()
		return
	case <-t.stop:
		forwarder.Close()
		<-exited
		t.finish()
		return
	case <-ctx.Done():
		forwarder.Close()
		<-exited
		t.finish()
		return
	}
	select {
	case <-exited:
	case <-t.stop:
		forwarder.Close()
		<-exited
	case <-ctx.Done():
		forwarder.Close()
		<-exited
	}
	t.finish()
}

func (t *buildKitTunnel) finish() {
	t.doneOnce.Do(func() { _ = t.listener.Close(); close(t.done) })
}

func (t *buildKitTunnel) accept(ctx context.Context) {
	for {
		connection, err := t.listener.Accept()
		if err != nil {
			return
		}
		go t.proxy(ctx, connection)
	}
}

func (t *buildKitTunnel) proxy(ctx context.Context, client net.Conn) {
	defer client.Close()
	select {
	case <-t.ready:
	case <-t.done:
		return
	case <-t.stop:
		return
	case <-ctx.Done():
		return
	}
	if _, err := verifyManagedBuildKitPod(ctx, t.client, t.namespace, t.podName, t.podUID, t.rootName, t.instanceUID, t.scopeHash); err != nil {
		return
	}
	t.mu.Lock()
	forwarder := t.forwarder
	t.mu.Unlock()
	if forwarder == nil {
		return
	}
	ports, err := forwarder.GetPorts()
	if err != nil || len(ports) == 0 {
		return
	}
	upstream, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ports[0].Local))), 5*time.Second)
	if err != nil {
		return
	}
	defer upstream.Close()
	bridgeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-t.stop:
		case <-t.done:
		case <-ctx.Done():
		}
		cancel()
	}()
	bridgeConns(bridgeCtx, client, upstream)
}

func (t *buildKitTunnel) Close() error {
	t.closeOnce.Do(func() {
		close(t.stop)
		_ = t.listener.Close()
		t.mu.Lock()
		forwarder := t.forwarder
		t.mu.Unlock()
		if forwarder != nil {
			forwarder.Close()
		}
	})
	return nil
}

func verifyManagedBuildKitPod(ctx context.Context, client kubernetes.Interface, namespace, name string, uid types.UID, rootName string, instanceUID types.UID, scopeHash string) (*core.Pod, error) {
	if name == "" || uid == "" || rootName == "" || instanceUID == "" || scopeHash == "" {
		return nil, fail(409, "managed BuildKit ownership anchor is incomplete; refusing to use the backend")
	}
	pod, err := client.CoreV1().Pods(namespace).Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fail(409, "managed BuildKit Pod disappeared; refusing to use a replacement generation")
	}
	if err != nil {
		return nil, err
	}
	if pod.DeletionTimestamp != nil {
		return nil, fail(409, "managed BuildKit Pod is terminating")
	}
	if pod.UID != uid {
		return nil, fail(409, "managed BuildKit Pod UID changed; refusing to adopt a replacement Pod")
	}
	if pod.Labels[baseLabel] != "true" || pod.Labels[ownerLabel] != string(instanceUID) ||
		pod.Labels[kindLabel] != "buildkit" || pod.Labels[scopeHashLabel] != scopeHash {
		return nil, fail(409, "refusing to use an unowned managed BuildKit Pod")
	}
	if !ownedByRoot(pod, rootName, instanceUID) {
		return nil, fail(409, "managed BuildKit Pod is missing the expected root ConfigMap owner reference")
	}
	return pod, nil
}

func waitForBuildKitPodReady(ctx context.Context, client kubernetes.Interface, namespace, name string, uid types.UID, rootName string, instanceUID types.UID, scopeHash string, stop <-chan struct{}, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		pod, err := verifyManagedBuildKitPod(ctx, client, namespace, name, uid, rootName, instanceUID, scopeHash)
		if err != nil {
			return err
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == core.PodReady && condition.Status == core.ConditionTrue {
				return nil
			}
		}
		if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
			return fail(409, "managed BuildKit Pod exited before becoming Ready")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return context.Canceled
		case <-timer.C:
			return fail(504, "timed out waiting for managed BuildKit Pod to become Ready")
		case <-ticker.C:
		}
	}
}

func intstrFromInt(value int) intstr.IntOrString { return intstr.FromInt(value) }

// registryHostPort extracts the builder-visible registry host and port used by
// the managed builder NetworkPolicy. The repository parser already requires an
// explicit host, so a bare repository cannot slip through as docker.io.
func registryHostPort(repository string) (string, int32, error) {
	parsed, err := parseRepositoryBase(repository)
	if err != nil {
		return "", 0, err
	}
	registry := parsed.RegistryStr()
	host, portText, splitErr := net.SplitHostPort(registry)
	if splitErr != nil {
		return registry, 443, nil
	}
	port, err := strconv.ParseInt(portText, 10, 32)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("invalid builder-visible registry port %q", portText)
	}
	return host, int32(port), nil
}
