package engine

import (
	"context"
	"strings"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func managedTestPod() *core.Pod {
	nonRoot := true
	user, group := int64(1000), int64(1000)
	privileged, escalate := false, false
	return &core.Pod{
		ObjectMeta: meta.ObjectMeta{Name: "dink-buildkit", UID: types.UID("pod-uid")},
		Spec: core.PodSpec{
			AutomountServiceAccountToken: boolPtr(false),
			SecurityContext:              &core.PodSecurityContext{RunAsNonRoot: &nonRoot, RunAsUser: &user, RunAsGroup: &group},
			Containers: []core.Container{{
				Name: "buildkit", Image: "rootless-buildkit",
				Args:            []string{"--oci-worker-no-process-sandbox", "--oci-worker-snapshotter=native"},
				SecurityContext: &core.SecurityContext{Privileged: &privileged, AllowPrivilegeEscalation: &escalate},
			}},
		},
	}
}

func TestValidateManagedBuildKitPodRejectsAdmissionOverrides(t *testing.T) {
	if err := validateManagedBuildKitPod(managedTestPod()); err != nil {
		t.Fatalf("baseline Pod rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*core.Pod)
	}{
		{"projected service-account token", func(pod *core.Pod) {
			pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{Name: "token", VolumeSource: core.VolumeSource{Projected: &core.ProjectedVolumeSource{Sources: []core.VolumeProjection{{ServiceAccountToken: &core.ServiceAccountTokenProjection{Path: "token"}}}}}})
		}},
		{"privileged init container", func(pod *core.Pod) {
			privileged := true
			pod.Spec.InitContainers = []core.Container{{Name: "init", Image: "x", SecurityContext: &core.SecurityContext{Privileged: &privileged}}}
		}},
		{"root ephemeral container", func(pod *core.Pod) {
			user := int64(0)
			pod.Spec.EphemeralContainers = []core.EphemeralContainer{{EphemeralContainerCommon: core.EphemeralContainerCommon{Name: "debug", Image: "x", SecurityContext: &core.SecurityContext{RunAsUser: &user}}}}
		}},
		{"privilege escalation on main container", func(pod *core.Pod) {
			escalate := true
			pod.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &escalate
		}},
		{"pod-level token automount", func(pod *core.Pod) {
			pod.Spec.AutomountServiceAccountToken = boolPtr(true)
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			pod := managedTestPod()
			test.mutate(pod)
			if err := validateManagedBuildKitPod(pod); err == nil {
				t.Fatal("validateManagedBuildKitPod accepted an unsafe admitted spec")
			}
		})
	}
}

func TestManagedBuildKitRejectsEmptyOwnershipAnchor(t *testing.T) {
	client := fake.NewSimpleClientset()
	ctx := context.Background()
	// A Pod with matching empty labels and a UID must not be adoptable when the
	// daemon lost the expected ownership anchor.
	_, err := client.CoreV1().Pods("test-ns").Create(ctx, &core.Pod{ObjectMeta: meta.ObjectMeta{
		Name: "dink-buildkit", Namespace: "test-ns", UID: types.UID("pod-uid"),
		Labels: map[string]string{baseLabel: "true", kindLabel: "buildkit", ownerLabel: "", scopeHashLabel: ""},
	}}, meta.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	backend := &managedBuildKit{client: client, namespace: "test-ns", podName: "dink-buildkit", podUID: "", rootName: "root", instanceUID: "root-uid", scopeHash: ""}
	if err := backend.Check(ctx); err == nil || statusOf(err) != 409 || !strings.Contains(err.Error(), "ownership anchor") {
		t.Fatalf("Check accepted an empty ownership anchor: %v", err)
	}
	if _, err := verifyManagedBuildKitPod(ctx, client, "test-ns", "dink-buildkit", "", "root", "root-uid", ""); err == nil || statusOf(err) != 409 {
		t.Fatalf("verifyManagedBuildKitPod accepted an empty ownership anchor: %v", err)
	}
}

// TestManagedBuildKitRejectsAbsentScopeAnchor is the supervisor regression:
// a Pod whose scope label is missing and a backend with an empty expected
// scope hash must never compare equal. The ownership anchor is required before
// any Pod lookup, so an unlabeled Pod cannot be adopted.
func TestManagedBuildKitRejectsAbsentScopeAnchor(t *testing.T) {
	ctx := context.Background()
	e, client, _ := newTestEngine(t, nil)
	podMeta := e.metadata("buildkit", "builder")
	podMeta.UID = types.UID("builder-test-uid")
	cfg := managedBuildKitConfig{Image: "moby/buildkit:v0.26.1-rootless", RegistryAuthority: "192.0.2.1:5000", RegistryHost: "192.0.2.1", RegistryPort: 5000}
	if err := e.ensureManagedBuildKitPolicy(ctx, podMeta.Labels, cfg); err != nil {
		t.Fatal(err)
	}
	pod, err := e.ensureManagedBuildKitPod(ctx, podMeta, cfg, &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault}, nil, "test-config")
	if err != nil {
		t.Fatal(err)
	}
	if !e.owns(pod, "buildkit") {
		t.Fatal("generated BuildKit Pod is not owned by the dink instance")
	}
	if err := validateManagedBuildKitPod(pod); err != nil {
		t.Fatal(err)
	}
	policies, err := client.NetworkingV1().NetworkPolicies(e.namespace).List(ctx, meta.ListOptions{})
	if err != nil || len(policies.Items) != 1 {
		t.Fatalf("policies=%v err=%v", policies, err)
	}
	policy := &policies.Items[0]
	if !e.owns(policy, "buildkit") || len(policy.Spec.Ingress) != 0 || policy.Spec.PodSelector.MatchLabels[ownerLabel] != string(e.root.UID) {
		t.Fatalf("policy ownership or selectors invalid: %v", policy.Spec)
	}

	expected := &managedBuildKit{
		client: client, namespace: e.namespace, podName: pod.Name, podUID: pod.UID,
		instanceUID: e.root.UID, rootName: e.root.Name, scopeHash: podMeta.Labels[scopeHashLabel],
	}
	pod.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
	if _, err := client.CoreV1().Pods(e.namespace).UpdateStatus(ctx, pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := expected.Check(ctx); err != nil {
		t.Fatalf("ready owned Pod rejected: %v", err)
	}

	// A same-name replacement with a different UID is refused.
	replacement := *expected
	replacement.podUID = types.UID("replacement")
	if err := replacement.Check(ctx); err == nil || statusOf(err) != 409 {
		t.Fatalf("replacement Pod UID accepted: %v", err)
	}

	// An empty expected scope hash is refused even while the Pod keeps its label.
	absent := *expected
	absent.scopeHash = ""
	if err := absent.Check(ctx); err == nil || statusOf(err) != 409 || !strings.Contains(err.Error(), "ownership anchor") {
		t.Fatalf("absent expected scope accepted: %v", err)
	}
	if _, err := verifyManagedBuildKitPod(ctx, client, e.namespace, pod.Name, pod.UID, e.root.Name, e.root.UID, ""); err == nil || statusOf(err) != 409 {
		t.Fatalf("verifyManagedBuildKitPod accepted an absent scope hash: %v", err)
	}

	// Clear both the expected scope and the Pod scope label. Equality of two
	// empty strings must not be treated as ownership.
	pod.Labels[scopeHashLabel] = ""
	if _, err := client.CoreV1().Pods(e.namespace).Update(ctx, pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := absent.Check(ctx); err == nil || statusOf(err) != 409 {
		t.Fatalf("absent expected scope matched absent Pod scope label: %v", err)
	}
}

func TestManagedBuildKitInsecureRegistryConfigUsesHostPortAuthority(t *testing.T) {
	cfg := managedBuildKitConfig{InsecureRegistry: true, RegistryAuthority: "10.0.0.192:5000", RegistryHost: "10.0.0.192", RegistryPort: 5000}
	if got, want := managedBuildKitConfigData(cfg), "[registry.\"10.0.0.192:5000\"]\n  http = true\n"; got != want {
		t.Fatalf("buildkitd config = %q, want %q", got, want)
	}
	// The authority falls back to the host for a default-port registry, and no
	// override is emitted at all when the registry is meant to use TLS.
	if got := managedBuildKitConfigData(managedBuildKitConfig{InsecureRegistry: true, RegistryHost: "registry.example"}); !strings.Contains(got, "[registry.\"registry.example\"]") {
		t.Fatalf("default-port config = %q", got)
	}
	if got := managedBuildKitConfigData(managedBuildKitConfig{RegistryAuthority: "10.0.0.192:5000"}); got != "" {
		t.Fatalf("TLS config = %q, want empty", got)
	}
}

func TestManagedBuildKitRegistryPodSelectorPolicy(t *testing.T) {
	ctx := context.Background()
	e, client, _ := newTestEngine(t, nil)
	registry := &core.Pod{ObjectMeta: meta.ObjectMeta{
		Name: "dink-test-registry", Namespace: e.namespace,
		Labels: map[string]string{"app": "dink-test-registry"},
	}}
	if _, err := client.CoreV1().Pods(e.namespace).Create(ctx, registry, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	podMeta := e.metadata("buildkit", "builder")
	cfg := managedBuildKitConfig{
		RegistryAuthority: "10.0.0.192:5000", RegistryHost: "10.0.0.192", RegistryPort: 5000,
		RegistryPodSelector: map[string]string{"app": "dink-test-registry"},
	}
	if err := e.ensureManagedBuildKitPolicy(ctx, podMeta.Labels, cfg); err != nil {
		t.Fatal(err)
	}
	policies, err := client.NetworkingV1().NetworkPolicies(e.namespace).List(ctx, meta.ListOptions{})
	if err != nil || len(policies.Items) != 1 {
		t.Fatalf("policies=%v err=%v", policies, err)
	}
	found := false
	for _, rule := range policies.Items[0].Spec.Egress {
		for _, peer := range rule.To {
			if peer.NamespaceSelector == nil || peer.PodSelector == nil {
				continue
			}
			if peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != e.namespace {
				continue
			}
			if peer.PodSelector.MatchLabels["app"] != "dink-test-registry" {
				continue
			}
			found = true
			if len(rule.Ports) != 1 || rule.Ports[0].Port == nil || rule.Ports[0].Port.IntValue() != 5000 {
				t.Fatalf("registry egress port = %#v, want 5000", rule.Ports)
			}
		}
	}
	if !found {
		t.Fatalf("policy has no namespace/pod selector for the registry: %#v", policies.Items[0].Spec.Egress)
	}

	// A selector that matches no Pod must fail instead of publishing a policy
	// that blocks every build push.
	missing := cfg
	missing.RegistryPodSelector = map[string]string{"app": "absent"}
	if err := e.ensureManagedBuildKitPolicy(ctx, podMeta.Labels, missing); err == nil || statusOf(err) != 500 || !strings.Contains(err.Error(), "matches no Pods") {
		t.Fatalf("unmatched registry selector error = %v", err)
	}
}

func TestParseRegistryPodSelector(t *testing.T) {
	selector, err := parseRegistryPodSelector(" app = dink-test-registry , tier=registry ")
	if err != nil {
		t.Fatal(err)
	}
	if selector["app"] != "dink-test-registry" || selector["tier"] != "registry" {
		t.Fatalf("selector = %#v", selector)
	}
	for _, value := range []string{"app", "=value", "app=bad value", "app=value,"} {
		if value == "app=value," {
			continue // an empty trailing entry is ignored
		}
		if _, err := parseRegistryPodSelector(value); err == nil {
			t.Fatalf("selector %q accepted", value)
		}
	}
}

func TestManagedBuildKitSetuidHelperProfileIsOptIn(t *testing.T) {
	// The default profile must keep rejecting privilege escalation, even when
	// the SETUID/SETGID capabilities are present.
	escalate := true
	base := managedTestPod()
	base.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &escalate
	base.Spec.Containers[0].SecurityContext.Capabilities = &core.Capabilities{
		Drop: []core.Capability{"ALL"}, Add: []core.Capability{"SETUID", "SETGID"},
	}
	if err := validateManagedBuildKitPod(base); err == nil {
		t.Fatal("default profile accepted privilege escalation")
	}
	if err := validateManagedBuildKitPodProfile(base, true); err != nil {
		t.Fatalf("opted-in setuid helper profile rejected: %v", err)
	}

	// Missing SETUID/SETGID means the helper cannot work; the operator asked
	// for it, so an admitted spec that dropped the caps must fail closed.
	withoutCaps := managedTestPod()
	withoutCaps.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &escalate
	if err := validateManagedBuildKitPodProfile(withoutCaps, true); err == nil {
		t.Fatal("opted-in profile accepted without SETUID/SETGID")
	}

	// Even with the option enabled, unrelated capabilities stay forbidden.
	extra := managedTestPod()
	extra.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &escalate
	extra.Spec.Containers[0].SecurityContext.Capabilities = &core.Capabilities{
		Drop: []core.Capability{"ALL"}, Add: []core.Capability{"SETUID", "SETGID", "SYS_ADMIN"},
	}
	if err := validateManagedBuildKitPodProfile(extra, true); err == nil {
		t.Fatal("opted-in profile accepted SYS_ADMIN")
	}

	// Init containers never inherit the relaxation.
	withInit := managedTestPod()
	withInit.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = &escalate
	withInit.Spec.Containers[0].SecurityContext.Capabilities = &core.Capabilities{
		Drop: []core.Capability{"ALL"}, Add: []core.Capability{"SETUID", "SETGID"},
	}
	withInit.Spec.InitContainers = []core.Container{{
		Name: "init", Image: "x",
		SecurityContext: &core.SecurityContext{AllowPrivilegeEscalation: &escalate},
	}}
	if err := validateManagedBuildKitPodProfile(withInit, true); err == nil {
		t.Fatal("init container inherited the setuid-helper relaxation")
	}
}
