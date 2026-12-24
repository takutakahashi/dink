package engine

import (
	"context"
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func storeNetwork(t *testing.T, engine *Engine, network NetworkRecord) {
	t.Helper()
	if _, err := engine.store(context.Background(), "network", network.Name, network); err != nil {
		t.Fatal(err)
	}
}

func getPolicy(t *testing.T, engine *Engine, client interface {
	Get(context.Context, string, meta.GetOptions) (*networkingv1.NetworkPolicy, error)
}, networkID string) *networkingv1.NetworkPolicy {
	t.Helper()
	policy, err := client.Get(context.Background(), engine.metadata("network", networkID+"/policy").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func policyHasExternalEgress(policy *networkingv1.NetworkPolicy) (bool, []string) {
	for _, rule := range policy.Spec.Egress {
		for _, peer := range rule.To {
			if peer.IPBlock != nil {
				return true, peer.IPBlock.Except
			}
		}
	}
	return false, nil
}

func TestNetworkPolicyPreservesInternalNetwork(t *testing.T) {
	engine, client, _ := newTestEngine(t, func(cfg *Config) {
		cfg.PodCIDRs = []string{"10.42.0.0/16"}
		cfg.ServiceCIDRs = []string{"10.43.0.0/16"}
	})
	network := NetworkRecord{ID: "net-internal", Name: "internal", Internal: true}
	storeNetwork(t, engine, network)
	if err := engine.ensureNetworkPolicies(context.Background(), []networkAttachment{{ID: network.ID, Name: network.Name}}); err != nil {
		t.Fatal(err)
	}
	policy := getPolicy(t, engine, client.NetworkingV1().NetworkPolicies("test-ns"), network.ID)
	if external, _ := policyHasExternalEgress(policy); external {
		t.Fatalf("internal network received an external egress rule: %#v", policy.Spec.Egress)
	}
	if policy.Annotations["dink.io/egress"] != "internal-only" {
		t.Errorf("unexpected egress annotation: %q", policy.Annotations["dink.io/egress"])
	}
}

func TestNetworkPolicyExternalEgressRequiresBothCIDRs(t *testing.T) {
	engine, client, _ := newTestEngine(t, func(cfg *Config) {
		cfg.PodCIDRs = []string{"10.42.0.0/16"}
		cfg.ServiceCIDRs = []string{"10.43.0.0/16"}
	})
	network := NetworkRecord{ID: "net-external", Name: "external"}
	storeNetwork(t, engine, network)
	if err := engine.ensureNetworkPolicies(context.Background(), []networkAttachment{{ID: network.ID, Name: network.Name}}); err != nil {
		t.Fatal(err)
	}
	policy := getPolicy(t, engine, client.NetworkingV1().NetworkPolicies("test-ns"), network.ID)
	external, except := policyHasExternalEgress(policy)
	if !external {
		t.Fatal("external network should get an explicit external egress rule when both CIDRs are configured")
	}
	if !contains(except, "10.42.0.0/16") || !contains(except, "10.43.0.0/16") {
		t.Errorf("external egress exclusions are wrong: %v", except)
	}
}

func TestNetworkPolicyFailsClosedWithoutCIDRs(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	network := NetworkRecord{ID: "net-closed", Name: "closed"}
	storeNetwork(t, engine, network)
	if err := engine.ensureNetworkPolicies(context.Background(), []networkAttachment{{ID: network.ID, Name: network.Name}}); err != nil {
		t.Fatal(err)
	}
	policy := getPolicy(t, engine, client.NetworkingV1().NetworkPolicies("test-ns"), network.ID)
	if external, _ := policyHasExternalEgress(policy); external {
		t.Fatal("external egress must remain closed when Pod/Service CIDRs are absent")
	}
	if policy.Annotations["dink.io/egress"] != "cluster-only-no-cidrs" {
		t.Errorf("unexpected egress annotation: %q", policy.Annotations["dink.io/egress"])
	}
	for _, rule := range policy.Spec.Egress {
		for _, peer := range rule.To {
			if peer.IPBlock != nil {
				t.Fatalf("unexpected broad egress IPBlock without trusted CIDRs: %#v", peer.IPBlock)
			}
		}
	}
}

func TestNetworkPolicyRejectsUntrustedCIDRs(t *testing.T) {
	for name, cidrs := range map[string][2][]string{
		"invalid":   {{"not-a-cidr"}, {"10.43.0.0/16"}},
		"too-broad": {{"0.0.0.0/0"}, {"10.43.0.0/16"}},
		"partial":   {{"10.42.0.0/16"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			engine, client, _ := newTestEngine(t, func(cfg *Config) {
				cfg.PodCIDRs = cidrs[0]
				cfg.ServiceCIDRs = cidrs[1]
			})
			network := NetworkRecord{ID: "net-untrusted", Name: "untrusted"}
			storeNetwork(t, engine, network)
			err := engine.ensureNetworkPolicies(context.Background(), []networkAttachment{{ID: network.ID, Name: network.Name}})
			if name == "partial" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("expected untrusted CIDRs to be rejected")
			}
			_, getErr := client.NetworkingV1().NetworkPolicies("test-ns").Get(context.Background(), engine.metadata("network", network.ID+"/policy").Name, meta.GetOptions{})
			if name != "partial" && !apierrors.IsNotFound(getErr) {
				t.Fatalf("policy should not exist after CIDR validation failure, got %v", getErr)
			}
		})
	}
}

func TestNetworkPolicyDNSRulesNeverUseIPBlock(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	network := NetworkRecord{ID: "net-dns", Name: "dns"}
	storeNetwork(t, engine, network)
	if err := engine.ensureNetworkPolicies(context.Background(), []networkAttachment{{ID: network.ID, Name: network.Name}}); err != nil {
		t.Fatal(err)
	}
	policy := getPolicy(t, engine, client.NetworkingV1().NetworkPolicies("test-ns"), network.ID)
	for _, rule := range policy.Spec.Egress {
		for _, port := range rule.Ports {
			if port.Port == nil || port.Port.IntValue() != 53 {
				continue
			}
			for _, peer := range rule.To {
				if peer.IPBlock != nil {
					t.Fatalf("DNS egress must target the scoped resolver pod, not a broad IPBlock: %#v", peer.IPBlock)
				}
			}
		}
	}
}

func peerSelectsClusterDNS(peer networkingv1.NetworkPolicyPeer) bool {
	if peer.PodSelector != nil && peer.PodSelector.MatchLabels["k8s-app"] == "kube-dns" {
		return true
	}
	if peer.NamespaceSelector != nil {
		if _, ok := peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"]; ok {
			return true
		}
	}
	return false
}

func TestWorkloadPolicyCannotReachClusterDNSDirectly(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	network := NetworkRecord{ID: "net-no-cluster-dns", Name: "no-cluster-dns"}
	storeNetwork(t, engine, network)
	if err := engine.ensureNetworkPolicies(context.Background(), []networkAttachment{{ID: network.ID, Name: network.Name}}); err != nil {
		t.Fatal(err)
	}
	policy := getPolicy(t, engine, client.NetworkingV1().NetworkPolicies("test-ns"), network.ID)
	for _, rule := range policy.Spec.Egress {
		for _, peer := range rule.To {
			if peerSelectsClusterDNS(peer) {
				t.Fatalf("workload policy must not allow direct cluster DNS egress: %#v", rule)
			}
		}
	}
}

func TestScopedResolverPolicyStillReachesClusterDNS(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	dns := NewKubeDNS(engine, client, engine.namespace)
	zone := DNSZone{ID: "zone-upstream", NetworkIDs: []string{"net-upstream"}}
	if err := dns.ensurePolicy(context.Background(), zone); err != nil {
		t.Fatal(err)
	}
	policies := client.NetworkingV1().NetworkPolicies(engine.namespace)
	policy, err := policies.Get(context.Background(), dns.objectMeta(zone, "policy").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, rule := range policy.Spec.Egress {
		for _, peer := range rule.To {
			if peerSelectsClusterDNS(peer) {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("scoped resolver policy must retain cluster DNS upstream egress")
	}
}
