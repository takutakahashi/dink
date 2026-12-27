package engine

import (
	"context"
	"net"

	core "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (e *Engine) workloadLabels(networkID string) map[string]string {
	return map[string]string{
		baseLabel: "true", ownerLabel: string(e.root.UID), kindLabel: "pod",
		scopeHashLabel: digest(e.scope)[:16], workloadLabel: "true", networkMembership(networkID): "true",
	}
}

func (e *Engine) ensureNetworkPolicies(ctx context.Context, networks []networkAttachment) error {
	seen := map[string]bool{}
	for _, network := range networks {
		if seen[network.ID] {
			continue
		}
		seen[network.ID] = true
		record := NetworkRecord{ID: network.ID, Name: network.Name, Internal: false}
		if _, found, err := e.findNetwork(ctx, network.ID); err == nil {
			record = found
		} else if statusOf(err) != 404 {
			return err
		}
		if err := e.ensureNetworkPolicy(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) ensureNetworkPolicy(ctx context.Context, network NetworkRecord) error {
	udp, tcp := core.ProtocolUDP, core.ProtocolTCP
	labels := e.workloadLabels(network.ID)
	policyMeta := e.metadata("network", network.ID+"/policy")
	if e.cfg.ReservedSlots > 0 {
		name, err := e.policySlot(ctx, network)
		if err != nil {
			return err
		}
		policyMeta.Name = name
	}
	policyMeta.Labels[networkLabel] = digest(network.ID)[:20]
	policyMeta.Annotations = map[string]string{"dink.io/network": network.Name}
	egress := []networkingv1.NetworkPolicyEgressRule{
		{To: []networkingv1.NetworkPolicyPeer{{PodSelector: &meta.LabelSelector{MatchLabels: labels}}}},
		{To: []networkingv1.NetworkPolicyPeer{{PodSelector: &meta.LabelSelector{MatchLabels: map[string]string{
			baseLabel: "true", ownerLabel: string(e.root.UID), kindLabel: "dns",
		}}}}, Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: intstrPtr(53)}, {Protocol: &tcp, Port: intstrPtr(53)}}},
	}
	// Workloads may only reach the dink-owned scoped resolver. The resolver is
	// the single component allowed to query cluster DNS (see KubeDNS.ensurePolicy),
	// so a workload cannot use the cluster resolver as an unmonitored escape
	// hatch to unrelated Services or Pods in the same namespace.
	// External egress is only enabled when the operator has supplied both
	// cluster CIDRs. Without them dink cannot distinguish cluster-internal
	// traffic from the internet, so the policy stays closed (egress only to
	// dink peers and scoped DNS). Invalid or over-broad CIDRs are rejected
	// rather than producing an Except list that silently permits everything.
	except, err := e.externalEgressCIDRs()
	if err != nil {
		return err
	}
	if network.Internal {
		policyMeta.Annotations["dink.io/egress"] = "internal-only"
	} else if len(except) > 0 {
		egress = append(egress, networkingv1.NetworkPolicyEgressRule{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{
			CIDR: "0.0.0.0/0", Except: except,
		}}}})
		policyMeta.Annotations["dink.io/egress"] = "external-except-cluster"
	} else {
		policyMeta.Annotations["dink.io/egress"] = "cluster-only-no-cidrs"
	}
	desired := &networkingv1.NetworkPolicy{
		ObjectMeta: policyMeta,
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: meta.LabelSelector{MatchLabels: labels},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{PodSelector: &meta.LabelSelector{MatchLabels: labels}}},
			}},
			Egress: egress,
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
	if !e.owns(existing, "network") {
		return fail(409, "network policy name is occupied by an unowned object")
	}
	existing.Labels = policyMeta.Labels
	existing.Annotations = policyMeta.Annotations
	existing.Spec = desired.Spec
	_, err = policies.Update(ctx, existing, meta.UpdateOptions{})
	return err
}

func (e *Engine) externalEgressCIDRs() ([]string, error) {
	if len(e.cfg.PodCIDRs) == 0 || len(e.cfg.ServiceCIDRs) == 0 {
		return nil, nil
	}
	result := uniqueStrings(append(append([]string{}, e.cfg.PodCIDRs...), e.cfg.ServiceCIDRs...))
	for _, cidr := range result {
		ip, network, err := net.ParseCIDR(cidr)
		if err != nil {
			return nil, fail(400, "invalid Pod/Service CIDR %q: %v", cidr, err)
		}
		ones, _ := network.Mask.Size()
		if ones == 0 {
			return nil, fail(400, "refusing untrusted Pod/Service CIDR %q: a /0 network cannot scope external egress", cidr)
		}
		if ip.To4() == nil {
			return nil, fail(400, "refusing untrusted Pod/Service CIDR %q: dink only builds IPv4 egress exclusions", cidr)
		}
	}
	return result, nil
}

func (e *Engine) policySlot(ctx context.Context, network NetworkRecord) (string, error) {
	if network.ID == e.defaultNetworkID() {
		return SlotName(e.scope, "bridge", 0), nil
	}
	record, current, err := e.findNetwork(ctx, network.ID)
	if err != nil {
		return "", err
	}
	if current.ID != network.ID {
		return "", fail(409, "network slot identity mismatch")
	}
	return record.Name, nil
}
func (e *Engine) ensureNetworkPolicyDelete(ctx context.Context, network NetworkRecord) error {
	name := e.metadata("network", network.ID+"/policy").Name
	if e.cfg.ReservedSlots > 0 {
		slot, err := e.policySlot(ctx, network)
		if err != nil {
			return err
		}
		name = slot
	}
	policies := e.client.NetworkingV1().NetworkPolicies(e.namespace)
	existing, err := policies.Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !e.owns(existing, "network") {
		return fail(409, "refusing to delete an unowned network policy")
	}
	return policies.Delete(ctx, name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &existing.UID}})
}
