package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

// KubeDNS creates one statically reconciled resolver for each canonical
// network set. It never receives Kubernetes API credentials; aliases are
// delivered through a ConfigMap mounted into the CoreDNS pod.
type KubeDNS struct {
	engine    *Engine
	client    kubernetes.Interface
	namespace string
}

func NewKubeDNS(engine *Engine, client kubernetes.Interface, namespace string) *KubeDNS {
	return &KubeDNS{engine: engine, client: client, namespace: namespace}
}

func (d *KubeDNS) zoneLabels(zone DNSZone) map[string]string {
	return map[string]string{
		baseLabel: "true", ownerLabel: string(d.engine.root.UID), kindLabel: "dns",
		scopeHashLabel: digest(d.engine.scope)[:16], dnsLabel: "true", dnsZoneLabel(zone.ID): "true",
	}
}

func (d *KubeDNS) objectMeta(zone DNSZone, suffix string) meta.ObjectMeta {
	object := d.engine.metadata("dns", zone.ID+"/"+suffix)
	if zone.slotName != "" {
		object.Name = zone.slotName
	}
	for key, value := range d.zoneLabels(zone) {
		object.Labels[key] = value
	}
	object.Labels[dnsZoneLabel(zone.ID)] = "true"
	object.Annotations = map[string]string{"dink.io/dns-zone": zone.ID, "dink.io/networks": strings.Join(zone.NetworkIDs, ",")}
	return object
}

func (d *KubeDNS) Ensure(ctx context.Context, zone DNSZone) (string, error) {
	if d.engine.cfg.ReservedSlots > 0 {
		name, _, err := d.engine.resolveSlot(ctx, "dns", zone.ID)
		if err != nil {
			return "", err
		}

		zone.slotName = name
	}
	if len(zone.NetworkIDs) == 0 || zone.ID == "" {
		return "", fail(400, "a DNS zone requires at least one network")
	}
	if _, err := d.ensureConfigMap(ctx, zone, nil); err != nil {
		return "", err
	}
	service, err := d.ensureService(ctx, zone)
	if err != nil {
		return "", err
	}
	if service.Spec.ClusterIP == "" || service.Spec.ClusterIP == core.ClusterIPNone {
		if err := poll(ctx, func() (bool, error) {
			current, err := d.client.CoreV1().Services(d.namespace).Get(ctx, service.Name, meta.GetOptions{})
			if err != nil {
				return false, err
			}
			if !d.engine.owns(current, "dns") {
				return false, fail(409, "DNS Service is not owned by this dink instance")
			}
			service = current
			return current.Spec.ClusterIP != "" && current.Spec.ClusterIP != core.ClusterIPNone, nil
		}); err != nil {
			return "", err
		}
	}
	if err := d.ensureDeployment(ctx, zone); err != nil {
		return "", err
	}
	if err := d.ensurePolicy(ctx, zone); err != nil {
		return "", err
	}
	if err := d.waitReady(ctx, zone); err != nil {
		return "", err
	}
	return service.Spec.ClusterIP, nil
}

func (d *KubeDNS) corefile() string {
	return fmt.Sprintf(`.:53 {
    errors
    health :8080 {
        lameduck 2s
    }
    forward . /etc/resolv.conf {
        max_concurrent 256
    }
    cache 15
    # CoreDNS' reload plugin rejects intervals below 2s for its jittered
    # reload loop. dink explicitly rolls the Deployment on hosts changes, so a
    # conservative fallback is sufficient here.
    reload 2s
    loop
}

# CoreDNS executes plugins in plugin.cfg order, independent of the order in a
# server block: template precedes hosts. Keeping the denial template in the
# same block as hosts therefore answered NXDOMAIN before hosts ever saw the
# query. dink.local is a separate authoritative zone, so hosts serves known
# aliases and never forwards unknown private names. The hosts plugin answers
# unknown names with SERVFAIL rather than NXDOMAIN because a hosts file has no
# SOA; dink keeps the zone closed rather than adding a wildcard template that
# would again run before hosts. Keep this block free of template and cache so
# negative answers are not retained while aliases change.
%s:53 {
    errors
    hosts /etc/coredns/hosts {
        reload 2s
    }
}

%s:53 {
    errors
    template ANY ANY %s {
        rcode NXDOMAIN
    }
}
`, d.engine.cfg.DNSDomain, d.engine.cfg.ClusterDomain, d.engine.cfg.ClusterDomain)
}

func (d *KubeDNS) hosts(entries []DNSEntry) string {
	lines := []string{}
	for _, entry := range entries {
		names := []string{}
		for _, name := range entry.Names {
			if name == "" {
				continue
			}
			names = append(names, name, name+"."+d.engine.cfg.DNSDomain)
		}
		names = uniqueStrings(names)
		if len(names) > 0 {
			lines = append(lines, strings.TrimSpace(entry.IP+" "+strings.Join(names, " ")))
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n") + "\n"
}

func (d *KubeDNS) ensureConfigMap(ctx context.Context, zone DNSZone, entries []DNSEntry) (*core.ConfigMap, error) {
	maps := d.client.CoreV1().ConfigMaps(d.namespace)
	objectMeta := d.objectMeta(zone, "config")
	desired := &core.ConfigMap{ObjectMeta: objectMeta, Data: map[string]string{
		"Corefile": d.corefile(), "hosts": d.hosts(entries),
	}}
	var result *core.ConfigMap
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := maps.Get(ctx, objectMeta.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			result, err = maps.Create(ctx, desired, meta.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(existing, "dns") || existing.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "DNS ConfigMap name is occupied by an unowned object")
		}
		existing.Labels = objectMeta.Labels
		existing.Annotations = objectMeta.Annotations
		if existing.Data == nil {
			existing.Data = map[string]string{}
		}
		existing.Data["Corefile"] = desired.Data["Corefile"]
		// Ensure is called when a container starts before its Pod has an IP.
		// It passes nil entries and must not erase aliases already published
		// for other containers sharing this zone; Sync passes a non-nil slice,
		// including an intentionally empty one, and owns hosts replacement.
		if entries != nil {
			existing.Data["hosts"] = desired.Data["hosts"]
		}
		result, err = maps.Update(ctx, existing, meta.UpdateOptions{})
		return err
	})
	return result, err
}

func (d *KubeDNS) ensureService(ctx context.Context, zone DNSZone) (*core.Service, error) {
	services := d.client.CoreV1().Services(d.namespace)
	objectMeta := d.objectMeta(zone, "service")
	selector := d.zoneLabels(zone)
	desired := &core.Service{
		ObjectMeta: objectMeta,
		Spec: core.ServiceSpec{
			Type: core.ServiceTypeClusterIP, Selector: selector,
			Ports: []core.ServicePort{
				{Name: "dns-udp", Port: 53, Protocol: core.ProtocolUDP, TargetPort: intstr.FromInt32(53)},
				{Name: "dns-tcp", Port: 53, Protocol: core.ProtocolTCP, TargetPort: intstr.FromInt32(53)},
			},
		},
	}
	var result *core.Service
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := services.Get(ctx, objectMeta.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			result, err = services.Create(ctx, desired, meta.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(existing, "dns") || existing.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "DNS Service name is occupied by an unowned object")
		}
		existing.Labels = objectMeta.Labels
		existing.Annotations = objectMeta.Annotations
		existing.Spec.Selector = selector
		existing.Spec.Ports = desired.Spec.Ports
		result, err = services.Update(ctx, existing, meta.UpdateOptions{})
		return err
	})
	return result, err
}

func (d *KubeDNS) ensureDeployment(ctx context.Context, zone DNSZone) error {
	deployments := d.client.AppsV1().Deployments(d.namespace)
	objectMeta := d.objectMeta(zone, "deployment")
	labels := d.zoneLabels(zone)
	replicas := int32(1)
	runAs := int64(10001)
	nonRoot := true
	readOnly := true
	noEscalate := false
	automount := false
	configName := d.objectMeta(zone, "config").Name
	dependencies := map[string]string{"config": digest(configName)[:12]}
	desired := &appsv1.Deployment{
		ObjectMeta: objectMeta,
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &meta.LabelSelector{MatchLabels: labels},
			Template: core.PodTemplateSpec{
				ObjectMeta: meta.ObjectMeta{Labels: labels, Annotations: dependencies},
				Spec: core.PodSpec{
					AutomountServiceAccountToken: &automount, EnableServiceLinks: boolPtr(false),
					SecurityContext: &core.PodSecurityContext{
						RunAsNonRoot: &nonRoot, RunAsUser: &runAs,
						SeccompProfile: &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []core.Container{{
						Name: "dns", Image: d.engine.cfg.CoreDNSImage, Args: []string{"-conf", "/etc/coredns/Corefile"},
						Ports:          []core.ContainerPort{{Name: "dns-udp", ContainerPort: 53, Protocol: core.ProtocolUDP}, {Name: "dns-tcp", ContainerPort: 53, Protocol: core.ProtocolTCP}, {Name: "health", ContainerPort: 8080}},
						ReadinessProbe: &core.Probe{ProbeHandler: core.ProbeHandler{HTTPGet: &core.HTTPGetAction{Path: "/health", Port: intstr.FromInt32(8080)}}, PeriodSeconds: 2, FailureThreshold: 30},
						SecurityContext: &core.SecurityContext{
							AllowPrivilegeEscalation: &noEscalate, ReadOnlyRootFilesystem: &readOnly,
							Capabilities: &core.Capabilities{Drop: []core.Capability{"ALL"}, Add: []core.Capability{"NET_BIND_SERVICE"}},
						},
						Resources: core.ResourceRequirements{
							Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("10m"), core.ResourceMemory: resource.MustParse("16Mi")},
							Limits:   core.ResourceList{core.ResourceMemory: resource.MustParse("128Mi")},
						},
						VolumeMounts: []core.VolumeMount{{Name: "config", MountPath: "/etc/coredns", ReadOnly: true}},
					}},
					Volumes: []core.Volume{{Name: "config", VolumeSource: core.VolumeSource{ConfigMap: &core.ConfigMapVolumeSource{LocalObjectReference: core.LocalObjectReference{Name: configName}}}}},
				},
			},
		},
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := deployments.Get(ctx, objectMeta.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = deployments.Create(ctx, desired, meta.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(existing, "dns") || existing.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "DNS Deployment name is occupied by an unowned object")
		}
		existing.Labels = objectMeta.Labels
		existing.Annotations = objectMeta.Annotations
		existing.Spec.Replicas = desired.Spec.Replicas
		existing.Spec.Template = desired.Spec.Template
		_, err = deployments.Update(ctx, existing, meta.UpdateOptions{})
		return err
	})
}

func (d *KubeDNS) ensurePolicy(ctx context.Context, zone DNSZone) error {
	objectMeta := d.objectMeta(zone, "policy")
	udp, tcp := core.ProtocolUDP, core.ProtocolTCP
	desired := &networkingv1.NetworkPolicy{
		ObjectMeta: objectMeta,
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: meta.LabelSelector{MatchLabels: d.zoneLabels(zone)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{PodSelector: &meta.LabelSelector{MatchLabels: map[string]string{
					baseLabel: "true", ownerLabel: string(d.engine.root.UID), kindLabel: "pod", workloadLabel: "true", dnsZoneLabel(zone.ID): "true",
				}}}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: intstrPtr(53)}, {Protocol: &tcp, Port: intstrPtr(53)}},
			}},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &meta.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": d.engine.cfg.ClusterDNSNamespace}}, PodSelector: &meta.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}}}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: &udp, Port: intstrPtr(53)}, {Protocol: &tcp, Port: intstrPtr(53)}},
			}},
		},
	}
	policies := d.client.NetworkingV1().NetworkPolicies(d.namespace)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := policies.Get(ctx, objectMeta.Name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = policies.Create(ctx, desired, meta.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(existing, "dns") || existing.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "DNS NetworkPolicy name is occupied by an unowned object")
		}
		existing.Labels = objectMeta.Labels
		existing.Annotations = objectMeta.Annotations
		existing.Spec = desired.Spec
		_, err = policies.Update(ctx, existing, meta.UpdateOptions{})
		return err
	})
}

func (d *KubeDNS) waitReady(ctx context.Context, zone DNSZone) error {
	name := d.objectMeta(zone, "deployment").Name
	timeout := time.NewTimer(2 * time.Minute)
	defer timeout.Stop()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		deployment, err := d.client.AppsV1().Deployments(d.namespace).Get(ctx, name, meta.GetOptions{})
		if err != nil {
			return err
		}
		if !d.engine.owns(deployment, "dns") || deployment.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "DNS Deployment is not owned by this dink instance")
		}
		desired := int32(1)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		// AvailableReplicas alone can still be satisfied by the previous
		// ReplicaSet while a hosts update rolls out. Wait for the updated
		// ReplicaSet itself to be ready before callers publish DNS aliases.
		if deployment.Status.ObservedGeneration >= deployment.Generation &&
			deployment.Status.UpdatedReplicas >= desired &&
			deployment.Status.ReadyReplicas >= desired &&
			deployment.Status.AvailableReplicas >= desired &&
			deployment.Status.UnavailableReplicas == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return fail(504, "timed out waiting for scoped DNS resolver %s", zone.ID)
		case <-ticker.C:
		}
	}
}

func (d *KubeDNS) Sync(ctx context.Context, zone DNSZone, entries []DNSEntry) error {
	if d.engine.cfg.ReservedSlots > 0 {
		name, _, err := d.engine.resolveSlot(ctx, "dns", zone.ID)
		if err != nil {
			return err
		}

		zone.slotName = name
	}
	config, err := d.ensureConfigMap(ctx, zone, entries)
	if err != nil {
		return err
	}
	if err := d.ensureDeployment(ctx, zone); err != nil {
		return err
	}
	// Force a new CoreDNS ReplicaSet after hosts changes. This trades a little
	// churn for deterministic propagation instead of depending on reload timing.
	deployments := d.client.AppsV1().Deployments(d.namespace)
	revision := digest(config.Data["hosts"])[:16]
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		deployment, err := deployments.Get(ctx, d.objectMeta(zone, "deployment").Name, meta.GetOptions{})
		if err != nil {
			return err
		}
		if !d.engine.owns(deployment, "dns") {
			return fail(409, "refusing to update an unowned DNS Deployment")
		}
		if deployment.Spec.Template.Annotations == nil {
			deployment.Spec.Template.Annotations = map[string]string{}
		}
		if deployment.Spec.Template.Annotations["dink.io/hosts-revision"] == revision {
			return nil
		}
		deployment.Spec.Template.Annotations["dink.io/hosts-revision"] = revision
		_, err = deployments.Update(ctx, deployment, meta.UpdateOptions{})
		return err
	})
	if err != nil {
		return err
	}
	return d.waitReady(ctx, zone)
}

func (d *KubeDNS) Remove(ctx context.Context, zone DNSZone) error {
	if d.engine.cfg.ReservedSlots > 0 {
		name, exists, err := d.engine.resolveSlot(ctx, "dns", zone.ID)
		if err != nil {
			return err
		}
		if !exists {
			return nil
		}
		zone.slotName = name
	}
	for _, suffix := range []string{"deployment", "service", "policy", "config"} {
		if err := d.deleteOwned(ctx, suffix, d.objectMeta(zone, suffix).Name, zone); err != nil {
			return err
		}
	}
	return nil
}

func (d *KubeDNS) deleteOwned(ctx context.Context, kind, name string, zone DNSZone) error {
	deleteOpts := func(uid interface{}) meta.DeleteOptions {
		value := uid.(*string)
		_ = value
		return meta.DeleteOptions{}
	}
	_ = deleteOpts
	switch kind {
	case "deployment":
		value, err := d.client.AppsV1().Deployments(d.namespace).Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(value, "dns") || value.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "refusing to delete an unowned DNS Deployment")
		}
		return d.client.AppsV1().Deployments(d.namespace).Delete(ctx, name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &value.UID}})
	case "service":
		value, err := d.client.CoreV1().Services(d.namespace).Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(value, "dns") || value.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "refusing to delete an unowned DNS Service")
		}
		return d.client.CoreV1().Services(d.namespace).Delete(ctx, name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &value.UID}})
	case "policy":
		value, err := d.client.NetworkingV1().NetworkPolicies(d.namespace).Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(value, "dns") || value.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "refusing to delete an unowned DNS NetworkPolicy")
		}
		return d.client.NetworkingV1().NetworkPolicies(d.namespace).Delete(ctx, name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &value.UID}})
	case "config":
		value, err := d.client.CoreV1().ConfigMaps(d.namespace).Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !d.engine.owns(value, "dns") || value.Labels[dnsZoneLabel(zone.ID)] != "true" {
			return fail(409, "refusing to delete an unowned DNS ConfigMap")
		}
		return d.client.CoreV1().ConfigMaps(d.namespace).Delete(ctx, name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &value.UID}})
	}
	return fmt.Errorf("unknown DNS object kind %s", kind)
}

func boolPtr(value bool) *bool { return &value }

func intstrPtr(value int32) *intstr.IntOrString {
	parsed := intstr.FromInt32(value)
	return &parsed
}

func uniqueStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	sort.Strings(values)
	result := values[:0]
	previous := ""
	for i, value := range values {
		if value == "" {
			continue
		}
		if i == 0 || value != previous {
			result = append(result, value)
		}
		previous = value
	}
	return result
}
