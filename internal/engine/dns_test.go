package engine

import (
	"context"
	"strings"
	"testing"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"
)

func corefileBlock(t *testing.T, corefile, zone string) string {
	t.Helper()
	header := zone + ":53 {"
	start := strings.Index(corefile, header)
	if start < 0 {
		t.Fatalf("Corefile has no %q server block:\n%s", zone, corefile)
	}
	depth := 0
	for i := start; i < len(corefile); i++ {
		switch corefile[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return corefile[start : i+1]
			}
		}
	}
	t.Fatalf("Corefile server block %q is unterminated:\n%s", zone, corefile)
	return ""
}

func TestCorefileServesPrivateAliasesBeforeAnyDenial(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	corefile := NewKubeDNS(engine, nil, engine.namespace).corefile()

	// CoreDNS v1.11.3 plugin.cfg evaluates template before hosts. A template in
	// the same server block as hosts therefore hides every alias, which is what
	// live k3s exposed. dink.local must have its own authoritative hosts block.
	private := corefileBlock(t, corefile, "dink.local")
	if !strings.Contains(private, "hosts /etc/coredns/hosts") {
		t.Fatalf("dink.local block does not serve hosts:\n%s", private)
	}
	if strings.Contains(private, "template ") {
		t.Fatalf("dink.local block contains a template that would precede hosts:\n%s", private)
	}
	if strings.Contains(private, "forward ") {
		t.Fatalf("dink.local block must not forward unknown private names:\n%s", private)
	}

	cluster := corefileBlock(t, corefile, "cluster.local")
	if !strings.Contains(cluster, "template ANY ANY cluster.local") || !strings.Contains(cluster, "rcode NXDOMAIN") {
		t.Fatalf("cluster.local block does not deny cluster DNS:\n%s", cluster)
	}
	if strings.Contains(cluster, "forward ") {
		t.Fatalf("cluster.local denial block must not forward:\n%s", cluster)
	}

	defaultBlock := corefileBlock(t, corefile, ".")
	if strings.Contains(defaultBlock, "template ") {
		t.Fatalf("default block must leave private zones to their own server blocks:\n%s", defaultBlock)
	}
}

func TestDNSEnsurePreservesHostsUntilSyncReplacesThem(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	dns := NewKubeDNS(engine, client, engine.namespace)
	zone := DNSZone{ID: "zone-a", NetworkIDs: []string{"net-a"}}
	ctx := context.Background()

	if _, err := dns.ensureConfigMap(ctx, zone, []DNSEntry{{IP: "10.0.0.2", Names: []string{"web"}}}); err != nil {
		t.Fatal(err)
	}
	// Ensure runs on every container start, before that container has an IP.
	// It must not erase aliases owned by other containers in the same zone.
	if _, err := dns.ensureConfigMap(ctx, zone, nil); err != nil {
		t.Fatal(err)
	}
	config, err := client.CoreV1().ConfigMaps(engine.namespace).Get(ctx, dns.objectMeta(zone, "config").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(config.Data["hosts"], "web") || !strings.Contains(config.Data["hosts"], "web.dink.local") {
		t.Fatalf("Ensure erased existing DNS aliases: %q", config.Data["hosts"])
	}

	// A real Sync with an empty non-nil entry set still clears removed peers.
	if _, err := dns.ensureConfigMap(ctx, zone, []DNSEntry{}); err != nil {
		t.Fatal(err)
	}
	config, err = client.CoreV1().ConfigMaps(engine.namespace).Get(ctx, dns.objectMeta(zone, "config").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(config.Data["hosts"], "web") {
		t.Fatalf("Sync did not clear removed DNS aliases: %q", config.Data["hosts"])
	}
}

func TestDNSEnsureConfigMapRetriesAnOwnedConflictThenReconciles(t *testing.T) {
	engine, client, _ := newTestEngine(t, nil)
	dns := NewKubeDNS(engine, client, engine.namespace)
	zone := DNSZone{ID: "zone-conflict", NetworkIDs: []string{"net-conflict"}}
	ctx := context.Background()

	if _, err := dns.ensureConfigMap(ctx, zone, []DNSEntry{{IP: "10.0.0.2", Names: []string{"web"}}}); err != nil {
		t.Fatal(err)
	}

	conflicts := 0
	client.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		update, ok := action.(ktesting.UpdateAction)
		if !ok {
			return false, nil, nil
		}
		object, ok := update.GetObject().(*core.ConfigMap)
		if !ok || object.Name != dns.objectMeta(zone, "config").Name {
			return false, nil, nil
		}
		if conflicts == 0 {
			conflicts++
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Resource: "configmaps"}, object.Name, nil,
			)
		}
		return false, nil, nil
	})

	if _, err := dns.ensureConfigMap(ctx, zone, []DNSEntry{{IP: "10.0.0.3", Names: []string{"api"}}}); err != nil {
		t.Fatalf("ensureConfigMap did not retry an owned resourceVersion conflict: %v", err)
	}
	if conflicts != 1 {
		t.Fatalf("forced conflicts = %d, want 1", conflicts)
	}
	config, err := client.CoreV1().ConfigMaps(engine.namespace).Get(ctx, dns.objectMeta(zone, "config").Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(config.Data["hosts"], "api") || strings.Contains(config.Data["hosts"], "web") {
		t.Fatalf("retry did not reconcile the owned ConfigMap hosts: %q", config.Data["hosts"])
	}
	if !engine.owns(config, "dns") {
		t.Fatal("reconciled ConfigMap lost dink ownership")
	}
}

func TestCorefileUsesConfiguredDNSDomains(t *testing.T) {
	engine, _, _ := newTestEngine(t, func(cfg *Config) {
		cfg.DNSDomain = "proof.dink.test"
		cfg.ClusterDomain = "isolated.cluster.test"
	})
	dns := NewKubeDNS(engine, nil, engine.namespace)
	corefile := dns.corefile()

	private := corefileBlock(t, corefile, "proof.dink.test")
	if !strings.Contains(private, "hosts /etc/coredns/hosts") {
		t.Fatalf("configured private domain block does not serve hosts:\n%s", private)
	}
	if strings.Contains(private, "template ") || strings.Contains(private, "forward ") {
		t.Fatalf("configured private domain block must be authoritative only:\n%s", private)
	}

	cluster := corefileBlock(t, corefile, "isolated.cluster.test")
	if !strings.Contains(cluster, "template ANY ANY isolated.cluster.test") || !strings.Contains(cluster, "rcode NXDOMAIN") {
		t.Fatalf("configured cluster domain block does not deny the zone:\n%s", cluster)
	}
	if strings.Contains(cluster, "forward ") {
		t.Fatalf("configured cluster domain denial block must not forward:\n%s", cluster)
	}
	if strings.Contains(cluster, "hosts /etc/coredns/hosts") {
		t.Fatalf("configured cluster domain block must not serve private aliases:\n%s", cluster)
	}

	hosts := dns.hosts([]DNSEntry{{IP: "10.0.0.7", Names: []string{"web"}}})
	if !strings.Contains(hosts, "10.0.0.7 web web.proof.dink.test") {
		t.Fatalf("hosts did not use the configured private domain: %q", hosts)
	}
	if strings.Contains(hosts, "proof.dink.test.") {
		t.Fatalf("hosts retained a trailing dot in the configured private domain: %q", hosts)
	}
}
