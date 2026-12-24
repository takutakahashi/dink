package engine

import (
	"context"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

type fakeDNS struct {
	mutex   sync.Mutex
	ensured map[string]string
	synced  map[string][]DNSEntry
	calls   []string
}

func newFakeDNS() *fakeDNS {
	return &fakeDNS{ensured: map[string]string{}, synced: map[string][]DNSEntry{}}
}

func (f *fakeDNS) Ensure(_ context.Context, zone DNSZone) (string, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.ensured[zone.ID] = "10.53.0.10"
	return "10.53.0.10", nil
}

func (f *fakeDNS) Sync(_ context.Context, zone DNSZone, entries []DNSEntry) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	copied := append([]DNSEntry{}, entries...)
	f.synced[zone.ID] = copied
	f.calls = append(f.calls, zone.ID)
	return nil
}

func (f *fakeDNS) Remove(_ context.Context, zone DNSZone) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	delete(f.ensured, zone.ID)
	delete(f.synced, zone.ID)
	return nil
}

func (f *fakeDNS) entries(zone DNSZone) []DNSEntry {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return append([]DNSEntry{}, f.synced[zone.ID]...)
}

type fakeRuntime struct{}

func (fakeRuntime) Logs(context.Context, string, types.UID, string, LogOptions) (io.ReadCloser, error) {
	return io.NopCloser(&emptyReader{}), nil
}
func (fakeRuntime) Attach(context.Context, AttachRequest) error    { return nil }
func (fakeRuntime) Exec(context.Context, ExecRequest) (int, error) { return 0, nil }

type emptyReader struct{}

func (*emptyReader) Read([]byte) (int, error) { return 0, io.EOF }

type fakePublisher struct{ port int }

func (fakePublisher) Close() error { return nil }

func (p fakePublisher) HostPort() int { return p.port }

type fakePorts struct{}

func (fakePorts) Publish(_ context.Context, _ string, _ types.UID, _ string, hostPort, _ int) (Publisher, error) {
	return fakePublisher{port: hostPort}, nil
}

func newTestEngine(t *testing.T, mutate func(*Config)) (*Engine, *fake.Clientset, *fakeDNS) {
	t.Helper()
	cfg := Config{
		Namespace: "test-ns", Scope: "scope-a", DNSDomain: "dink.local", ClusterDomain: "cluster.local", VolumeSize: "1Gi",
		ClusterDNSNamespace: "kube-system",
	}
	if mutate != nil {
		mutate(&cfg)
	}
	client := fake.NewSimpleClientset()
	root := &core.ConfigMap{ObjectMeta: meta.ObjectMeta{
		Name: generatedName("instance", cfg.Scope), UID: types.UID("root-" + cfg.Scope),
		Labels:      map[string]string{baseLabel: "true", kindLabel: "instance", scopeHashLabel: digest(cfg.Scope)[:16]},
		Annotations: map[string]string{"dink.io/scope": cfg.Scope},
	}}
	if _, err := client.CoreV1().ConfigMaps(cfg.Namespace).Create(context.Background(), root, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	dns := newFakeDNS()
	roots, err := openBindRoots(cfg.BindRoots)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBindRoots(roots) })
	e := &Engine{
		client: client, namespace: cfg.Namespace, scope: cfg.Scope, root: root, ctx: context.Background(), cfg: cfg,
		runtime: fakeRuntime{}, dns: dns, ports: fakePorts{}, logf: t.Logf,
		mux: http.NewServeMux(), streams: map[string][]io.Closer{}, publishers: map[string][]Publisher{}, events: map[chan Event]struct{}{},
		bindRoots: roots,
	}
	return e, client, dns
}

func (e *Engine) testContainer(t *testing.T, id, name string, networks []networkAttachment, podIP string) ContainerRecord {
	t.Helper()
	c := ContainerRecord{ID: id, Name: name, Created: time.Now().UTC(), Networks: networks, Config: ContainerConfig{Image: "busybox:1.37"}}
	if _, err := e.store(context.Background(), "container", name, c); err != nil {
		t.Fatal(err)
	}
	if podIP != "" {
		pod := &core.Pod{ObjectMeta: e.metadata("pod", id)}
		pod.Labels[containerLabel] = shortID(id)
		pod.Status.PodIP = podIP
		pod.Status.Phase = core.PodRunning
		if _, err := e.client.CoreV1().Pods(e.namespace).Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func (e *Engine) testSetPodIP(t *testing.T, id, ip string) {
	t.Helper()
	pod, err := e.client.CoreV1().Pods(e.namespace).Get(context.Background(), e.metadata("pod", id).Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.PodIP = ip
	if _, err := e.client.CoreV1().Pods(e.namespace).UpdateStatus(context.Background(), pod, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func entryNames(entries []DNSEntry, ip string) []string {
	for _, entry := range entries {
		if entry.IP == ip {
			return entry.Names
		}
	}
	return nil
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func newTestEngineClient(t *testing.T) *fake.Clientset {
	t.Helper()
	return fake.NewSimpleClientset()
}

func createPVCTestObject(t *testing.T, client *fake.Clientset, name string, uid types.UID) {
	t.Helper()
	pvc := &core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "test-ns", UID: uid}}
	if _, err := client.CoreV1().PersistentVolumeClaims("test-ns").Create(context.Background(), pvc, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}
