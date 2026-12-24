package engine

import (
	"context"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/types"
)

type allocatedPublisher struct {
	mu     sync.Mutex
	port   int
	closed bool
}

func (p *allocatedPublisher) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return nil
}

func (p *allocatedPublisher) HostPort() int { return p.port }

func (p *allocatedPublisher) wasClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

type allocationRequest struct {
	hostIP   string
	hostPort int
}

type allocatingPorts struct {
	mu       sync.Mutex
	next     int
	requests []allocationRequest
	failAt   int
	created  []*allocatedPublisher
}

func (p *allocatingPorts) Publish(_ context.Context, _ string, _ types.UID, hostIP string, hostPort, _ int) (Publisher, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests = append(p.requests, allocationRequest{hostIP: hostIP, hostPort: hostPort})
	if p.failAt > 0 && len(p.requests) == p.failAt {
		return nil, fail(409, "cannot reserve published port")
	}
	if hostPort == 0 {
		hostPort = p.next
		p.next++
	}
	publisher := &allocatedPublisher{port: hostPort}
	p.created = append(p.created, publisher)
	return publisher, nil
}

func TestBareTargetPortsAllocateAtomicallyAndPersistEffectiveBindings(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	ports := &allocatingPorts{next: 32001}
	engine.ports = ports
	c := engine.testContainer(t, "container-ports", "ports", nil, "10.1.0.2")
	c.Config.HostConfig.PortBindings = map[string][]PortBinding{
		"8080/tcp": {{HostIP: ""}},
		"8081/tcp": {{HostIP: "127.0.0.1"}},
	}
	record, _, err := engine.findContainer(context.Background(), c.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.updateRecord(context.Background(), record, c); err != nil {
		t.Fatal(err)
	}
	pod, err := engine.pod(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.publishContainerPorts(context.Background(), c.ID, pod); err != nil {
		t.Fatal(err)
	}
	_, stored, err := engine.findContainer(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := stored.Config.HostConfig.PortBindings["8080/tcp"][0].HostPort; got != "" {
		t.Fatalf("user-requested HostConfig.PortBindings was rewritten: %q", got)
	}
	if got := stored.PublishedPorts["8080/tcp"][0].HostPort; got != "32001" {
		t.Fatalf("effective allocation = %q, want 32001", got)
	}
	if got := stored.PublishedPorts["8081/tcp"][0].HostPort; got != "32002" {
		t.Fatalf("effective loopback allocation = %q, want 32002", got)
	}
	if got := stored.PublishedPorts["8080/tcp"][0].HostIP; got != "0.0.0.0" {
		t.Fatalf("default effective host IP = %q, want 0.0.0.0", got)
	}
	view, err := engine.inspectContainer(context.Background(), stored)
	if err != nil {
		t.Fatal(err)
	}
	network := view["NetworkSettings"].(object)
	published := network["Ports"].(map[string][]object)
	if got := published["8080/tcp"][0]["HostPort"]; got != "32001" {
		t.Fatalf("inspect NetworkSettings.Ports = %#v", published)
	}
	summary := portsSummary(stored.PublishedPorts)
	if len(summary) != 2 || summary[0]["PrivatePort"] != 8080 || summary[0]["PublicPort"] != 32001 {
		t.Fatalf("docker ps port summary = %#v", summary)
	}

	// A restart must reuse the effective port rather than allocate a new one.
	if err := engine.publishContainerPorts(context.Background(), c.ID, pod); err != nil {
		t.Fatal(err)
	}
	ports.mu.Lock()
	reused := append([]allocationRequest{}, ports.requests[2:]...)
	ports.mu.Unlock()
	if len(reused) != 2 || reused[0].hostPort != 32001 || reused[1].hostPort != 32002 {
		t.Fatalf("restart did not request the previous effective ports: %#v", reused)
	}
}

func TestEphemeralPortFailureLeavesNoAllocationOrPublisher(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	ports := &allocatingPorts{next: 32100, failAt: 2}
	engine.ports = ports
	c := engine.testContainer(t, "container-port-fail", "port-fail", nil, "10.1.0.2")
	c.Config.HostConfig.PortBindings = map[string][]PortBinding{
		"8080/tcp": {{}},
		"8081/tcp": {{}},
	}
	record, _, err := engine.findContainer(context.Background(), c.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.updateRecord(context.Background(), record, c); err != nil {
		t.Fatal(err)
	}
	pod, err := engine.pod(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.publishContainerPorts(context.Background(), c.ID, pod); err == nil {
		t.Fatal("expected the second allocation to fail")
	}
	_, stored, err := engine.findContainer(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.PublishedPorts) != 0 {
		t.Fatalf("failed start persisted partial allocations: %#v", stored.PublishedPorts)
	}
	ports.mu.Lock()
	created := append([]*allocatedPublisher{}, ports.created...)
	ports.mu.Unlock()
	if len(created) != 1 || !created[0].wasClosed() {
		t.Fatalf("publisher created before the failure was not closed: %#v", created)
	}
	engine.pubMu.Lock()
	remaining := engine.publishers[c.ID]
	engine.pubMu.Unlock()
	if len(remaining) != 0 {
		t.Fatalf("failed start retained publishers: %d", len(remaining))
	}
}

func TestBareTargetPortValidationAllowsEmptyHostPort(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	config := &ContainerConfig{HostConfig: HostConfig{PortBindings: map[string][]PortBinding{
		"8080/tcp": {{HostIP: ""}},
		"8081/tcp": {{HostIP: "127.0.0.1", HostPort: ""}},
	}}}
	if err := engine.validateContainerConfig(context.Background(), config); err != nil {
		t.Fatalf("empty HostPort should request ephemeral allocation: %v", err)
	}
	config.HostConfig.PortBindings["8080/tcp"] = []PortBinding{{HostPort: "not-a-port"}}
	if err := engine.validateContainerConfig(context.Background(), config); err == nil {
		t.Fatal("non-numeric HostPort must be rejected")
	}
}
