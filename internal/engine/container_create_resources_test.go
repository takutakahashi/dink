package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestValidateContainerConfigRejectsUnsupportedCreateResourceFields(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	zeroPids := int64(0)
	cases := []struct {
		name   string
		host   HostConfig
		fields []string
	}{
		{name: "memory reservation", host: HostConfig{MemoryReservation: 32 << 20}, fields: []string{"MemoryReservation"}},
		{name: "memory swap", host: HostConfig{MemorySwap: 128 << 20}, fields: []string{"MemorySwap"}},
		{name: "memory swappiness", host: HostConfig{MemorySwappiness: int64Ptr(0)}, fields: []string{"MemorySwappiness"}},
		{name: "kernel memory", host: HostConfig{KernelMemory: 32 << 20}, fields: []string{"KernelMemory"}},
		{name: "kernel memory tcp", host: HostConfig{KernelMemoryTCP: 16 << 20}, fields: []string{"KernelMemoryTCP"}},
		{name: "cpu shares", host: HostConfig{CpuShares: 512}, fields: []string{"CpuShares"}},
		{name: "cpu quota", host: HostConfig{CpuQuota: 50_000}, fields: []string{"CpuQuota"}},
		{name: "cpu period", host: HostConfig{CpuPeriod: 100_000}, fields: []string{"CpuPeriod"}},
		{name: "cpu realtime period", host: HostConfig{CpuRealtimePeriod: 1_000_000}, fields: []string{"CpuRealtimePeriod"}},
		{name: "cpu realtime runtime", host: HostConfig{CpuRealtimeRuntime: 500_000}, fields: []string{"CpuRealtimeRuntime"}},
		{name: "cpu count", host: HostConfig{CpuCount: 2}, fields: []string{"CpuCount"}},
		{name: "cpu percent", host: HostConfig{CpuPercent: 50}, fields: []string{"CpuPercent"}},
		{name: "cpuset cpus", host: HostConfig{CpusetCpus: "0-1"}, fields: []string{"CpusetCpus"}},
		{name: "cpuset mems", host: HostConfig{CpusetMems: "0"}, fields: []string{"CpusetMems"}},
		{name: "cgroup parent", host: HostConfig{CgroupParent: "dink-e2e"}, fields: []string{"CgroupParent"}},
		{name: "pids limit", host: HostConfig{PidsLimit: int64Ptr(100)}, fields: []string{"PidsLimit"}},
		{name: "blkio weight", host: HostConfig{BlkioWeight: 500}, fields: []string{"BlkioWeight"}},
		{
			name:   "blkio weight device",
			host:   HostConfig{BlkioWeightDevice: []json.RawMessage{json.RawMessage(`{"Path":"/dev/sda","Weight":500}`)}},
			fields: []string{"BlkioWeightDevice"},
		},
		{
			name:   "blkio read bps",
			host:   HostConfig{BlkioDeviceReadBps: []json.RawMessage{json.RawMessage(`{"Path":"/dev/sda","Rate":1048576}`)}},
			fields: []string{"BlkioDeviceReadBps"},
		},
		{
			name:   "blkio write bps",
			host:   HostConfig{BlkioDeviceWriteBps: []json.RawMessage{json.RawMessage(`{"Path":"/dev/sda","Rate":1048576}`)}},
			fields: []string{"BlkioDeviceWriteBps"},
		},
		{
			name:   "blkio read iops",
			host:   HostConfig{BlkioDeviceReadIOps: []json.RawMessage{json.RawMessage(`{"Path":"/dev/sda","Rate":100}`)}},
			fields: []string{"BlkioDeviceReadIOps"},
		},
		{
			name:   "blkio write iops",
			host:   HostConfig{BlkioDeviceWriteIOps: []json.RawMessage{json.RawMessage(`{"Path":"/dev/sda","Rate":100}`)}},
			fields: []string{"BlkioDeviceWriteIOps"},
		},
		{name: "io maximum iops", host: HostConfig{IOMaximumIOps: 1000}, fields: []string{"IOMaximumIOps"}},
		{name: "io maximum bandwidth", host: HostConfig{IOMaximumBandwidth: 1 << 20}, fields: []string{"IOMaximumBandwidth"}},
		{
			name: "combined fields",
			host: HostConfig{
				NanoCPUs: 1_000_000_000, Memory: 64 << 20,
				CpuShares: 512, MemoryReservation: 32 << 20, MemorySwappiness: int64Ptr(0),
				CgroupParent: "dink-e2e", PidsLimit: int64Ptr(100),
			},
			fields: []string{"CgroupParent", "CpuShares", "MemoryReservation", "MemorySwappiness", "PidsLimit"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ContainerConfig{Image: "busybox:1.37", HostConfig: tc.host}
			err := engine.validateContainerConfig(context.Background(), &cfg)
			if err == nil || statusOf(err) != http.StatusNotImplemented {
				t.Fatalf("validateContainerConfig() error = %v, want an explicit 501", err)
			}
			for _, field := range tc.fields {
				if !strings.Contains(err.Error(), field) {
					t.Fatalf("rejection does not name %s: %v", field, err)
				}
			}
		})
	}

	// A zero or negative PidsLimit is Docker's unlimited value, not a limit.
	negativePids := int64(-1)
	for _, limit := range []*int64{&zeroPids, &negativePids} {
		cfg := ContainerConfig{Image: "busybox:1.37", HostConfig: HostConfig{PidsLimit: limit}}
		if err := engine.validateContainerConfig(context.Background(), &cfg); err != nil {
			t.Fatalf("PidsLimit=%d must be accepted as unlimited: %v", *limit, err)
		}
	}
}

func TestValidateContainerConfigAcceptsSupportedCreateResources(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	cfg := ContainerConfig{
		Image: "busybox:1.37",
		HostConfig: HostConfig{
			NanoCPUs: 1_000_000_000, Memory: 64 << 20,
			PidsLimit: int64Ptr(0), OomKillDisable: boolPtr(false),
		},
	}
	if err := engine.validateContainerConfig(context.Background(), &cfg); err != nil {
		t.Fatalf("supported create resources were rejected: %v", err)
	}
	if _, err := containerResourcesFromHostConfig(cfg.HostConfig); err != nil {
		t.Fatalf("containerResourcesFromHostConfig() rejected supported resources: %v", err)
	}
}

func TestValidateContainerConfigAcceptsDockerCreateResourceDefaults(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	swappiness := int64(-1)
	zeroPids := int64(0)
	cfg := ContainerConfig{
		Image: "busybox:1.37",
		HostConfig: HostConfig{
			NanoCPUs: 1_000_000_000, Memory: 64 << 20,
			MemorySwap: 0, MemorySwappiness: &swappiness, PidsLimit: &zeroPids,
			BlkioWeightDevice:    []json.RawMessage{},
			BlkioDeviceReadBps:   []json.RawMessage{},
			BlkioDeviceWriteBps:  []json.RawMessage{},
			BlkioDeviceReadIOps:  []json.RawMessage{},
			BlkioDeviceWriteIOps: []json.RawMessage{},
		},
	}
	if err := engine.validateContainerConfig(context.Background(), &cfg); err != nil {
		t.Fatalf("Docker default resource sentinels were rejected: %v", err)
	}
	if fields := unsupportedCreateResourceFields(cfg.HostConfig); len(fields) != 0 {
		t.Fatalf("default sentinels were classified as unsupported: %v", fields)
	}
}

func TestCreateContainerUnsupportedResourcesLeaveNoRecord(t *testing.T) {
	engine, _, _ := newTestEngine(t, nil)
	body := `{"Image":"busybox:1.37","HostConfig":{"NanoCpus":1000000000,"Memory":67108864,"CpuShares":512,"PidsLimit":100}}`
	request := httptest.NewRequest(http.MethodPost, "/containers/create?name=create-resource-reject", strings.NewReader(body))
	err := engine.createContainer(httptest.NewRecorder(), request)
	if err == nil || statusOf(err) != http.StatusNotImplemented {
		t.Fatalf("createContainer() error = %v, want an explicit 501", err)
	}
	if !strings.Contains(err.Error(), "CpuShares") || !strings.Contains(err.Error(), "PidsLimit") {
		t.Fatalf("rejection did not name every unsupported field: %v", err)
	}
	records, listErr := engine.records(context.Background(), "container")
	if listErr != nil {
		t.Fatal(listErr)
	}
	if len(records) != 0 {
		t.Fatalf("rejected create left container records: %#v", records)
	}
}
