package main

import (
	"math"
	"testing"

	restclient "k8s.io/client-go/rest"
)

func TestApplyKubeRateLimits(t *testing.T) {
	config := &restclient.Config{QPS: 5, Burst: 10}
	if err := applyKubeRateLimits(config, 50, 100); err != nil {
		t.Fatalf("applyKubeRateLimits: %v", err)
	}
	if config.QPS != 50 || config.Burst != 100 {
		t.Fatalf("rate limits are QPS=%v Burst=%d, want 50/100", config.QPS, config.Burst)
	}

	for _, test := range []struct {
		name   string
		config *restclient.Config
		qps    float64
		burst  int
	}{
		{name: "missing config", qps: 1, burst: 1},
		{name: "zero qps", config: &restclient.Config{}, qps: 0, burst: 1},
		{name: "negative qps", config: &restclient.Config{}, qps: -1, burst: 1},
		{name: "nan qps", config: &restclient.Config{}, qps: math.NaN(), burst: 1},
		{name: "infinite qps", config: &restclient.Config{}, qps: math.Inf(1), burst: 1},
		{name: "zero burst", config: &restclient.Config{}, qps: 1, burst: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := applyKubeRateLimits(test.config, test.qps, test.burst); err == nil {
				t.Fatal("expected invalid rate limits to be rejected")
			}
		})
	}
}
