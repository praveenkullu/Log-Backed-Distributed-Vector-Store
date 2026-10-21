package metrics

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestServeExposesRegisteredMetrics(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0") // test-only; services bind VS_METRICS_ADDR
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	reg := NewRegistry()
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: ShardLiveCount})
	reg.MustRegister(g)
	g.Set(42)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := Serve(ctx, addr, reg); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), ShardLiveCount+" 42") {
		t.Fatalf("scrape missing %s 42:\n%s", ShardLiveCount, body)
	}
}

func TestServeBadAddressFailsAtStartup(t *testing.T) {
	if err := Serve(context.Background(), "not-an-address", NewRegistry()); err == nil {
		t.Fatal("want error for an unbindable address")
	}
}
