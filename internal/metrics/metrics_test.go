package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRegistryConcurrentAndPrometheusOutput(t *testing.T) {
	reg := NewRegistry()

	const workers = 16
	const iters = 100

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				reg.AddOriginBytes(10)
				reg.AddL2EgressBytes(20)
				reg.AddP2PBytes(30)
				reg.IncL1CASHit()
				if j%4 == 0 {
					reg.IncL1CASMiss()
				}
				reg.IncL2CacheHit()
				if j%10 == 0 {
					reg.IncSingleflightLeader()
				} else {
					reg.IncSingleflightFollower()
				}
				reg.AddQoSLaneBytes("P0", 100)
				reg.AddQoSLaneBytes("P1", 200)
				reg.AddQoSLaneBytes("P2", 300)
				reg.IncQoSLaneThrottle("P2")
				if j%20 == 0 {
					reg.IncQoSLaneRejection("P2")
				}
				reg.ObserveLatency("p0", 15*time.Millisecond)
				reg.ObserveLatency("fetch", 120*time.Millisecond)
			}
		}(i)
	}
	wg.Wait()

	totalOps := int64(workers * iters)
	snap := reg.Snapshot()
	if snap.OriginBytes != totalOps*10 {
		t.Fatalf("OriginBytes: got %d, want %d", snap.OriginBytes, totalOps*10)
	}
	if snap.L2EgressBytes != totalOps*20 {
		t.Fatalf("L2EgressBytes: got %d, want %d", snap.L2EgressBytes, totalOps*20)
	}
	if snap.P2PBytes != totalOps*30 {
		t.Fatalf("P2PBytes: got %d, want %d", snap.P2PBytes, totalOps*30)
	}
	if snap.L1CASHits != totalOps {
		t.Fatalf("L1CASHits: got %d, want %d", snap.L1CASHits, totalOps)
	}
	if snap.L1CASMisses != totalOps/4 {
		t.Fatalf("L1CASMisses: got %d, want %d", snap.L1CASMisses, totalOps/4)
	}
	if snap.QoSLanes["P2"].Throttles != totalOps {
		t.Fatalf("P2 throttles: got %d, want %d", snap.QoSLanes["P2"].Throttles, totalOps)
	}
	if snap.QoSLanes["P2"].Rejections != totalOps/20 {
		t.Fatalf("P2 rejections: got %d, want %d", snap.QoSLanes["P2"].Rejections, totalOps/20)
	}

	// Serve via HTTP handler at /metrics and verify Prometheus exposition output.
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status: got %d, want 200", rec.Code)
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.Contains(ct, "text/plain") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}

	body := rec.Body.String()
	expectedLines := []string{
		"smartgit_origin_bytes_total 16000",
		"smartgit_l2_egress_bytes_total 32000",
		"smartgit_p2p_bytes_total 48000",
		"smartgit_l1_cas_hits_total 1600",
		"smartgit_l1_cas_misses_total 400",
		"smartgit_l1_cas_hit_ratio 0.8",
		"smartgit_singleflight_leaders_total 160",
		"smartgit_singleflight_followers_total 1440",
		"smartgit_singleflight_coalesce_ratio 10",
		`smartgit_qos_lane_bytes_total{lane="P0"} 160000`,
		`smartgit_qos_lane_bytes_total{lane="P1"} 320000`,
		`smartgit_qos_lane_bytes_total{lane="P2"} 480000`,
		`smartgit_qos_lane_throttles_total{lane="P2"} 1600`,
		`smartgit_qos_lane_rejections_total{lane="P2"} 80`,
		`smartgit_request_duration_seconds_bucket{op="p0",le="0.025"} 1600`,
		`smartgit_request_duration_seconds_bucket{op="p0",le="+Inf"} 1600`,
		`smartgit_request_duration_seconds_count{op="p0"} 1600`,
		`smartgit_request_duration_seconds_bucket{op="fetch",le="0.25"} 1600`,
		`smartgit_request_duration_seconds_count{op="fetch"} 1600`,
	}

	for _, line := range expectedLines {
		if !strings.Contains(body, line) {
			t.Fatalf("expected /metrics output to contain %q\nfull output:\n%s", line, body)
		}
	}
}
