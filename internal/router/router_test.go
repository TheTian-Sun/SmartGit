package router

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"time"
)

// TC-ROUTER-01: 5 L2 Edge nodes, 30 repos; Zipf traffic sends 85% to 3 hot repos.
// Assert:
// - The 3 hot repos auto-promote to TierHot and distribute evenly across ALL 5 nodes (deviation < 15%).
// - The remaining 27 cold repos stay TierCold and route strictly to their 2 consistent-hash replica nodes.
func TestTC_ROUTER_01_HotPromotionAndColdConsistentHash(t *testing.T) {
	r := NewTieredRouter(Config{
		Window:            60 * time.Second,
		Buckets:           12,
		HotTopK:           5,
		HotShareThreshold: 0.10,
		ColdReplicas:      2,
		VirtualNodes:      150,
		AutoEvaluateEvery: 100,
	})

	nodes := []string{"edge-1", "edge-2", "edge-3", "edge-4", "edge-5"}
	for _, n := range nodes {
		r.AddNode(n)
	}

	hotRepos := []string{"repo-hot-1", "repo-hot-2", "repo-hot-3"}
	coldRepos := make([]string, 27)
	for i := range coldRepos {
		coldRepos[i] = fmt.Sprintf("repo-cold-%02d", i+1)
	}

	// Pour 10,000 accesses: 85% (8,500) to the 3 hot repos, 15% (1,500) across the 27 cold repos.
	for i := 0; i < 8500; i++ {
		repo := hotRepos[i%len(hotRepos)]
		r.RecordAccess(repo, 64*1024)
	}
	for i := 0; i < 1500; i++ {
		repo := coldRepos[i%len(coldRepos)]
		r.RecordAccess(repo, 16*1024)
	}

	// Verify automatic promotion already detected the 3 hot repos (and confirm with EvaluateHotRepos).
	promoted := r.EvaluateHotRepos()
	if len(promoted) != 3 {
		t.Fatalf("expected 3 hot repos, got %d: %v", len(promoted), promoted)
	}
	for _, hr := range hotRepos {
		if r.TierOf(hr) != TierHot {
			t.Fatalf("expected %s to be TierHot, got %v", hr, r.TierOf(hr))
		}
	}
	for _, cr := range coldRepos {
		if r.TierOf(cr) != TierCold {
			t.Fatalf("expected %s to be TierCold, got %v", cr, r.TierOf(cr))
		}
	}

	// Hot repos must spread evenly across ALL 5 Edge nodes (deviation < 15%).
	const hotQueries = 1000
	for _, hr := range hotRepos {
		counts := make(map[string]int, len(nodes))
		for i := 0; i < hotQueries; i++ {
			node, tier, err := r.Route(hr)
			if err != nil {
				t.Fatalf("Route(%s) error: %v", hr, err)
			}
			if tier != TierHot {
				t.Fatalf("Route(%s) tier=%v, want TierHot", hr, tier)
			}
			counts[node]++
		}
		if len(counts) != 5 {
			t.Fatalf("hot repo %s reached only %d/5 nodes: %v", hr, len(counts), counts)
		}
		expected := float64(hotQueries) / float64(len(nodes))
		for _, n := range nodes {
			dev := math.Abs(float64(counts[n])-expected) / expected
			if dev >= 0.15 {
				t.Fatalf("hot repo %s node %s count=%d deviates %.1f%% from %.1f (want < 15%%)",
					hr, n, counts[n], dev*100, expected)
			}
		}
	}

	// Cold repos must strictly route to exactly 2 consistent-hash Edge nodes.
	for _, cr := range coldRepos {
		replicas, tier, err := r.Replicas(cr)
		if err != nil {
			t.Fatalf("Replicas(%s) error: %v", cr, err)
		}
		if tier != TierCold || len(replicas) != 2 {
			t.Fatalf("cold repo %s expected TierCold with 2 replicas, got tier=%v replicas=%v", cr, tier, replicas)
		}
		allowed := map[string]bool{replicas[0]: true, replicas[1]: true}

		counts := make(map[string]int)
		for i := 0; i < 100; i++ {
			node, rtier, err := r.Route(cr)
			if err != nil {
				t.Fatalf("Route(%s) error: %v", cr, err)
			}
			if rtier != TierCold {
				t.Fatalf("Route(%s) expected TierCold, got %v", cr, rtier)
			}
			if !allowed[node] {
				t.Fatalf("cold repo %s routed to unexpected node %s (allowed: %v)", cr, node, replicas)
			}
			counts[node]++
		}
		if len(counts) != 2 || counts[replicas[0]] != 50 || counts[replicas[1]] != 50 {
			t.Fatalf("cold repo %s not balanced across 2 replicas: %v", cr, counts)
		}
	}
}

// TC-ROUTER-02: Graceful node removal — hot repos rebalance evenly across remaining 4 nodes;
// cold repos ONLY remap those whose 2-replica set included the removed node; unaffected cold repos keep identical replicas.
func TestTC_ROUTER_02_GracefulNodeRemoval(t *testing.T) {
	r := NewTieredRouter(Config{
		HotTopK:           3,
		HotShareThreshold: 0.15,
		ColdReplicas:      2,
		VirtualNodes:      150,
	})

	nodes := []string{"edge-1", "edge-2", "edge-3", "edge-4", "edge-5"}
	for _, n := range nodes {
		r.AddNode(n)
	}

	hotRepo := "repo-hot-main"
	for i := 0; i < 500; i++ {
		r.RecordAccess(hotRepo, 1024*1024)
	}
	coldRepos := make([]string, 40)
	for i := range coldRepos {
		coldRepos[i] = fmt.Sprintf("repo-cold-%02d", i+1)
		r.RecordAccess(coldRepos[i], 1024)
	}
	r.EvaluateHotRepos()

	// Snapshot cold repo replicas BEFORE removing edge-3.
	beforeReplicas := make(map[string][]string, len(coldRepos))
	for _, cr := range coldRepos {
		reps, tier, err := r.Replicas(cr)
		if err != nil || tier != TierCold || len(reps) != 2 {
			t.Fatalf("unexpected pre-removal state for %s: tier=%v reps=%v err=%v", cr, tier, reps, err)
		}
		beforeReplicas[cr] = reps
	}

	removedNode := "edge-3"
	r.RemoveNode(removedNode)

	remainingNodes := r.Nodes()
	if len(remainingNodes) != 4 {
		t.Fatalf("expected 4 remaining nodes, got %v", remainingNodes)
	}

	// Hot repo must now balance evenly across the 4 remaining nodes and never hit removedNode.
	counts := make(map[string]int)
	for i := 0; i < 400; i++ {
		node, tier, err := r.Route(hotRepo)
		if err != nil {
			t.Fatalf("Route(%s) after removal failed: %v", hotRepo, err)
		}
		if tier != TierHot {
			t.Fatalf("expected TierHot, got %v", tier)
		}
		if node == removedNode {
			t.Fatalf("routed to removed node %s", removedNode)
		}
		counts[node]++
	}
	for _, n := range remainingNodes {
		if counts[n] != 100 {
			t.Fatalf("hot repo not evenly redistributed across remaining 4 nodes: %v", counts)
		}
	}

	// Cold repos: unaffected repos MUST keep exact same 2 replicas; affected repos replace only removedNode.
	affectedCount := 0
	unaffectedCount := 0
	for _, cr := range coldRepos {
		oldReps := beforeReplicas[cr]
		newReps, tier, err := r.Replicas(cr)
		if err != nil || tier != TierCold || len(newReps) != 2 {
			t.Fatalf("unexpected post-removal state for %s: tier=%v reps=%v err=%v", cr, tier, newReps, err)
		}
		hadRemoved := oldReps[0] == removedNode || oldReps[1] == removedNode
		if !hadRemoved {
			unaffectedCount++
			if oldReps[0] != newReps[0] || oldReps[1] != newReps[1] {
				t.Fatalf("unaffected cold repo %s changed replicas from %v to %v after removing %s",
					cr, oldReps, newReps, removedNode)
			}
		} else {
			affectedCount++
			if newReps[0] == removedNode || newReps[1] == removedNode {
				t.Fatalf("affected cold repo %s still contains removed node %s: %v", cr, removedNode, newReps)
			}
			// The surviving replica should still be present.
			survivor := oldReps[0]
			if survivor == removedNode {
				survivor = oldReps[1]
			}
			if newReps[0] != survivor && newReps[1] != survivor {
				t.Fatalf("affected cold repo %s lost surviving replica %s: old=%v new=%v",
					cr, survivor, oldReps, newReps)
			}
		}
	}

	t.Logf("TC-ROUTER-02: %d cold repos unaffected (0 remaps), %d affected (minimal remap)", unaffectedCount, affectedCount)
	if unaffectedCount == 0 || affectedCount == 0 {
		t.Fatalf("expected mix of unaffected and affected cold repos, got unaffected=%d affected=%d",
			unaffectedCount, affectedCount)
	}
}

func TestSlidingWindowDemotionAndConcurrency(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	r := NewTieredRouter(Config{
		Window:            10 * time.Second,
		Buckets:           10,
		HotTopK:           2,
		HotShareThreshold: 0.20,
		HotMinRequests:    5,
		Now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
	})
	r.AddNode("edge-1")
	r.AddNode("edge-2")

	for i := 0; i < 20; i++ {
		r.RecordAccess("burst-repo", 1024)
	}
	r.EvaluateHotRepos()
	if r.TierOf("burst-repo") != TierHot {
		t.Fatalf("expected burst-repo to be TierHot")
	}

	// Advance time beyond the sliding window -> burst-repo must demote back to TierCold.
	mu.Lock()
	now = now.Add(15 * time.Second)
	mu.Unlock()
	r.EvaluateHotRepos()
	if r.TierOf("burst-repo") != TierCold {
		t.Fatalf("expected inactive burst-repo to demote to TierCold")
	}

	// Exercise AcquireRoute and concurrent access under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				repo := fmt.Sprintf("repo-%d", id%4)
				r.RecordAccess(repo, 512)
				_, _, rel, err := r.AcquireRoute(repo)
				if err != nil {
					t.Errorf("AcquireRoute error: %v", err)
					return
				}
				rel()
			}
		}(i)
	}
	wg.Wait()
}
