package router

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestConcurrencyNoExhaustedProjectPileup(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var mu sync.Mutex
	keyCounts := map[string]int{}
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keyCounts[call.Key]++
		mu.Unlock()
		if call.Key == "p1" {
			writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "30s")
			return
		}
		time.Sleep(15 * time.Millisecond)
		writeGeminiOK(w, "ok-"+call.Key)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "p1"},
		{Name: "p2", APIKey: "p2"},
		{Name: "p3", APIKey: "p3"},
	}})
	engine := newTestEngine(t, cfg, clock)
	// First request observes the 429 and updates p1's cooldown immediately.
	if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
		t.Fatalf("warmup: %v", err)
	}

	const requests = 25
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, requests)
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Execute: %v", err)
	}
	mu.Lock()
	p1Calls := keyCounts["p1"]
	p2Calls := keyCounts["p2"]
	p3Calls := keyCounts["p3"]
	mu.Unlock()
	if p1Calls != 1 {
		t.Fatalf("exhausted p1 called %d times under concurrency, want 1 (keyCounts=%v)", p1Calls, keyCounts)
	}
	if p2Calls == 0 || p3Calls == 0 {
		t.Fatalf("healthy projects not both used: p2=%d p3=%d", p2Calls, p3Calls)
	}
	if p2Calls+p3Calls != requests+1 {
		// warmup used one p2/p3 call, then every concurrent request used one.
		t.Fatalf("p2+p3 attempts = %d, want %d (p2=%d p3=%d)", p2Calls+p3Calls, requests+1, p2Calls, p3Calls)
	}
	if diff := p2Calls - p3Calls; diff < -4 || diff > 4 {
		t.Fatalf("load not balanced: p2=%d p3=%d", p2Calls, p3Calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != requests+1 || snap.Totals.Successes != requests+1 || snap.Totals.Failures != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["rate_limit"] != 1 || snap.Pairs[0].CooldownRemainingSeconds != 30 {
		t.Fatalf("p1 pair = %+v", snap.Pairs[0])
	}
	if snap.Totals.Fallbacks != 1 {
		t.Fatalf("fallbacks = %d, want 1", snap.Totals.Fallbacks)
	}
}

func TestConcurrencyHealthyLeastInFlightDistribution(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var mu sync.Mutex
	counts := map[string]int{}
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		counts[call.Key]++
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		writeGeminiOK(w, call.Key)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "p1"},
		{Name: "p2", APIKey: "p2"},
	}})
	engine := newTestEngine(t, cfg, clock)
	const requests = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
				t.Errorf("Execute: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	mu.Lock()
	p1, p2 := counts["p1"], counts["p2"]
	mu.Unlock()
	if p1+p2 != requests {
		t.Fatalf("calls = %d, want %d", p1+p2, requests)
	}
	if p1 == 0 || p2 == 0 {
		t.Fatalf("requests not distributed: p1=%d p2=%d", p1, p2)
	}
	if diff := p1 - p2; diff < -4 || diff > 4 {
		t.Fatalf("unbalanced distribution: p1=%d p2=%d", p1, p2)
	}
}

func TestHalfOpenProbeOnlyOneConcurrentRequest(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var mu sync.Mutex
	counts := map[string]int{}
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		counts[call.Key]++
		mu.Unlock()
		switch call.Key {
		case "pro":
			// First call fails with a short cooldown; later probe succeeds slowly.
			mu.Lock()
			n := counts[call.Key]
			mu.Unlock()
			if n == 1 {
				w.Header().Set("Retry-After", "2")
				writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "")
				return
			}
			time.Sleep(25 * time.Millisecond)
			writeGeminiOK(w, "recovered")
		default:
			time.Sleep(5 * time.Millisecond)
			writeGeminiOK(w, "fallback")
		}
	})
	cfg := baseTestConfig(m.server.URL,
		ModelConfig{ID: "pro-model", Priority: 1, Projects: []ProjectConfig{{Name: "pro", APIKey: "pro"}}},
		ModelConfig{ID: "flash-model", Priority: 2, Projects: []ProjectConfig{{Name: "flash", APIKey: "flash"}}},
	)
	engine := newTestEngine(t, cfg, clock)
	// First request cools pro and uses flash.
	if res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil || res.Project != "flash" {
		t.Fatalf("warmup = %+v, %v", res, err)
	}
	clock.Advance(3 * time.Second)
	const requests = 10
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
				t.Errorf("Execute: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	mu.Lock()
	proCalls := counts["pro"]
	flashCalls := counts["flash"]
	mu.Unlock()
	if proCalls != 2 {
		t.Fatalf("pro calls = %d, want 2 (initial failure + single half-open probe), counts=%v", proCalls, counts)
	}
	if flashCalls != requests {
		t.Fatalf("flash calls = %d, want %d (initial + requests during probe)", flashCalls, requests+1)
	}
	snap := engine.Snapshot()
	if !snap.Pairs[0].Healthy {
		t.Fatalf("pro pair not recovered: %+v", snap.Pairs[0])
	}
}
