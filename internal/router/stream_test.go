package router

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func writeSSEChunk(w http.ResponseWriter, flusher http.Flusher, payload string) {
	_, _ = fmt.Fprintf(w, "%s\n\n", payload)
	flusher.Flush()
}

func TestStreamingSuccessForwardsRawChunksAndUsage(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	chunk1 := `data: {"candidates":[{"content":{"parts":[{"text":"hel"}]}}]}`
	chunk2 := `data: {"candidates":[{"content":{"parts":[{"text":"lo"}]}}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":3,"totalTokenCount":8}}`
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Method != "streamGenerateContent" || call.RawQuery != "alt=sse" {
			t.Errorf("unexpected streaming request: %+v", call)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, chunk1)
		writeSSEChunk(w, flusher, chunk2)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "gemini-stream", Priority: 1, Projects: []ProjectConfig{{Name: "p", APIKey: "k"}}})
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{"contents":[]}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var mu sync.Mutex
	var emitted []string
	err = handle.Run(context.Background(), func(chunk []byte) error {
		mu.Lock()
		emitted = append(emitted, string(chunk))
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	joined := strings.Join(emitted, "")
	if !strings.Contains(joined, `"text":"hel"`) || !strings.Contains(joined, `"text":"lo"`) {
		t.Fatalf("emitted chunks = %q", joined)
	}
	calls := m.Calls()
	if len(calls) != 1 || calls[0].Key != "k" {
		t.Fatalf("calls = %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != 1 || snap.Totals.Successes != 1 || snap.Totals.Failures != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Totals.UsageTotals.TotalTokens != 8 || snap.Totals.UsageTotals.PromptTokens != 5 {
		t.Fatalf("usage totals = %+v", snap.Totals.UsageTotals)
	}
	if len(snap.History) != 1 || !snap.History[0].Stream || snap.History[0].StatusCode != 200 || snap.History[0].Usage == nil || snap.History[0].Usage.TotalTokens != 8 {
		t.Fatalf("history = %+v", snap.History)
	}
}

func TestStreamingFallbackBeforeFirstChunk(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "empty-stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			return // closes cleanly without any bytes
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"from-backup"}]}}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":2,"totalTokenCount":3}}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "empty", APIKey: "empty-stream"},
		{Name: "backup", APIKey: "backup"},
	}})
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var chunks []string
	err = handle.Run(context.Background(), func(chunk []byte) error {
		chunks = append(chunks, string(chunk))
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(chunks) != 1 || !strings.Contains(chunks[0], "from-backup") {
		t.Fatalf("chunks = %v", chunks)
	}
	calls := m.Calls()
	if len(calls) != 2 || calls[0].Key != "empty-stream" || calls[1].Key != "backup" {
		t.Fatalf("call order = %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Fallbacks != 1 || snap.Totals.Successes != 1 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["stream_error"] != 1 || snap.Pairs[0].CooldownRemainingSeconds != 10 {
		t.Fatalf("empty pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Successes != 1 || snap.Totals.UsageTotals.TotalTokens != 3 {
		t.Fatalf("backup pair/totals = %+v / %+v", snap.Pairs[1], snap.Totals)
	}
}

func TestStreamingMidStreamErrorDoesNotFallBack(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	firstChunk := `data: {"candidates":[{"content":{"parts":[{"text":"partial"}]}}]}`
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "broken" {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatalf("hijacker unavailable")
			}
			conn, buf, errHijack := hj.Hijack()
			if errHijack != nil {
				t.Fatalf("hijack: %v", errHijack)
			}
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
			_, _ = fmt.Fprintf(buf, "%x\r\n%s\r\n", len(firstChunk), firstChunk)
			_ = buf.Flush()
			_ = conn.Close() // close without the terminating 0-size chunk
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"backup"}]}}]}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "broken", APIKey: "broken"},
		{Name: "backup", APIKey: "backup"},
	}})
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var chunks []string
	err = handle.Run(context.Background(), func(chunk []byte) error {
		chunks = append(chunks, string(chunk))
		return nil
	})
	var routeErr *RouteError
	if !errors.As(err, &routeErr) {
		t.Fatalf("Run err = %v, want RouteError", err)
	}
	if routeErr.StatusCode != http.StatusBadGateway || routeErr.Code != "upstream_stream_error" {
		t.Fatalf("route error = %+v", routeErr)
	}
	if len(chunks) != 1 || !strings.Contains(chunks[0], "partial") {
		t.Fatalf("chunks = %v", chunks)
	}
	calls := m.Calls()
	if len(calls) != 1 || calls[0].Key != "broken" {
		t.Fatalf("backup was called after bytes emitted: %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Failures != 1 || snap.Totals.Successes != 0 || snap.Totals.Fallbacks != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["stream_error"] != 1 || snap.Pairs[0].CooldownRemainingSeconds != 10 {
		t.Fatalf("broken pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Requests != 0 {
		t.Fatalf("backup pair requests = %d, want 0", snap.Pairs[1].Requests)
	}
	if len(snap.History) == 0 || snap.History[0].Success || !snap.History[0].Stream || snap.History[0].StatusCode != 502 {
		t.Fatalf("history = %+v", snap.History)
	}
}

func TestStreaming429BeforeOpenFallsBack(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "limited" {
			w.Header().Set("Retry-After", "9")
			writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "limited", APIKey: "limited"},
		{Name: "ok", APIKey: "ok"},
	}})
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var chunks []string
	if errRun := handle.Run(context.Background(), func(chunk []byte) error {
		chunks = append(chunks, string(chunk))
		return nil
	}); errRun != nil {
		t.Fatalf("Run: %v", errRun)
	}
	if len(chunks) != 1 || !strings.Contains(chunks[0], `"ok"`) {
		t.Fatalf("chunks = %v", chunks)
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].CooldownRemainingSeconds != 9 || snap.Totals.Fallbacks != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestStreamingAllRateLimitedReturns429BeforeAsync(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "4")
		writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "k1"},
		{Name: "p2", APIKey: "k2"},
	}})
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if handle != nil {
		t.Fatal("expected nil handle")
	}
	var routeErr *RouteError
	if !errors.As(err, &routeErr) {
		t.Fatalf("err = %v, want RouteError", err)
	}
	if routeErr.StatusCode != http.StatusTooManyRequests || routeErr.RetryAfterSeconds != 4 {
		t.Fatalf("route error = %+v", routeErr)
	}
	if len(m.Calls()) != 2 {
		t.Fatalf("calls = %d, want 2 (both projects same model)", len(m.Calls()))
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != 1 || snap.Totals.Failures != 1 || snap.Totals.Successes != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if len(snap.History) != 2 || snap.History[0].Type != "request" || snap.History[0].Stream != true || snap.History[0].StatusCode != 429 || snap.History[1].Type != "fallback" {
		t.Fatalf("history = %+v", snap.History)
	}
}

func TestStreamingEmitErrorDoesNotCoolProject(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"chunk"}]}}]}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{{Name: "p", APIKey: "k"}}})
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	emitErr := errors.New("client went away")
	errRun := handle.Run(context.Background(), func(chunk []byte) error { return emitErr })
	var routeErr *RouteError
	if !errors.As(errRun, &routeErr) || routeErr.StatusCode != http.StatusBadGateway {
		t.Fatalf("Run err = %v", errRun)
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].CooldownRemainingSeconds != 0 || snap.Pairs[0].FailuresByReason["client_closed"] != 1 {
		t.Fatalf("pair state = %+v", snap.Pairs[0])
	}
	if snap.Totals.Failures != 1 || snap.Totals.Successes != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
}

func TestStreamingRequestTimeoutMidStreamCoolsPairNoFallback(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "slow" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"first"}]}}]}`)
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"backup"}]}}]}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "slow", APIKey: "slow"},
		{Name: "backup", APIKey: "backup"},
	}})
	cfg.RequestTimeoutSeconds = 1
	engine := newTestEngine(t, cfg, clock)
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var chunks []string
	start := time.Now()
	err = handle.Run(context.Background(), func(chunk []byte) error {
		chunks = append(chunks, string(chunk))
		return nil
	})
	if time.Since(start) > 1800*time.Millisecond {
		t.Fatalf("stream hung beyond request_timeout: %v", time.Since(start))
	}
	var routeErr *RouteError
	if !errors.As(err, &routeErr) || routeErr.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("Run err = %v, want 504 timeout", err)
	}
	if len(chunks) != 1 || !strings.Contains(chunks[0], "first") {
		t.Fatalf("chunks = %v", chunks)
	}
	calls := m.Calls()
	if len(calls) != 1 || calls[0].Key != "slow" {
		t.Fatalf("backup called after stream timeout: %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Failures != 1 || snap.Totals.Fallbacks != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["timeout"] != 1 || snap.Pairs[0].CooldownReason != "timeout" {
		t.Fatalf("slow pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Requests != 0 {
		t.Fatalf("backup pair called: %+v", snap.Pairs[1])
	}
}

func TestStreamingRequestTimeoutBeforeHeaders(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "slow" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"backup"}]}}]}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "slow", APIKey: "slow"},
		{Name: "backup", APIKey: "backup"},
	}})
	cfg.RequestTimeoutSeconds = 1
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if time.Since(start) > 1800*time.Millisecond {
		t.Fatalf("OpenStream hung beyond request_timeout: %v", time.Since(start))
	}
	if handle != nil {
		t.Fatal("expected nil handle")
	}
	var routeErr *RouteError
	if !errors.As(err, &routeErr) || routeErr.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("OpenStream err = %v, want 504 timeout", err)
	}
	if len(m.Calls()) != 1 {
		t.Fatalf("calls = %d, want 1 (no fallback after overall deadline)", len(m.Calls()))
	}
	snap := engine.Snapshot()
	if snap.Totals.Failures != 1 || snap.Totals.Fallbacks != 0 || snap.Pairs[0].CooldownReason != "timeout" {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestAttemptTimeoutStreamingBeforeFirstChunkFallsBack(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "stalled" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEChunk(w, flusher, `data: {"candidates":[{"content":{"parts":[{"text":"from-next"}]}}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":1,"totalTokenCount":3}}`)
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "stalled"},
		{Name: "p2", APIKey: "next"},
	}})
	cfg.AttemptTimeoutSeconds = 1
	cfg.RequestTimeoutSeconds = 5
	cfg.MaxAttemptsPerProject = 0
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	handle, err := engine.OpenStream(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var chunks []string
	err = handle.Run(context.Background(), func(chunk []byte) error {
		chunks = append(chunks, string(chunk))
		return nil
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if elapsed < 900*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("elapsed = %v, want ~1s first-chunk attempt timeout then fallback", elapsed)
	}
	if len(chunks) != 1 || !strings.Contains(chunks[0], "from-next") {
		t.Fatalf("chunks = %v, want only fallback stream chunk", chunks)
	}
	calls := m.Calls()
	if len(calls) != 2 || calls[0].Key != "stalled" || calls[1].Key != "next" {
		t.Fatalf("calls = %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Successes != 1 || snap.Totals.Failures != 0 || snap.Totals.Fallbacks != 1 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["timeout"] != 1 || snap.Pairs[0].CooldownReason != "timeout" {
		t.Fatalf("stalled pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Successes != 1 || snap.Totals.UsageTotals.TotalTokens != 3 {
		t.Fatalf("next pair/totals = %+v / %+v", snap.Pairs[1], snap.Totals)
	}
}
