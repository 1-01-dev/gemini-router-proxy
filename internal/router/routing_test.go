package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type upstreamCall struct {
	Key      string
	Model    string
	Method   string
	Path     string
	RawQuery string
	URL      string
	Body     []byte
}

type mockGemini struct {
	server  *httptest.Server
	mu      sync.Mutex
	calls   []upstreamCall
	handler func(call upstreamCall, w http.ResponseWriter, r *http.Request)
}

func newMockGemini(t *testing.T, handler func(call upstreamCall, w http.ResponseWriter, r *http.Request)) *mockGemini {
	t.Helper()
	m := &mockGemini{handler: handler}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		call := parseUpstreamCall(r, body)
		m.mu.Lock()
		m.calls = append(m.calls, call)
		m.mu.Unlock()
		m.handler(call, w, r)
	}))
	t.Cleanup(m.server.Close)
	return m
}

func parseUpstreamCall(r *http.Request, body []byte) upstreamCall {
	trimmed := strings.Trim(strings.TrimSpace(r.URL.Path), "/")
	parts := strings.Split(trimmed, "/")
	model := ""
	method := ""
	if len(parts) >= 3 {
		last := parts[len(parts)-1]
		if idx := strings.LastIndex(last, ":"); idx >= 0 {
			model = last[:idx]
			method = last[idx+1:]
		} else {
			model = last
		}
	}
	// The model path segment is URL-decoded in r.URL.Path; keep it simple.
	model = strings.TrimPrefix(model, "models/")
	return upstreamCall{
		Key:      r.Header.Get("x-goog-api-key"),
		Model:    model,
		Method:   method,
		Path:     r.URL.Path,
		RawQuery: r.URL.RawQuery,
		URL:      r.URL.String(),
		Body:     body,
	}
}

func (m *mockGemini) Calls() []upstreamCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]upstreamCall, len(m.calls))
	copy(out, m.calls)
	return out
}

func (m *mockGemini) Reset() {
	m.mu.Lock()
	m.calls = nil
	m.mu.Unlock()
}

func writeGeminiOK(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `{"candidates":[{"content":{"parts":[{"text":%q}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":7,"totalTokenCount":18}}`, text)
}

func writeGeminiError(w http.ResponseWriter, status int, statusName, message, retryDelay string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	detail := ""
	if retryDelay != "" {
		detail = fmt.Sprintf(`,"details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":%q}]`, retryDelay)
	}
	_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":%q,"status":%q%s}}`, status, message, statusName, detail)
}

func writeGeminiErrorWithReason(w http.ResponseWriter, status int, statusName, reason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":%q,"status":%q,"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":%q}]}}`, status, message, statusName, reason)
}

type fakeClock struct {
	mu       sync.Mutex
	now      time.Time
	backoffs []time.Duration
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.backoffs = append(c.backoffs, d)
	return nil
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func baseTestConfig(serverURL string, models ...ModelConfig) *Config {
	for i := range models {
		for j := range models[i].Projects {
			if models[i].Projects[j].BaseURL == "" {
				models[i].Projects[j].BaseURL = serverURL
			}
		}
	}
	noHedge := 0
	return &Config{
		MaxHedges:                       &noHedge,
		DefaultCooldownSeconds:          30,
		AuthFailureCooldownSeconds:      120,
		PermanentFailureCooldownSeconds: 600,
		ServerFailureCooldownSeconds:    10,
		RetryBackoffMillis:              10,
		RetryBackoffMaxMillis:           40,
		HistorySize:                     32,
		Models:                          models,
	}
}

func newTestEngine(t *testing.T, cfg *Config, clock *fakeClock) *Engine {
	t.Helper()
	if clock == nil {
		clock = newFakeClock()
	}
	engine, err := NewEngine(cfg, nil, Options{Now: clock.Now, Sleep: clock.Sleep})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return engine
}

func TestStrictPriorityAndProjectOrder(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var mu sync.Mutex
	attempts := []string{}
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts = append(attempts, call.Key+"/"+call.Model)
		mu.Unlock()
		switch call.Key {
		case "SECRET_P1":
			writeGeminiOK(w, "pro-a")
		case "SECRET_P2":
			writeGeminiOK(w, "pro-b")
		default:
			writeGeminiOK(w, "flash")
		}
	})
	cfg := baseTestConfig(m.server.URL,
		ModelConfig{ID: "pro-a-model", Priority: 1, Projects: []ProjectConfig{{Name: "p1", APIKey: "SECRET_P1"}}},
		ModelConfig{ID: "pro-b-model", Priority: 2, Projects: []ProjectConfig{{Name: "p2", APIKey: "SECRET_P2"}}},
		ModelConfig{ID: "flash-model", Priority: 3, Projects: []ProjectConfig{{Name: "p3", APIKey: "SECRET_P3"}}},
	)
	engine := newTestEngine(t, cfg, clock)
	res, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{"contents":[]}`)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.UpstreamModel != "pro-a-model" || res.Project != "p1" {
		t.Fatalf("result = %s/%s, want pro-a-model/p1", res.UpstreamModel, res.Project)
	}
	if len(attempts) != 1 || attempts[0] != "SECRET_P1/pro-a-model" {
		t.Fatalf("attempts = %v", attempts)
	}
	calls := m.Calls()
	if calls[0].Method != "generateContent" || calls[0].RawQuery != "" {
		t.Fatalf("non-stream call = %+v", calls[0])
	}
	if calls[0].Key != "SECRET_P1" {
		t.Fatalf("api key header = %q", calls[0].Key)
	}
	if strings.Contains(calls[0].URL, "SECRET_P1") {
		t.Fatalf("api key leaked into URL: %s", calls[0].URL)
	}
	if string(calls[0].Body) != `{"contents":[]}` {
		t.Fatalf("body changed: %s", calls[0].Body)
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != 1 || snap.Totals.Successes != 1 || snap.Totals.Failures != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].Requests != 1 || snap.Pairs[0].Successes != 1 {
		t.Fatalf("pair 0 = %+v", snap.Pairs[0])
	}
}

func Test429FirstProjectDoesNotJumpModel(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		switch call.Key {
		case "pro-p1":
			w.Header().Set("Retry-After", "17")
			writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota exceeded", "")
		case "pro-p2":
			writeGeminiOK(w, "p2")
		default:
			writeGeminiOK(w, "flash")
		}
	})
	cfg := baseTestConfig(m.server.URL,
		ModelConfig{ID: "pro-model", Priority: 1, Projects: []ProjectConfig{
			{Name: "p1", APIKey: "pro-p1"},
			{Name: "p2", APIKey: "pro-p2"},
		}},
		ModelConfig{ID: "flash-model", Priority: 2, Projects: []ProjectConfig{{Name: "p3", APIKey: "flash-p3"}}},
	)
	engine := newTestEngine(t, cfg, clock)
	res, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.UpstreamModel != "pro-model" || res.Project != "p2" {
		t.Fatalf("result = %s/%s, want pro-model/p2", res.UpstreamModel, res.Project)
	}
	calls := m.Calls()
	if len(calls) != 2 || calls[0].Key != "pro-p1" || calls[1].Key != "pro-p2" {
		t.Fatalf("calls = %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Fallbacks != 1 {
		t.Fatalf("fallbacks = %d, want 1", snap.Totals.Fallbacks)
	}
	proP1 := snap.Pairs[0]
	if proP1.CooldownRemainingSeconds < 17 || proP1.CooldownRemainingSeconds > 17 {
		t.Fatalf("cooldown remaining = %d, want 17", proP1.CooldownRemainingSeconds)
	}
	if proP1.FailuresByReason["rate_limit"] != 1 {
		t.Fatalf("failures by reason = %+v", proP1.FailuresByReason)
	}
	if snap.Pairs[2].Requests != 0 {
		t.Fatalf("lower priority flash model was called: %+v", snap.Pairs[2])
	}
}

func TestAllProExhaustedFallsBackToFlash(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		switch call.Key {
		case "pro-1", "pro-2":
			writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "12s")
		case "flash-1":
			writeGeminiOK(w, "flash")
		default:
			writeGeminiOK(w, "other")
		}
	})
	cfg := &Config{
		MaxAttemptsPerProject:           0,
		DefaultCooldownSeconds:          30,
		ServerFailureCooldownSeconds:    10,
		AuthFailureCooldownSeconds:      120,
		PermanentFailureCooldownSeconds: 600,
		HistorySize:                     10,
		Models: []ModelConfig{
			{ID: "gemini-2.5-pro", Priority: 1, Projects: []ProjectConfig{
				{Name: "pro1", APIKey: "pro-1", BaseURL: m.server.URL},
				{Name: "pro2", APIKey: "pro-2", BaseURL: m.server.URL},
			}},
			{ID: "gemini-2.5-flash", Priority: 2, Projects: []ProjectConfig{
				{Name: "flash1", APIKey: "flash-1", BaseURL: m.server.URL},
			}},
		},
	}
	engine := newTestEngine(t, cfg, clock)
	res, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.UpstreamModel != "gemini-2.5-flash" || res.Project != "flash1" || res.Fallbacks != 2 {
		t.Fatalf("result = %+v", res)
	}
	calls := m.Calls()
	got := []string{calls[0].Key, calls[1].Key, calls[2].Key}
	want := []string{"pro-1", "pro-2", "flash-1"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("call order = %v, want %v", got, want)
		}
	}
	snap := engine.Snapshot()
	if snap.Totals.Fallbacks != 2 || snap.Pairs[0].CooldownRemainingSeconds != 12 || snap.Pairs[1].CooldownRemainingSeconds != 12 {
		t.Fatalf("snapshot = %+v", snap)
	}
	// RetryInfo.retryDelay "12s" was parsed instead of the 30s default.
	if snap.Pairs[0].CooldownReason != "rate_limit" {
		t.Fatalf("cooldown reason = %q", snap.Pairs[0].CooldownReason)
	}
}

func TestRecoveryAfterCooldownHalfOpenProbe(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var calls int
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		switch call.Key {
		case "pro-1":
			calls++
			if calls == 1 {
				w.Header().Set("Retry-After", "5")
				writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "")
				return
			}
			writeGeminiOK(w, "pro recovered")
		case "flash-1":
			writeGeminiOK(w, "flash")
		}
	})
	cfg := baseTestConfig(m.server.URL,
		ModelConfig{ID: "pro-model", Priority: 1, Projects: []ProjectConfig{{Name: "pro", APIKey: "pro-1"}}},
		ModelConfig{ID: "flash-model", Priority: 2, Projects: []ProjectConfig{{Name: "flash", APIKey: "flash-1"}}},
	)
	engine := newTestEngine(t, cfg, clock)
	r1, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{}`)})
	if err != nil || r1.UpstreamModel != "flash-model" {
		t.Fatalf("first request = %+v, %v", r1, err)
	}
	// Still cooling: second request goes straight to flash.
	r2, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{}`)})
	if err != nil || r2.Project != "flash" {
		t.Fatalf("second request = %+v, %v", r2, err)
	}
	clock.Advance(4 * time.Second)
	if snap := engine.Snapshot(); snap.Pairs[0].CooldownRemainingSeconds != 1 {
		t.Fatalf("remaining = %d, want 1", snap.Pairs[0].CooldownRemainingSeconds)
	}
	clock.Advance(2 * time.Second)
	r3, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("third request: %v", err)
	}
	if r3.UpstreamModel != "pro-model" || r3.Project != "pro" {
		t.Fatalf("third result = %+v, want pro recovered", r3)
	}
	snap := engine.Snapshot()
	if !snap.Pairs[0].Healthy || snap.Pairs[0].FailureStreak != 0 || snap.Pairs[0].CooldownRemainingSeconds != 0 {
		t.Fatalf("pro pair after recovery = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Requests != 2 {
		t.Fatalf("flash requests = %d, want 2", snap.Pairs[1].Requests)
	}
}

func Test400ReturnsImmediatelyWithoutFallback(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		writeGeminiError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "bad contents", "")
	})
	cfg := baseTestConfig(m.server.URL,
		ModelConfig{ID: "pro-model", Priority: 1, Projects: []ProjectConfig{{Name: "pro1", APIKey: "pro"}}},
		ModelConfig{ID: "flash-model", Priority: 2, Projects: []ProjectConfig{{Name: "flash1", APIKey: "flash"}}},
	)
	engine := newTestEngine(t, cfg, clock)
	_, err := engine.Execute(context.Background(), Request{Model: DefaultRouteName, Body: []byte(`{"bad":true}`)})
	var routeErr *RouteError
	if !errors.As(err, &routeErr) {
		t.Fatalf("err = %v, want RouteError", err)
	}
	if routeErr.StatusCode != http.StatusBadRequest || routeErr.Code != "invalid_request_error" {
		t.Fatalf("route error = %+v", routeErr)
	}
	if len(m.Calls()) != 1 {
		t.Fatalf("calls = %d, want 1 (no fallback)", len(m.Calls()))
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].CooldownRemainingSeconds != 0 || snap.Pairs[0].FailureStreak != 0 || !snap.Pairs[0].Healthy {
		t.Fatalf("400 should not cool project: %+v", snap.Pairs[0])
	}
	if snap.Pairs[0].FailuresByReason["invalid_request"] != 1 {
		t.Fatalf("reason counts = %+v", snap.Pairs[0].FailuresByReason)
	}
	if snap.Pairs[1].Requests != 0 {
		t.Fatalf("fallback model was called")
	}
}

func Test401SkipsProjectAnd403Classification(t *testing.T) {
	t.Parallel()
	t.Run("401 auth failure skips key", func(t *testing.T) {
		clock := newFakeClock()
		var p1Calls int
		m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
			switch call.Key {
			case "bad-key":
				p1Calls++
				writeGeminiError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "bad key", "")
			case "good-key":
				writeGeminiOK(w, "ok")
			}
		})
		cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
			{Name: "bad", APIKey: "bad-key"},
			{Name: "good", APIKey: "good-key"},
		}})
		engine := newTestEngine(t, cfg, clock)
		for i := 0; i < 3; i++ {
			if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
				t.Fatalf("request %d: %v", i, err)
			}
		}
		if p1Calls != 1 {
			t.Fatalf("bad key called %d times, want 1", p1Calls)
		}
		snap := engine.Snapshot()
		if snap.Pairs[0].CooldownRemainingSeconds != 120 || snap.Pairs[0].FailuresByReason["auth"] != 1 {
			t.Fatalf("auth pair stats = %+v", snap.Pairs[0])
		}
	})

	t.Run("403 quota falls back with cooldown", func(t *testing.T) {
		clock := newFakeClock()
		m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
			if call.Key == "quota-key" {
				writeGeminiErrorWithReason(w, http.StatusForbidden, "PERMISSION_DENIED", "QUOTA_EXCEEDED", "quota exceeded for project")
				return
			}
			writeGeminiOK(w, "ok")
		})
		cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
			{Name: "quota", APIKey: "quota-key"},
			{Name: "good", APIKey: "good-key"},
		}})
		engine := newTestEngine(t, cfg, clock)
		res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
		if err != nil || res.Project != "good" {
			t.Fatalf("result = %+v, err=%v", res, err)
		}
		snap := engine.Snapshot()
		if snap.Pairs[0].CooldownReason != "forbidden_quota" || snap.Pairs[0].FailuresByReason["forbidden_quota"] != 1 {
			t.Fatalf("quota pair = %+v", snap.Pairs[0])
		}
		if snap.Pairs[0].CooldownRemainingSeconds != 30 {
			t.Fatalf("quota cooldown = %d, want default 30", snap.Pairs[0].CooldownRemainingSeconds)
		}
	})

	t.Run("403 permanent access denied uses long cooldown", func(t *testing.T) {
		clock := newFakeClock()
		var deniedCalls int
		m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
			if call.Key == "denied-key" {
				deniedCalls++
				writeGeminiErrorWithReason(w, http.StatusForbidden, "PERMISSION_DENIED", "API_KEY_SERVICE_BLOCKED", "access denied for project")
				return
			}
			writeGeminiOK(w, "ok")
		})
		cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
			{Name: "denied", APIKey: "denied-key"},
			{Name: "good", APIKey: "good-key"},
		}})
		engine := newTestEngine(t, cfg, clock)
		for i := 0; i < 2; i++ {
			if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
				t.Fatalf("request %d: %v", i, err)
			}
		}
		if deniedCalls != 1 {
			t.Fatalf("denied key called %d times, want 1", deniedCalls)
		}
		snap := engine.Snapshot()
		if snap.Pairs[0].CooldownReason != "forbidden_permanent" || snap.Pairs[0].CooldownRemainingSeconds != 600 {
			t.Fatalf("permanent pair = %+v", snap.Pairs[0])
		}
	})
}

func Test5xxBoundedRetryThenNextProject(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var p1Calls int
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "flaky" {
			p1Calls++
			writeGeminiError(w, http.StatusInternalServerError, "INTERNAL", "boom", "")
			return
		}
		writeGeminiOK(w, "backup")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "flaky", APIKey: "flaky"},
		{Name: "backup", APIKey: "backup"},
	}})
	cfg.MaxAttemptsPerProject = 1 // 2 total attempts
	engine := newTestEngine(t, cfg, clock)
	res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Project != "backup" || res.Attempts != 3 {
		t.Fatalf("result = %+v", res)
	}
	if p1Calls != 2 {
		t.Fatalf("flaky project called %d times, want 2", p1Calls)
	}
	if len(clock.backoffs) != 1 || clock.backoffs[0] != 10*time.Millisecond {
		t.Fatalf("backoffs = %v, want [10ms]", clock.backoffs)
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].Requests != 2 || snap.Pairs[0].Failures != 2 || snap.Pairs[0].FailuresByReason["server_error"] != 2 {
		t.Fatalf("flaky pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[0].CooldownRemainingSeconds != 10 {
		t.Fatalf("cooldown = %d, want 10", snap.Pairs[0].CooldownRemainingSeconds)
	}
}

func TestRequestTimeoutBoundsWholeRequestAndCoolsTimedOutPair(t *testing.T) {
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
		writeGeminiOK(w, "fast")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "slow", APIKey: "slow"},
		{Name: "fast", APIKey: "fast"},
	}})
	cfg.RequestTimeoutSeconds = 1
	cfg.MaxAttemptsPerProject = 0
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	_, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	elapsed := time.Since(start)
	var routeErr *RouteError
	if !errors.As(err, &routeErr) {
		t.Fatalf("Execute err = %v, want RouteError", err)
	}
	if routeErr.StatusCode != http.StatusGatewayTimeout || routeErr.Code != "timeout" {
		t.Fatalf("route error = %+v, want 504 timeout", routeErr)
	}
	if elapsed > 1800*time.Millisecond {
		t.Fatalf("request hung beyond request_timeout: %v", elapsed)
	}
	if len(m.Calls()) != 1 {
		t.Fatalf("calls = %d, want 1 (overall deadline must stop fallback cascade)", len(m.Calls()))
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != 1 || snap.Totals.Failures != 1 || snap.Totals.Fallbacks != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["timeout"] != 1 || snap.Pairs[0].CooldownReason != "timeout" || snap.Pairs[0].CooldownRemainingSeconds != 10 {
		t.Fatalf("slow pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Requests != 0 {
		t.Fatalf("fast project was called during deadline cascade: %+v", snap.Pairs[1])
	}
	// Next request skips the cooled slow project and succeeds immediately.
	start = time.Now()
	res2, err2 := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err2 != nil {
		t.Fatalf("second request: %v", err2)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("second request too slow")
	}
	if res2.Project != "fast" {
		t.Fatalf("second result = %+v, want fast", res2)
	}
	if len(m.Calls()) != 2 {
		t.Fatalf("calls = %d, want 2", len(m.Calls()))
	}
}

func TestCanceledHostCallbackAbortsWithoutFallbackOrCooldown(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	calls := map[string]int{}
	var mu sync.Mutex
	transport := &scriptedTransport{
		do: func(ctx context.Context, req UpstreamRequest) (UpstreamResponse, error) {
			mu.Lock()
			calls[req.Headers.Get("x-goog-api-key")]++
			mu.Unlock()
			return UpstreamResponse{}, context.Canceled
		},
	}
	cfg := baseTestConfig("http://127.0.0.1:1", ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "k1"},
		{Name: "p2", APIKey: "k2"},
	}})
	engine, err := NewEngine(cfg, transport, Options{Now: clock.Now, Sleep: clock.Sleep})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	_, err = engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	var routeErr *RouteError
	if !errors.As(err, &routeErr) {
		t.Fatalf("err = %v, want RouteError", err)
	}
	if routeErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 canceled", routeErr.StatusCode)
	}
	if calls["k1"] != 1 || calls["k2"] != 0 {
		t.Fatalf("calls = %v, want only k1 once (no fallback on canceled callback)", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != 1 || snap.Totals.Failures != 1 || snap.Totals.Fallbacks != 0 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["canceled"] != 1 || snap.Pairs[0].CooldownRemainingSeconds != 0 || !snap.Pairs[0].Healthy {
		t.Fatalf("canceled pair must not cooldown: %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Requests != 0 {
		t.Fatalf("fallback project called: %+v", snap.Pairs[1])
	}
}

func TestRequestTimeoutStopsMultiProjectCascade(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "slow1" || call.Key == "slow2" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		}
		writeGeminiOK(w, "ok")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "slow1"},
		{Name: "p2", APIKey: "slow2"},
		{Name: "p3", APIKey: "good"},
	}})
	cfg.RequestTimeoutSeconds = 1
	cfg.MaxAttemptsPerProject = 1
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	_, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if time.Since(start) > 1800*time.Millisecond {
		t.Fatalf("first request exceeded request_timeout: %v", time.Since(start))
	}
	var routeErr *RouteError
	if !errors.As(err, &routeErr) || routeErr.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("first err = %v, want 504 timeout", err)
	}
	if len(m.Calls()) != 1 {
		t.Fatalf("first request calls = %d, want only p1 (no cascade)", len(m.Calls()))
	}
	// p1 is cooling; second request hits p2 and times out, cooling it too.
	start = time.Now()
	_, err = engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if time.Since(start) > 1800*time.Millisecond {
		t.Fatalf("second request exceeded request_timeout: %v", time.Since(start))
	}
	if len(m.Calls()) != 2 {
		t.Fatalf("second request calls = %d, want 2 (only p2)", len(m.Calls()))
	}
	// Third request skips both cooled projects and succeeds on p3.
	res3, err3 := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err3 != nil || res3.Project != "p3" {
		t.Fatalf("third result = %+v, err=%v; want p3", res3, err3)
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].FailuresByReason["timeout"] != 1 || snap.Pairs[1].FailuresByReason["timeout"] != 1 || snap.Pairs[2].Successes != 1 {
		t.Fatalf("pairs = %+v", snap.Pairs)
	}
}

func TestMaxAttemptsPerRequestCap(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		writeGeminiError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "down", "")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "k1"},
		{Name: "p2", APIKey: "k2"},
	}})
	cfg.MaxAttemptsPerRequest = 1
	cfg.MaxAttemptsPerProject = 2
	engine := newTestEngine(t, cfg, clock)
	_, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	var routeErr *RouteError
	if !errors.As(err, &routeErr) {
		t.Fatalf("err = %v, want RouteError", err)
	}
	if routeErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", routeErr.StatusCode)
	}
	if len(m.Calls()) != 1 {
		t.Fatalf("calls = %d, want 1 due max_attempts_per_request", len(m.Calls()))
	}
}

func TestKeyRedactionEverywhere(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	secret := "test-secret-key-for-redaction"
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		writeGeminiError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "API key "+secret+" is invalid", "")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "gemini-pro", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: secret},
	}})
	engine := newTestEngine(t, cfg, clock)
	_, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaks key: %v", err)
	}
	raw, errMarshal := engine.SnapshotJSON()
	if errMarshal != nil {
		t.Fatalf("SnapshotJSON: %v", errMarshal)
	}
	if strings.Contains(string(raw), secret) {
		t.Fatalf("stats JSON leaks key: %s", raw)
	}
	if !strings.Contains(string(raw), "[redacted]") && !strings.Contains(string(raw), "auth") {
		t.Fatalf("expected failure reason in stats: %s", raw)
	}
	calls := m.Calls()
	if len(calls) != 1 || calls[0].Key != secret {
		t.Fatalf("mock did not receive key in header: %+v", calls)
	}
	if strings.Contains(calls[0].URL, secret) || strings.Contains(calls[0].Path, secret) {
		t.Fatalf("key leaked into URL: %s", calls[0].URL)
	}
}

func TestArbitraryProjectListSizes(t *testing.T) {
	t.Parallel()
	for _, size := range []int{1, 7, 100} {
		t.Run(fmt.Sprintf("projects_%d", size), func(t *testing.T) {
			clock := newFakeClock()
			projects := make([]ProjectConfig, 0, size)
			for i := 0; i < size; i++ {
				key := fmt.Sprintf("bad-%d", i)
				if i == size-1 {
					key = "good"
				}
				projects = append(projects, ProjectConfig{Name: fmt.Sprintf("p%d", i), APIKey: key})
			}
			var mu sync.Mutex
			var seen []string
			m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				seen = append(seen, call.Key)
				mu.Unlock()
				if call.Key == "good" {
					writeGeminiOK(w, "ok")
					return
				}
				writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "5s")
			})
			cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: projects})
			engine := newTestEngine(t, cfg, clock)
			res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Project != fmt.Sprintf("p%d", size-1) {
				t.Fatalf("project = %s", res.Project)
			}
			if len(seen) != size {
				t.Fatalf("calls = %d, want %d", len(seen), size)
			}
			for i, key := range seen {
				want := fmt.Sprintf("bad-%d", i)
				if i == size-1 {
					want = "good"
				}
				if key != want {
					t.Fatalf("call %d key = %s, want %s", i, key, want)
				}
			}
			snap := engine.Snapshot()
			if len(snap.Pairs) != size {
				t.Fatalf("pairs = %d, want %d", len(snap.Pairs), size)
			}
		})
	}
}

func TestAllRoutesCoolingReturns429WithRetryAfter(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "8")
		writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "k1"},
	}})
	engine := newTestEngine(t, cfg, clock)
	_, err1 := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	var re1 *RouteError
	if !errors.As(err1, &re1) || re1.StatusCode != 429 || re1.RetryAfterSeconds != 8 {
		t.Fatalf("first err = %#v, want 429 retry 8", err1)
	}
	callsAfterFirst := len(m.Calls())
	clock.Advance(2 * time.Second)
	_, err2 := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	var re2 *RouteError
	if !errors.As(err2, &re2) || re2.StatusCode != 429 {
		t.Fatalf("second err = %#v, want 429", err2)
	}
	if re2.RetryAfterSeconds != 6 {
		t.Fatalf("retry after = %d, want 6", re2.RetryAfterSeconds)
	}
	if len(m.Calls()) != callsAfterFirst {
		t.Fatalf("cooling route was called again")
	}
}

func TestHistoryRingBounded(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "bad" {
			writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "1s")
			return
		}
		writeGeminiOK(w, "ok")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "bad"},
		{Name: "p2", APIKey: "good"},
	}})
	cfg.HistorySize = 3
	engine := newTestEngine(t, cfg, clock)
	for i := 0; i < 5; i++ {
		clock.Advance(time.Second)
		if _, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if i == 0 {
			// reset cooldown so each request exercises fallback history
			clock.Advance(2 * time.Second)
		}
	}
	snap := engine.Snapshot()
	if len(snap.History) > 3 {
		t.Fatalf("history len = %d, want <= 3", len(snap.History))
	}
	if snap.HistoryLimit != 3 {
		t.Fatalf("history limit = %d", snap.HistoryLimit)
	}
	if len(snap.History) == 0 || snap.History[0].Type != "request" {
		t.Fatalf("history newest-first expected, got %+v", snap.History)
	}
}

func TestUsageExtractionNonStream(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		writeGeminiOK(w, "hello")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{{Name: "p", APIKey: "k"}}})
	engine := newTestEngine(t, cfg, clock)
	res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Usage == nil || res.Usage.PromptTokens != 11 || res.Usage.CandidatesTokens != 7 || res.Usage.TotalTokens != 18 {
		t.Fatalf("usage = %+v", res.Usage)
	}
	snap := engine.Snapshot()
	if snap.Totals.UsageTotals.TotalTokens != 18 {
		t.Fatalf("totals usage = %+v", snap.Totals.UsageTotals)
	}
	if len(snap.History) == 0 || snap.History[0].Usage == nil || snap.History[0].Usage.TotalTokens != 18 {
		t.Fatalf("history usage missing: %+v", snap.History)
	}
	raw, _ := json.Marshal(snap)
	if !strings.Contains(string(raw), `"total_token_count":18`) {
		t.Fatalf("stats JSON missing usage: %s", raw)
	}
}

type scriptedTransport struct {
	do         func(ctx context.Context, req UpstreamRequest) (UpstreamResponse, error)
	openStream func(ctx context.Context, req UpstreamRequest) (UpstreamStream, error)
}

func (s *scriptedTransport) Do(ctx context.Context, req UpstreamRequest) (UpstreamResponse, error) {
	if s.do == nil {
		return UpstreamResponse{}, errors.New("unexpected Do")
	}
	return s.do(ctx, req)
}

func (s *scriptedTransport) OpenStream(ctx context.Context, req UpstreamRequest) (UpstreamStream, error) {
	if s.openStream == nil {
		return nil, errors.New("unexpected OpenStream")
	}
	return s.openStream(ctx, req)
}

func TestAttemptTimeoutAfter503RetryFallsBackToNextProject(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var p1Calls int
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		switch call.Key {
		case "flaky":
			p1Calls++
			if p1Calls == 1 {
				writeGeminiError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "high demand", "")
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		case "backup":
			writeGeminiOK(w, "backup")
		}
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "flash", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "flaky"},
		{Name: "p2", APIKey: "backup"},
	}})
	cfg.AttemptTimeoutSeconds = 1
	cfg.UnaryAttemptTimeoutSeconds = 1
	cfg.RequestTimeoutSeconds = 5
	cfg.MaxAttemptsPerProject = 1
	cfg.ServerFailureCooldownSeconds = 10
	cfg.RetryBackoffMillis = 10
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Project != "p2" || res.UpstreamModel != "flash" {
		t.Fatalf("result = %+v, want flash/p2 success", res)
	}
	if elapsed < 900*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("elapsed = %v, want ~1s attempt timeout then fallback (not overall 5s/504)", elapsed)
	}
	if res.Attempts != 3 || res.Fallbacks != 1 {
		t.Fatalf("attempts/fallbacks = %d/%d, want 3/1", res.Attempts, res.Fallbacks)
	}
	if p1Calls != 2 {
		t.Fatalf("p1 calls = %d, want 2 (503 then hung retry)", p1Calls)
	}
	calls := m.Calls()
	if len(calls) != 3 || calls[0].Key != "flaky" || calls[1].Key != "flaky" || calls[2].Key != "backup" {
		t.Fatalf("call order = %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Successes != 1 || snap.Totals.Failures != 0 || snap.Totals.Fallbacks != 1 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	p1 := snap.Pairs[0]
	if p1.FailuresByReason["server_error"] != 1 || p1.FailuresByReason["timeout"] != 1 {
		t.Fatalf("p1 reasons = %+v, want server_error+timeout", p1.FailuresByReason)
	}
	if p1.CooldownReason != "timeout" || p1.CooldownRemainingSeconds != 10 {
		t.Fatalf("p1 cooldown = %+v", p1)
	}
	if snap.Pairs[1].Successes != 1 {
		t.Fatalf("p2 = %+v", snap.Pairs[1])
	}
}

func TestAttemptTimeoutFirstProjectHangsFallsBack(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "hang" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		}
		writeGeminiOK(w, "next")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "hang"},
		{Name: "p2", APIKey: "next"},
	}})
	cfg.AttemptTimeoutSeconds = 1
	cfg.UnaryAttemptTimeoutSeconds = 1
	cfg.RequestTimeoutSeconds = 5
	cfg.MaxAttemptsPerProject = 0
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	res, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Project != "p2" {
		t.Fatalf("result = %+v, want p2", res)
	}
	if elapsed < 900*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("elapsed = %v", elapsed)
	}
	calls := m.Calls()
	if len(calls) != 2 || calls[0].Key != "hang" || calls[1].Key != "next" {
		t.Fatalf("calls = %+v", calls)
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].FailuresByReason["timeout"] != 1 || snap.Pairs[0].CooldownReason != "timeout" {
		t.Fatalf("p1 = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Successes != 1 || snap.Totals.Fallbacks != 1 || snap.Totals.Successes != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestAttemptTimeoutAndOverallDeadlineBoundsWholeRequest(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "hang1" || call.Key == "hang2" || call.Key == "hang3" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				return
			}
		}
		writeGeminiOK(w, "never")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{
		{Name: "p1", APIKey: "hang1"},
		{Name: "p2", APIKey: "hang2"},
		{Name: "p3", APIKey: "hang3"},
	}})
	cfg.AttemptTimeoutSeconds = 1
	cfg.UnaryAttemptTimeoutSeconds = 1
	cfg.RequestTimeoutSeconds = 2
	cfg.MaxAttemptsPerProject = 0
	engine := newTestEngine(t, cfg, clock)
	start := time.Now()
	_, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	elapsed := time.Since(start)
	var routeErr *RouteError
	if !errors.As(err, &routeErr) || routeErr.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("err = %v, want 504 timeout", err)
	}
	if elapsed < 1800*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("elapsed = %v, want overall ~2s deadline", elapsed)
	}
	calls := m.Calls()
	if len(calls) != 2 || calls[0].Key != "hang1" || calls[1].Key != "hang2" {
		t.Fatalf("calls = %+v, want p1 then p2 bounded by overall deadline (p3 not called)", calls)
	}
	snap := engine.Snapshot()
	if snap.Totals.Requests != 1 || snap.Totals.Failures != 1 || snap.Totals.Fallbacks != 1 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["timeout"] != 1 || snap.Pairs[1].FailuresByReason["timeout"] != 1 {
		t.Fatalf("timeout cooldowns = %+v", snap.Pairs)
	}
	if snap.Pairs[2].Requests != 0 {
		t.Fatalf("p3 attempted after overall deadline: %+v", snap.Pairs[2])
	}
}
