package router

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func ptr[T any](v T) *T { return &v }

func hang(r *http.Request) {
	select {
	case <-r.Context().Done():
	case <-time.After(5 * time.Second):
	}
}

func writeSSE(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	writeSSEChunk(w, w.(http.Flusher), fmt.Sprintf(`data: {"candidates":[{"content":{"parts":[{"text":%q}]}}]}`, text))
}

func keys(prefix string, n int) []ProjectConfig {
	var out []ProjectConfig
	for i := 1; i <= n; i++ {
		out = append(out, ProjectConfig{Name: fmt.Sprintf("p%d", i), APIKey: fmt.Sprintf("%s-%d", prefix, i)})
	}
	return out
}

func hedgedConfig(url string, models ...ModelConfig) *Config {
	cfg := baseTestConfig(url, models...)
	cfg.MaxHedges = ptr(1)
	cfg.HedgeAfterSeconds = ptr(0.05)
	cfg.UnaryHedgeAfterSeconds = ptr(0.05)
	return cfg
}

func waitIdle(t *testing.T, e *Engine) StatsSnapshot {
	t.Helper()
	for range 200 {
		snap, busy := e.Snapshot(), false
		for _, pair := range snap.Pairs {
			busy = busy || pair.InFlight != 0
		}
		if !busy {
			return snap
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("attempts still in flight")
	return StatsSnapshot{}
}

func readAll(t *testing.T, e *Engine, body string) (text, model string) {
	t.Helper()
	handle, err := e.OpenStream(context.Background(), Request{Body: []byte(body)})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	var out strings.Builder
	if err := handle.Run(context.Background(), func(chunk []byte) error { out.Write(chunk); return nil }); err != nil {
		t.Fatalf("Run: %v", err)
	}
	model, _ = handle.Upstream()
	return out.String(), model
}

func TestHedgeAnswersWhilePrimaryHangsAndDemotesModel(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	var liteCalls atomic.Int32
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Model == "flash" {
			hang(r)
			return
		}
		if liteCalls.Add(1) == 3 {
			// Slow enough for a hedge, which must not go to the demoted model.
			time.Sleep(150 * time.Millisecond)
		}
		writeSSE(w, "lite")
	})
	e := newTestEngine(t, hedgedConfig(m.server.URL, ModelConfig{ID: "flash", Projects: keys("k", 3)}, ModelConfig{ID: "lite", Projects: keys("k", 3)}), clock)
	for i := range 3 {
		started := time.Now()
		if text, model := readAll(t, e, `{}`); model != "lite" || !strings.Contains(text, "lite") {
			t.Fatalf("answer %d from %s: %s", i, model, text)
		}
		if elapsed := time.Since(started); elapsed > time.Second {
			t.Fatalf("answer %d took %v", i, elapsed)
		}
		waitIdle(t, e)
	}
	flash := 0
	for _, call := range m.Calls() {
		if call.Model == "flash" {
			flash++
		}
	}
	if flash != 2 {
		t.Fatalf("flash calls = %d, want 2 before demotion", flash)
	}
	snap := e.Snapshot()
	if snap.Totals.Hedges != 3 || snap.Totals.Failures != 0 || snap.Routes[0].Models[0].DemotedSeconds != 60 {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.Pairs[0].Failures != 0 || snap.Pairs[0].HedgesLost != 1 || !snap.Pairs[0].Healthy {
		t.Fatalf("a slow answer must not cool the project: %+v", snap.Pairs[0])
	}
	// The pause ends, one more slow answer demotes the model for twice as long.
	clock.Advance(61 * time.Second)
	readAll(t, e, `{}`)
	waitIdle(t, e)
	if got := e.Settings()[0].Models[0].DemotedSeconds; got != 120 {
		t.Fatalf("second demotion = %ds, want 120", got)
	}
}

func TestSlowPrimaryStillWinsWhenHedgeFails(t *testing.T) {
	t.Parallel()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Model == "flash" {
			time.Sleep(200 * time.Millisecond)
			writeGeminiOK(w, "flash")
			return
		}
		writeGeminiError(w, 400, "INVALID_ARGUMENT", "unsupported field", "")
	})
	e := newTestEngine(t, hedgedConfig(m.server.URL, ModelConfig{ID: "flash", Projects: keys("k", 1)}, ModelConfig{ID: "lite", Projects: keys("k", 1)}), nil)
	res, err := e.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil || res.UpstreamModel != "flash" {
		t.Fatalf("result = %+v, %v", res, err)
	}
}

func TestOverloadedModelIsLeftAfterThreshold(t *testing.T) {
	t.Parallel()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Model == "flash" {
			writeGeminiError(w, 503, "UNAVAILABLE", "overloaded", "")
			return
		}
		writeGeminiOK(w, "lite")
	})
	e := newTestEngine(t, baseTestConfig(m.server.URL, ModelConfig{ID: "flash", Projects: keys("k", 7)}, ModelConfig{ID: "lite", Projects: keys("k", 7)}), nil)
	res, err := e.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil || res.UpstreamModel != "lite" || res.Attempts != 3 {
		t.Fatalf("result = %+v, %v; want lite after 2 flash failures, not 7", res, err)
	}
}

const zeroQuota = `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Quota exceeded for metric: free_tier_requests, limit: 0, model: pro","details":[{"@type":"type.googleapis.com/google.rpc.QuotaFailure","violations":[{"quotaId":"GenerateRequestsPerDayPerProjectPerModel-FreeTier"}]},{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"30s"}]}}`

func TestZeroQuotaIsProbedInBackgroundAndSurvivesRestart(t *testing.T) {
	t.Parallel()
	clock := newFakeClock() // 2026-01-01 00:00 UTC is 16:00 in California
	quota := false
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Model == "pro" && !quota {
			w.WriteHeader(429)
			_, _ = io.WriteString(w, zeroQuota)
			return
		}
		writeGeminiOK(w, call.Model)
	})
	cfg := func() *Config {
		return baseTestConfig(m.server.URL, ModelConfig{ID: "pro", Projects: keys("secret-key", 2)}, ModelConfig{ID: "lite", Projects: keys("secret-key", 2)})
	}
	path := filepath.Join(t.TempDir(), "state.json")
	open := func(cfg *Config) *Engine {
		e := newTestEngine(t, cfg, clock)
		if err := e.UseStateFile(path); err != nil {
			t.Fatal(err)
		}
		return e
	}
	ask := func(e *Engine, model string, attempts int) {
		t.Helper()
		res, err := e.Execute(context.Background(), Request{Body: []byte(`{}`)})
		if err != nil || res.UpstreamModel != model || res.Attempts != attempts {
			t.Fatalf("result = %+v, %v; want %s in %d", res, err, model, attempts)
		}
	}
	e := open(cfg())
	ask(e, "lite", 3)
	pair := e.Snapshot().Pairs[0]
	if !pair.Blocked || pair.CooldownReason != "quota_zero" || pair.CooldownRemainingSeconds != 8*3600+60 {
		t.Fatalf("pair = %+v", pair)
	}
	if err := e.SaveState(); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	info, _ := os.Stat(path)
	if strings.Contains(string(raw), "secret-key") || info.Mode().Perm() != 0o600 {
		t.Fatalf("state file mode %v: %s", info.Mode(), raw)
	}

	e = open(cfg())
	ask(e, "lite", 1)
	replaced := cfg()
	replaced.Models[0].Projects = []ProjectConfig{{Name: "p1", APIKey: "other", BaseURL: m.server.URL}}
	if open(replaced).Snapshot().Pairs[0].Blocked {
		t.Fatal("a replaced key must start without the old block")
	}

	// Expiry alone does not send client requests to the blocked model.
	clock.Advance(9 * time.Hour)
	ask(e, "lite", 1)
	before := len(m.Calls())
	e.ProbeBlocked(context.Background())
	if n := len(m.Calls()) - before; n != 1 || !e.Snapshot().Pairs[0].Blocked {
		t.Fatalf("probes = %d, pair = %+v", n, e.Snapshot().Pairs[0])
	}
	quota = true
	clock.Advance(24 * time.Hour)
	e.ProbeBlocked(context.Background())
	ask(e, "pro", 1)
}

func TestCooldownGrowsWithoutHintAndDailyQuotaLastsUntilReset(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	body := `{"error":{"code":429,"message":"slow down"}}`
	m := newMockGemini(t, func(_ upstreamCall, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(429)
		_, _ = io.WriteString(w, body)
	})
	e := newTestEngine(t, baseTestConfig(m.server.URL, ModelConfig{ID: "m", Projects: keys("k", 1)}), clock)
	want := func(seconds int, reason string) {
		t.Helper()
		_, _ = e.Execute(context.Background(), Request{Body: []byte(`{}`)})
		if p := e.Snapshot().Pairs[0]; p.CooldownRemainingSeconds != seconds || p.CooldownReason != reason {
			t.Fatalf("cooldown = %d %s, want %d %s", p.CooldownRemainingSeconds, p.CooldownReason, seconds, reason)
		}
		clock.Advance(time.Duration(seconds) * time.Second)
	}
	want(30, "rate_limit")
	want(60, "rate_limit")
	want(120, "rate_limit")
	body = strings.Replace(zeroQuota, "limit: 0,", "limit: 20,", 1)
	want(8*3600+60-210, "quota_daily")
}

func TestSettingsApplyAtOnceAndPersist(t *testing.T) {
	t.Parallel()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) { writeGeminiOK(w, call.Model) })
	cfg := baseTestConfig(m.server.URL,
		ModelConfig{ID: "pro", Enabled: ptr(false), Projects: keys("k", 1)},
		ModelConfig{ID: "flash", Projects: keys("k", 1)},
		ModelConfig{ID: "lite", Projects: keys("k", 1)})
	path := filepath.Join(t.TempDir(), "state.json")
	e := newTestEngine(t, cfg, nil)
	if err := e.UseStateFile(path); err != nil {
		t.Fatal(err)
	}
	want := func(e *Engine, model string) {
		t.Helper()
		if res, err := e.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil || res.UpstreamModel != model {
			t.Fatalf("result = %+v, %v; want %s", res, err, model)
		}
	}
	want(e, "flash")
	if err := e.UpdateSettings(map[string]map[string]bool{DefaultRouteName: {"flash": false}}); err != nil {
		t.Fatal(err)
	}
	want(e, "lite")
	if e.UpdateSettings(map[string]map[string]bool{DefaultRouteName: {"lite": false, "nope": true}}) == nil {
		t.Fatal("unknown model accepted")
	}
	want(e, "lite")
	restarted := newTestEngine(t, cfg, nil)
	if err := restarted.UseStateFile(path); err != nil {
		t.Fatal(err)
	}
	want(restarted, "lite")
	if err := restarted.ResetSettings(); err != nil {
		t.Fatal(err)
	}
	want(restarted, "flash")
	if err := restarted.UpdateSettings(map[string]map[string]bool{DefaultRouteName: {"flash": false, "lite": false}}); err != nil {
		t.Fatal(err)
	}
	_, err := restarted.Execute(context.Background(), Request{Body: []byte(`{}`)})
	var routeErr *RouteError
	if !errors.As(err, &routeErr) || routeErr.StatusCode != 503 || len(restarted.ActiveRoutes()) != 0 {
		t.Fatalf("all off: %v", err)
	}
}

func TestLastResortAndFeatureSkipping(t *testing.T) {
	t.Parallel()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Model == "lite" {
			writeGeminiError(w, 429, "RESOURCE_EXHAUSTED", "quota", "5s")
			return
		}
		if strings.Contains(string(call.Body), "thinkingConfig") {
			t.Errorf("thinkingConfig reached gemma: %s", call.Body)
		}
		writeGeminiOK(w, call.Model)
	})
	e := newTestEngine(t, hedgedConfig(m.server.URL,
		ModelConfig{ID: "gemma", LastResort: true, SkipFeatures: []string{"tools", "media", "json_schema"}, DropThinkingConfig: true, Projects: keys("k", 1)},
		ModelConfig{ID: "lite", Projects: keys("k", 1)}), nil)
	res, err := e.Execute(context.Background(), Request{Body: []byte(`{"contents":[{"parts":[{"text":"hi"}]}],"generationConfig":{"thinkingConfig":{"thinkingLevel":"low"}}}`)})
	if err != nil || res.UpstreamModel != "gemma" || res.Attempts != 2 {
		t.Fatalf("result = %+v, %v", res, err)
	}
	for _, body := range []string{
		`{"tools":[{"functionDeclarations":[]}]}`,
		`{"contents":[{"parts":[{"functionResponse":{"name":"x"}}]}]}`,
		`{"contents":[{"parts":[{"inlineData":{"data":""}}]}]}`,
		`{"generationConfig":{"responseSchema":{"type":"OBJECT"}}}`,
	} {
		_, err := e.Execute(context.Background(), Request{Body: []byte(body)})
		var routeErr *RouteError
		if !errors.As(err, &routeErr) || routeErr.StatusCode != 429 {
			t.Fatalf("%s: err = %v, want 429 from the cooling model", body, err)
		}
	}
}

func TestLastResortWaitsForRegularModelsAndHedgesAmongItself(t *testing.T) {
	t.Parallel()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		switch call.Model {
		case "slow":
			time.Sleep(200 * time.Millisecond)
			writeGeminiOK(w, "slow")
		case "reserve-a":
			hang(r)
		default:
			writeGeminiOK(w, call.Model)
		}
	})
	reserves := []ModelConfig{{ID: "reserve-a", LastResort: true, Projects: keys("k", 1)}, {ID: "reserve-b", LastResort: true, Projects: keys("k", 1)}}
	for want, models := range map[string][]ModelConfig{
		"slow":      append([]ModelConfig{{ID: "slow", Projects: keys("k", 1)}}, reserves...),
		"reserve-b": reserves,
	} {
		e := newTestEngine(t, hedgedConfig(m.server.URL, models...), nil)
		if res, err := e.Execute(context.Background(), Request{Body: []byte(`{}`)}); err != nil || res.UpstreamModel != want {
			t.Fatalf("result = %+v, %v; want %s", res, err, want)
		}
	}
}

func TestTranscriptionBodies(t *testing.T) {
	t.Parallel()
	body := []byte(`{"systemInstruction":{"parts":[{"text":"x"}]},"contents":[{"role":"user","parts":[{"text":"Transcribe"},{"inlineData":{"mimeType":"audio/wav","data":"AA=="}}]}]}`)
	got := string(adaptBody(&compiledModel{audioOnly: true}, body))
	if got != `{"contents":[{"parts":[{"inlineData":{"data":"AA==","mimeType":"audio/wav"}}],"role":"user"}]}` {
		t.Fatalf("audio only = %s", got)
	}
	general := &compiledModel{defaultPrompt: "Write it down"}
	if got := string(adaptBody(general, []byte(got))); !strings.Contains(got, `{"text":"Write it down"}`) {
		t.Fatalf("prompt not added: %s", got)
	}
	if got := string(adaptBody(general, body)); strings.Contains(got, "Write it down") {
		t.Fatalf("client prompt replaced: %s", got)
	}
}

func TestVirtualModelNameIsRemovedFromBody(t *testing.T) {
	t.Parallel()
	if got := string(dropModelField([]byte(`{"contents":[],"model":"gemini-routed"}`))); got != `{"contents":[]}` {
		t.Fatalf("body = %s", got)
	}
	nested := `{"contents":[{"parts":[{"text":"\"model\""}],"role":"model"}]}`
	if got := string(dropModelField([]byte(nested))); got != nested {
		t.Fatalf("body = %s", got)
	}
}

func TestInvalidKeyWithStatus400MovesOn(t *testing.T) {
	t.Parallel()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Key == "k-1" {
			writeGeminiErrorWithReason(w, 400, "INVALID_ARGUMENT", "API_KEY_INVALID", "API key not valid")
			return
		}
		writeGeminiOK(w, "ok")
	})
	e := newTestEngine(t, baseTestConfig(m.server.URL, ModelConfig{ID: "m", Projects: keys("k", 2)}), nil)
	res, err := e.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil || res.Project != "p2" || e.Snapshot().Pairs[0].CooldownReason != "auth" {
		t.Fatalf("result = %+v, %v", res, err)
	}
}

func TestLiveFallbackRelayAndResumption(t *testing.T) {
	t.Parallel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		_, setup, _ := conn.Read(r.Context())
		key := r.Header.Get("X-Goog-Api-Key")
		if !strings.Contains(string(setup), `"models/live-b"`) {
			_ = conn.Close(websocket.StatusInternalError, "You exceeded your current quota")
			return
		}
		_ = conn.Write(r.Context(), websocket.MessageBinary, []byte(`{"setupComplete":{}}`))
		_ = conn.Write(r.Context(), websocket.MessageBinary, []byte(`{"sessionResumptionUpdate":{"newHandle":"h-`+key+`","resumable":true}}`))
		for {
			kind, message, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			_ = conn.Write(r.Context(), kind, message)
		}
	}))
	t.Cleanup(upstream.Close)
	cfg := baseTestConfig(upstream.URL)
	cfg.Routes = []RouteConfig{{Name: "live", Kind: KindLive, Models: []ModelConfig{
		{ID: "live-a", Projects: keys("k", 1)}, {ID: "live-b", Projects: keys("k", 3)},
	}}}
	for i := range cfg.Routes[0].Models {
		for j := range cfg.Routes[0].Models[i].Projects {
			cfg.Routes[0].Models[i].Projects[j].BaseURL = upstream.URL
		}
	}
	e := newTestEngine(t, cfg, nil)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		client, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_, setup, _ := client.Read(r.Context())
		session, err := e.OpenLive(r.Context(), setup)
		if err != nil {
			_ = client.Close(websocket.StatusPolicyViolation, err.Error())
			return
		}
		session.Run(client)
	}))
	t.Cleanup(proxy.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	talk := func(setup string) (handle string) {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, proxy.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		read := func() string {
			_, message, err := conn.Read(ctx)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			return string(message)
		}
		_ = conn.Write(ctx, websocket.MessageText, []byte(setup))
		if got := read(); got != `{"setupComplete":{}}` {
			t.Fatalf("setup answer = %s", got)
		}
		handle = read()
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"clientContent":{}}`))
		if got := read(); got != `{"clientContent":{}}` {
			t.Fatalf("echo = %s", got)
		}
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return handle
	}
	first := talk(`{"setup":{"model":"models/live","generationConfig":{}}}`)
	if !strings.Contains(first, "h-k-1") {
		t.Fatalf("handle = %s", first)
	}
	// Round-robin would pick another project; the handle pins the session.
	if again := talk(`{"setup":{"model":"models/live","sessionResumption":{"handle":"h-k-1"}}}`); again != first {
		t.Fatalf("resumed on %s, want %s", again, first)
	}
	snap := waitIdle(t, e)
	if snap.Pairs[0].CooldownReason != "rate_limit" || snap.Totals.Successes != 2 || snap.Totals.Failures != 0 {
		t.Fatalf("snapshot = %+v", snap)
	}
	if _, err := e.OpenLive(ctx, []byte(`{"setup":{"model":"models/other"}}`)); err == nil {
		t.Fatal("unknown live model accepted")
	}
}
