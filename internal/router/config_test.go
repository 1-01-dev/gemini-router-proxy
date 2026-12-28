package router

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseConfigEnvExpansionSharedProjectsAndEmptyLists(t *testing.T) {
	t.Setenv("TEST_GEMINI_KEY_A", "env-key-a")
	t.Setenv("TEST_GEMINI_KEY_B", "env-key-b")
	raw := `
max_attempts_per_project: 2
max_attempts_per_request: 0
attempt_timeout_seconds: 45
default_cooldown_seconds: 45
history_size: 12
projects:
  shared-a:
    name: shared-a
    api_key: "${TEST_GEMINI_KEY_A}"
    base_url: "https://example.invalid/"
    weight: 3
models:
  - id: "gemini-skip-empty"
    priority: 0
    projects: []
  - id: "gemini-pro"
    priority: 10
    projects:
      - ref: shared-a
      - name: literal-b
        api_key: literal-key-b
        api_version: v1
  - id: "gemini-flash"
    priority: 20
    projects:
      - name: shared-a
`
	cfg, errParse := ParseConfig([]byte(raw))
	if errParse != nil {
		t.Fatalf("ParseConfig: %v", errParse)
	}
	if cfg.MaxAttemptsPerProject != 2 || cfg.AttemptTimeoutSeconds != 45 || cfg.DefaultCooldownSeconds != 45 || cfg.HistorySize != 12 {
		t.Fatalf("config fields = %+v", cfg)
	}
	engine, errEngine := NewEngine(cfg, nil, Options{Now: newFakeClock().Now})
	if errEngine != nil {
		t.Fatalf("NewEngine: %v", errEngine)
	}
	if engine.cfg.d.attemptTimeout != 45*time.Second {
		t.Fatalf("attempt timeout compiled = %v, want 45s", engine.cfg.d.attemptTimeout)
	}
	snap := engine.Snapshot()
	if len(snap.Pairs) != 3 {
		t.Fatalf("pairs = %d, want 3 (empty model skipped)", len(snap.Pairs))
	}
	if snap.Pairs[0].Model != "gemini-pro" || snap.Pairs[0].Project != "shared-a" || snap.Pairs[0].BaseURL != "https://example.invalid" || snap.Pairs[0].Weight != 3 {
		t.Fatalf("pair 0 = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Project != "literal-b" || snap.Pairs[1].APIVersion != "v1" {
		t.Fatalf("pair 1 = %+v", snap.Pairs[1])
	}
	if snap.Pairs[2].Model != "gemini-flash" || snap.Pairs[2].Project != "shared-a" || snap.Pairs[2].APIVersion != DefaultAPIVersion {
		t.Fatalf("pair 2 = %+v", snap.Pairs[2])
	}
	rawStats, errJSON := engine.SnapshotJSON()
	if errJSON != nil {
		t.Fatalf("SnapshotJSON: %v", errJSON)
	}
	rawSummary, errSummary := json.Marshal(engine.ConfigSummary())
	if errSummary != nil {
		t.Fatalf("marshal summary: %v", errSummary)
	}
	for _, secret := range []string{"env-key-a", "env-key-b", "literal-key-b"} {
		if strings.Contains(string(rawStats), secret) {
			t.Fatalf("stats leaked secret %q", secret)
		}
		if strings.Contains(string(rawSummary), secret) {
			t.Fatalf("config summary leaked secret %q", secret)
		}
	}
}

func TestParseConfigNoUsableRoute(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: `models: []`},
		{name: "all projects empty", raw: `
models:
  - id: gemini-pro
    priority: 1
    projects: []
`},
		{name: "missing env key", raw: `
models:
  - id: gemini-pro
    priority: 1
    projects:
      - name: p
        api_key: "${DEFINITELY_UNSET_GEMINI_KEY_XYZ}"
`},
		{name: "bad ref", raw: `
models:
  - id: gemini-pro
    priority: 1
    projects:
      - ref: does-not-exist
`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, errParse := ParseConfig([]byte(tc.raw))
			if !errors.Is(errParse, ErrNoUsableRoute) {
				t.Fatalf("err = %v, want ErrNoUsableRoute", errParse)
			}
		})
	}
}

func TestLoadConfigFileAndPermissionMentions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "gemini-router.yaml")
	content := `
default_cooldown_seconds: 5
models:
  - id: gemini-test
    priority: 1
    projects:
      - name: p1
        api_key: literal-key
        base_url: https://example.invalid
`
	if errWrite := os.WriteFile(path, []byte(content), 0o600); errWrite != nil {
		t.Fatalf("write: %v", errWrite)
	}
	cfg, errLoad := LoadConfig(path)
	if errLoad != nil {
		t.Fatalf("LoadConfig: %v", errLoad)
	}
	if cfg.DefaultCooldownSeconds != 5 || len(cfg.Models) != 1 {
		t.Fatalf("cfg = %+v", cfg)
	}
}

func TestSharedProjectStateIsPerModelProjectPair(t *testing.T) {
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		if call.Model == "gemini-pro" {
			w.Header().Set("Retry-After", "20")
			writeGeminiError(w, http.StatusTooManyRequests, "RESOURCE_EXHAUSTED", "quota", "")
			return
		}
		writeGeminiOK(w, "flash ok")
	})
	cfg := &Config{
		DefaultCooldownSeconds: 30,
		HistorySize:            10,
		Projects: map[string]ProjectConfig{
			"shared": {Name: "shared", APIKey: "same-key", BaseURL: m.server.URL},
		},
		Models: []ModelConfig{
			{ID: "gemini-pro", Priority: 1, Projects: []ProjectConfig{{Ref: "shared"}}},
			{ID: "gemini-flash", Priority: 2, Projects: []ProjectConfig{{Ref: "shared"}}},
		},
	}
	engine := newTestEngine(t, cfg, clock)
	r1, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil || r1.UpstreamModel != "gemini-flash" {
		t.Fatalf("r1 = %+v, %v", r1, err)
	}
	r2, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
	if err != nil || r2.UpstreamModel != "gemini-flash" {
		t.Fatalf("r2 = %+v, %v", r2, err)
	}
	snap := engine.Snapshot()
	if snap.Pairs[0].Model != "gemini-pro" || snap.Pairs[0].CooldownRemainingSeconds != 20 {
		t.Fatalf("pro pair = %+v", snap.Pairs[0])
	}
	if snap.Pairs[1].Model != "gemini-flash" || snap.Pairs[1].CooldownRemainingSeconds != 0 || !snap.Pairs[1].Healthy || snap.Pairs[1].Successes != 2 {
		t.Fatalf("flash pair = %+v", snap.Pairs[1])
	}
	calls := m.Calls()
	if len(calls) != 3 {
		t.Fatalf("calls = %d, want 3 (pro failed once, flash twice)", len(calls))
	}
	for _, call := range calls {
		if call.Key != "same-key" {
			t.Fatalf("shared key not used: %+v", call)
		}
	}
	if calls[0].Model != "gemini-pro" || calls[1].Model != "gemini-flash" || calls[2].Model != "gemini-flash" {
		t.Fatalf("call order = %+v", calls)
	}
}

func TestRetryAfterParsing(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	headers := http.Header{"Retry-After": []string{"11"}}
	if seconds, ok := parseRetryAfterHeader(headers, now); !ok || seconds != 11 {
		t.Fatalf("integer Retry-After = %d, %v", seconds, ok)
	}
	future := now.Add(17 * time.Second).Format(http.TimeFormat)
	headers = http.Header{"Retry-After": []string{future}}
	if seconds, ok := parseRetryAfterHeader(headers, now); !ok || seconds != 17 {
		t.Fatalf("date Retry-After = %d, %v", seconds, ok)
	}
	body := []byte(`{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"34.2s"}]}}`)
	if seconds, ok := parseRetryInfo(body); !ok || seconds != 35 {
		t.Fatalf("RetryInfo = %d, %v", seconds, ok)
	}
	defaults := compiledDefaults{defaultCooldownSeconds: 60, defaultCooldown: 60 * time.Second}
	cls := classifyResponse(429, http.Header{}, []byte(`{"error":{"status":"RESOURCE_EXHAUSTED","message":"quota"}}`), defaults, nil, now)
	if cls.kind != failRateLimit || cls.retryAfterSeconds != 60 || cls.cooldown != 60*time.Second {
		t.Fatalf("429 default class = %+v", cls)
	}
	clsInfo := classifyResponse(429, http.Header{}, body, defaults, nil, now)
	if clsInfo.kind != failRateLimit || clsInfo.retryAfterSeconds != 35 {
		t.Fatalf("429 RetryInfo class = %+v", clsInfo)
	}
	cls400 := classifyResponse(400, http.Header{}, []byte(`{"error":{"message":"bad"}}`), defaults, nil, now)
	if cls400.kind != failInvalidRequest || !cls400.immediate || cls400.cooldown != 0 {
		t.Fatalf("400 class = %+v", cls400)
	}
	cls403Permanent := classifyResponse(403, http.Header{}, []byte(`{"error":{"status":"PERMISSION_DENIED","message":"API key not valid"}}`), defaults, []string{"secret"}, now)
	if cls403Permanent.kind != failForbiddenPermanent {
		t.Fatalf("403 permanent class = %+v", cls403Permanent)
	}
	cls403Quota := classifyResponse(403, http.Header{}, []byte(`{"error":{"status":"PERMISSION_DENIED","message":"Quota exceeded for quota metric"}}`), defaults, nil, now)
	if cls403Quota.kind != failForbiddenQuota {
		t.Fatalf("403 quota class = %+v", cls403Quota)
	}
	cls404 := classifyResponse(404, http.Header{}, []byte(`{"error":{"status":"NOT_FOUND","message":"model not found"}}`), defaults, nil, now)
	if cls404.kind != failForbiddenPermanent || cls404.reason != "model_not_found" {
		t.Fatalf("404 class = %+v", cls404)
	}
}

func TestSingle401ProjectDoesNotLoopEndless(t *testing.T) {
	clock := newFakeClock()
	m := newMockGemini(t, func(call upstreamCall, w http.ResponseWriter, r *http.Request) {
		writeGeminiError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "bad key", "")
	})
	cfg := baseTestConfig(m.server.URL, ModelConfig{ID: "model", Priority: 1, Projects: []ProjectConfig{{Name: "p", APIKey: "k"}}})
	engine := newTestEngine(t, cfg, clock)
	for i := 0; i < 3; i++ {
		_, err := engine.Execute(context.Background(), Request{Body: []byte(`{}`)})
		if err == nil {
			t.Fatal("expected error")
		}
	}
	if len(m.Calls()) != 1 {
		t.Fatalf("calls = %d, want 1 (401 marks project problematic)", len(m.Calls()))
	}
	snap := engine.Snapshot()
	if snap.Totals.Failures != 3 || snap.Totals.Requests != 3 {
		t.Fatalf("totals = %+v", snap.Totals)
	}
	if snap.Pairs[0].FailuresByReason["auth"] != 1 {
		t.Fatalf("pair reasons = %+v", snap.Pairs[0].FailuresByReason)
	}
}
