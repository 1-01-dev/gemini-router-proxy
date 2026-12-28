package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/1-01-dev/gemini-router-proxy/internal/router"
)

const (
	clientKey = "client-key-for-tests"
	adminKey  = "admin-key-for-tests-1"
)

func newProxy(t *testing.T, upstream http.HandlerFunc) *httptest.Server {
	t.Helper()
	google := httptest.NewServer(upstream)
	t.Cleanup(google.Close)
	path := filepath.Join(t.TempDir(), "config.yaml")
	config := `
api_keys: [` + clientKey + `]
admin_key: ` + adminKey + `
max_body_mb: 1
projects:
  project-1: {api_key: upstream-secret, base_url: "` + google.URL + `"}
routes:
  - name: gemini-routed
    models: [{id: flash}, {id: lite}]
  - name: gemini-routed-live
    kind: live
    models: [{id: live-model}]
`
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := router.NewEngine(cfg.Router, nil)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(New(cfg, engine))
	t.Cleanup(proxy.Close)
	return proxy
}

func send(t *testing.T, method, url, key, body string) (*http.Response, string) {
	t.Helper()
	request, _ := http.NewRequest(method, url, strings.NewReader(body))
	request.Header.Set("X-Goog-Api-Key", key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, _ := io.ReadAll(response.Body)
	return response, string(raw)
}

func TestProxyEndpoints(t *testing.T) {
	seen := make(chan string, 10)
	proxy := newProxy(t, func(w http.ResponseWriter, r *http.Request) {
		seen <- r.URL.Path + " " + r.Header.Get("X-Goog-Api-Key")
		if strings.HasSuffix(r.URL.Path, ":streamGenerateContent") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"candidates\":[]}\n\n")
			return
		}
		_, _ = io.WriteString(w, `{"totalTokens":3}`)
	})
	base := proxy.URL + "/v1beta/models"

	for _, key := range []string{"", "wrong", adminKey} {
		if response, _ := send(t, "POST", base+"/gemini-routed:generateContent", key, "{}"); response.StatusCode != 401 {
			t.Fatalf("key %q: status %d", key, response.StatusCode)
		}
	}
	response, body := send(t, "GET", base, clientKey, "")
	if response.StatusCode != 200 || !strings.Contains(body, "models/gemini-routed-live") || strings.Contains(body, "flash") {
		t.Fatalf("models = %d %s", response.StatusCode, body)
	}
	response, body = send(t, "POST", base+"/gemini-routed:generateContent", clientKey, "{}")
	if response.StatusCode != 200 || response.Header.Get("X-Router-Model") != "flash" || body != `{"totalTokens":3}` {
		t.Fatalf("generate = %d %v %s", response.StatusCode, response.Header, body)
	}
	if got := <-seen; got != "/v1beta/models/flash:generateContent upstream-secret" {
		t.Fatalf("upstream saw %s", got)
	}
	if response, _ = send(t, "POST", base+"/gemini-routed:countTokens", clientKey, "{}"); response.StatusCode != 200 {
		t.Fatalf("countTokens = %d", response.StatusCode)
	}
	if got := <-seen; !strings.HasPrefix(got, "/v1beta/models/flash:countTokens") {
		t.Fatalf("upstream saw %s", got)
	}
	response, body = send(t, "POST", base+"/gemini-routed:streamGenerateContent?alt=sse", clientKey, "{}")
	if response.Header.Get("Content-Type") != "text/event-stream" || body != "data: {\"candidates\":[]}\n\n" {
		t.Fatalf("stream = %v %q", response.Header, body)
	}
	if response, body = send(t, "POST", base+"/unknown:generateContent", clientKey, "{}"); response.StatusCode != 404 || !strings.Contains(body, `"NOT_FOUND"`) {
		t.Fatalf("unknown model = %d %s", response.StatusCode, body)
	}
	if response, _ = send(t, "POST", base+"/gemini-routed-live:generateContent", clientKey, "{}"); response.StatusCode != 400 {
		t.Fatalf("live over HTTP = %d", response.StatusCode)
	}
	if response, _ = send(t, "POST", base+"/gemini-routed:generateContent", clientKey, strings.Repeat(" ", 2<<20)); response.StatusCode != 413 {
		t.Fatalf("large body = %d", response.StatusCode)
	}
}

func TestStatsAndSettingsNeedAdminKeyAndHideSecrets(t *testing.T) {
	proxy := newProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		_, _ = io.WriteString(w, `{"error":{"code":400,"message":"key upstream-secret is odd"}}`)
	})
	if _, body := send(t, "POST", proxy.URL+"/v1beta/models/gemini-routed:generateContent", clientKey, "{}"); strings.Contains(body, "upstream-secret") {
		t.Fatalf("error leaks key: %s", body)
	}
	for _, method := range []string{"PUT", "DELETE"} {
		if response, _ := send(t, method, proxy.URL+"/api/settings", clientKey, "{}"); response.StatusCode != 401 {
			t.Fatalf("%s with a client key = %d", method, response.StatusCode)
		}
	}
	response, body := send(t, "PUT", proxy.URL+"/api/settings", adminKey, `{"gemini-routed":{"flash":false,"lite":false}}`)
	if response.StatusCode != 200 {
		t.Fatalf("update = %d %s", response.StatusCode, body)
	}
	if _, body = send(t, "GET", proxy.URL+"/v1beta/models", clientKey, ""); strings.Contains(body, `"models/gemini-routed"`) {
		t.Fatalf("disabled route still listed: %s", body)
	}
	if response, _ = send(t, "PUT", proxy.URL+"/api/settings", adminKey, `{"nope":{"x":true}}`); response.StatusCode != 400 {
		t.Fatalf("unknown route = %d", response.StatusCode)
	}
	for _, path := range []string{"/", "/app.js", "/style.css", "/api/stats"} {
		response, body = send(t, "GET", proxy.URL+path, adminKey, "")
		for _, secret := range []string{"upstream-secret", clientKey, adminKey} {
			if response.StatusCode != 200 || strings.Contains(body, secret) {
				t.Fatalf("%s: status %d or leaked secret", path, response.StatusCode)
			}
		}
	}
	if response, _ = send(t, "GET", proxy.URL+"/api/stats", "", ""); response.StatusCode != 401 {
		t.Fatalf("stats without key = %d", response.StatusCode)
	}
}

func TestLiveEndpoint(t *testing.T) {
	proxy := newProxy(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent" {
			t.Errorf("upstream path = %s", r.URL.Path)
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_, _, _ = conn.Read(r.Context())
		_ = conn.Write(r.Context(), websocket.MessageBinary, []byte(`{"setupComplete":{}}`))
		_ = conn.Close(websocket.StatusNormalClosure, "bye")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	address := proxy.URL + "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
	if _, response, err := websocket.Dial(ctx, address, nil); err == nil || response.StatusCode != 401 {
		t.Fatalf("no key: %v", err)
	}
	conn, _, err := websocket.Dial(ctx, address+"?key="+clientKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Write(ctx, websocket.MessageText, []byte(`{"setup":{"model":"models/gemini-routed-live"}}`))
	if _, message, err := conn.Read(ctx); err != nil || string(message) != `{"setupComplete":{}}` {
		t.Fatalf("read = %s, %v", message, err)
	}
	if _, _, err = conn.Read(ctx); websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatalf("close = %v", err)
	}
}

func TestConfigRules(t *testing.T) {
	load := func(mode os.FileMode, content string) error {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		_, err := LoadConfig(path)
		return err
	}
	const routes = "\nmodels: [{id: m}]\n"
	literal := "api_keys: [literal-client-key-1]\nprojects: {p: {api_key: literal}}" + routes
	if err := load(0o644, literal); err == nil || !strings.Contains(err.Error(), "chmod 600") {
		t.Fatalf("open file with keys: %v", err)
	}
	if err := load(0o600, literal); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_CLIENT", "client-key-from-env")
	t.Setenv("TEST_PROJECT", "project-key")
	if err := load(0o644, "api_keys: ['${TEST_CLIENT}']\nprojects: {p: {api_key: '${TEST_PROJECT}'}}"+routes); err != nil {
		t.Fatal(err)
	}
	if err := load(0o600, "projects: {p: {api_key: x}}"+routes); err == nil {
		t.Fatal("started without client keys")
	}
	if err := load(0o600, "api_keys: [short]\nprojects: {p: {api_key: x}}"+routes); err == nil || strings.Contains(err.Error(), "short") {
		t.Fatalf("short key: %v", err)
	}
}

func TestExampleConfig(t *testing.T) {
	t.Setenv("PROXY_API_KEY", clientKey)
	t.Setenv("GEMINI_KEY_1", "one")
	t.Setenv("GEMINI_KEY_2", "two")
	path := filepath.Join(t.TempDir(), "config.yaml")
	raw, err := os.ReadFile("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := router.NewEngine(cfg.Router, nil)
	if err != nil {
		t.Fatal(err)
	}
	if routes := engine.Settings(); len(routes) != 4 || routes[0].Models[0].Enabled || !routes[0].Models[3].LastResort {
		t.Fatalf("routes = %+v", routes)
	}
	if pairs := engine.Snapshot().Pairs; len(pairs) != 2*14 {
		t.Fatalf("pairs = %d, want 14 models on 2 projects", len(pairs))
	}
}
