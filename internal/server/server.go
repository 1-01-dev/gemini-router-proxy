package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/1-01-dev/gemini-router-proxy/internal/router"
)

//go:embed web
var web embed.FS

// Server is the HTTP front of one router engine.
type Server struct {
	engine    *router.Engine
	apiKeys   [][32]byte
	adminKeys [][32]byte
	maxBody   int64
	mux       *http.ServeMux
}

// New builds the handler.
func New(cfg *Config, engine *router.Engine) *Server {
	s := &Server{engine: engine, maxBody: int64(cfg.MaxBodyMB) << 20, mux: http.NewServeMux()}
	for _, key := range cfg.APIKeys {
		s.apiKeys = append(s.apiKeys, sha256.Sum256([]byte(key)))
	}
	s.adminKeys = s.apiKeys
	if cfg.AdminKey != "" {
		s.adminKeys = [][32]byte{sha256.Sum256([]byte(cfg.AdminKey))}
	}

	s.mux.HandleFunc("GET /{$}", s.page("web/index.html", "text/html; charset=utf-8"))
	s.mux.HandleFunc("GET /app.js", s.page("web/app.js", "text/javascript; charset=utf-8"))
	s.mux.HandleFunc("GET /style.css", s.page("web/style.css", "text/css; charset=utf-8"))
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })

	s.mux.HandleFunc("GET /api/stats", s.auth(s.adminKeys, s.stats))
	s.mux.HandleFunc("PUT /api/settings", s.auth(s.adminKeys, s.updateSettings))
	s.mux.HandleFunc("DELETE /api/settings", s.auth(s.adminKeys, s.resetSettings))

	for _, version := range []string{"/v1beta", "/v1alpha", "/v1"} {
		s.mux.HandleFunc("GET "+version+"/models", s.auth(s.apiKeys, s.listModels))
		s.mux.HandleFunc("GET "+version+"/models/{model}", s.auth(s.apiKeys, s.getModel))
		s.mux.HandleFunc("POST "+version+"/models/{call}", s.auth(s.apiKeys, s.generate))
	}
	s.mux.HandleFunc("GET /ws/{service}", s.auth(s.apiKeys, s.live))
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	s.mux.ServeHTTP(w, r)
}

func (s *Server) page(name, contentType string) http.HandlerFunc {
	content, err := web.ReadFile(name)
	if err != nil {
		panic(err)
	}
	return func(w http.ResponseWriter, _ *http.Request) {
		header := w.Header()
		header.Set("Content-Type", contentType)
		header.Set("Cache-Control", "no-cache")
		header.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'")
		header.Set("Referrer-Policy", "no-referrer")
		_, _ = w.Write(content)
	}
}

func requestKey(r *http.Request) string {
	if key := r.Header.Get("X-Goog-Api-Key"); key != "" {
		return key
	}
	if scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " "); ok && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(token)
	}
	return r.URL.Query().Get("key")
}

func (s *Server) auth(keys [][32]byte, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sum := sha256.Sum256([]byte(requestKey(r)))
		match := 0
		for _, key := range keys {
			match |= subtle.ConstantTimeCompare(sum[:], key[:])
		}
		if match != 1 {
			writeError(w, &router.RouteError{StatusCode: http.StatusUnauthorized, Message: "missing or invalid API key"})
			return
		}
		next(w, r)
	}
}

var statusNames = map[int]string{
	400: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 403: "PERMISSION_DENIED", 404: "NOT_FOUND",
	413: "INVALID_ARGUMENT", 429: "RESOURCE_EXHAUSTED", 500: "INTERNAL", 502: "UNAVAILABLE", 503: "UNAVAILABLE", 504: "DEADLINE_EXCEEDED",
}

func errorDocument(err error) (int, int, map[string]any) {
	status, retryAfter, message := http.StatusBadGateway, 0, "internal error"
	var routeErr *router.RouteError
	if errors.As(err, &routeErr) {
		status, retryAfter, message = routeErr.StatusCode, routeErr.RetryAfterSeconds, routeErr.Message
	}
	name := statusNames[status]
	if name == "" {
		name = "UNKNOWN"
	}
	body := map[string]any{"code": status, "message": message, "status": name}
	if retryAfter > 0 {
		body["details"] = []any{map[string]any{
			"@type":      "type.googleapis.com/google.rpc.RetryInfo",
			"retryDelay": strconv.Itoa(retryAfter) + "s",
		}}
	}
	return status, retryAfter, map[string]any{"error": body}
}

// writeError answers in Google's error format so Gemini clients understand it.
func writeError(w http.ResponseWriter, err error) {
	status, retryAfter, document := errorDocument(err)
	if retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	}
	writeJSON(w, status, document)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Server) stats(w http.ResponseWriter, _ *http.Request) {
	customized, persistent := s.engine.SettingsInfo()
	writeJSON(w, http.StatusOK, struct {
		router.StatsSnapshot
		Customized bool `json:"settings_customized"`
		Persistent bool `json:"settings_persistent"`
	}{s.engine.Snapshot(), customized, persistent})
}

func (s *Server) updateSettings(w http.ResponseWriter, r *http.Request) {
	var update map[string]map[string]bool
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&update); err != nil {
		writeError(w, &router.RouteError{StatusCode: http.StatusBadRequest, Message: "expected {route: {model: true|false}}"})
		return
	}
	s.settingsResult(w, s.engine.UpdateSettings(update))
}

func (s *Server) resetSettings(w http.ResponseWriter, _ *http.Request) {
	s.settingsResult(w, s.engine.ResetSettings())
}

func (s *Server) settingsResult(w http.ResponseWriter, err error) {
	if err != nil {
		slog.Warn("settings update", "error", err)
		writeError(w, &router.RouteError{StatusCode: http.StatusBadRequest, Message: err.Error()})
		return
	}
	slog.Info("settings updated")
	writeJSON(w, http.StatusOK, s.engine.Settings())
}

func modelDocument(route router.RouteSettings) map[string]any {
	methods := []string{"generateContent", "streamGenerateContent", "countTokens"}
	if route.Kind == router.KindLive {
		methods = []string{"bidiGenerateContent"}
	}
	return map[string]any{
		"name": "models/" + route.Name, "version": "routed", "displayName": route.Name,
		"description":      "Virtual model with automatic fallback",
		"inputTokenLimit":  1048576,
		"outputTokenLimit": 65536, "supportedGenerationMethods": methods,
	}
}

func (s *Server) listModels(w http.ResponseWriter, _ *http.Request) {
	models := []any{}
	for _, route := range s.engine.ActiveRoutes() {
		models = append(models, modelDocument(route))
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": models})
}

func (s *Server) getModel(w http.ResponseWriter, r *http.Request) {
	for _, route := range s.engine.ActiveRoutes() {
		if route.Name == r.PathValue("model") {
			writeJSON(w, http.StatusOK, modelDocument(route))
			return
		}
	}
	writeError(w, &router.RouteError{StatusCode: http.StatusNotFound, Message: "model not found"})
}

func (s *Server) generate(w http.ResponseWriter, r *http.Request) {
	model, action, _ := strings.Cut(r.PathValue("call"), ":")
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		routeErr := &router.RouteError{StatusCode: http.StatusBadRequest, Message: "cannot read request body"}
		if errors.As(err, &tooLarge) {
			routeErr = &router.RouteError{StatusCode: http.StatusRequestEntityTooLarge, Message: fmt.Sprintf("request body exceeds %d MB", s.maxBody>>20)}
		}
		writeError(w, routeErr)
		return
	}
	request := router.Request{Model: model, Action: action, Body: body}
	started := time.Now()
	switch action {
	case "generateContent", "countTokens":
		result, err := s.engine.Execute(r.Context(), request)
		if err != nil {
			s.failed(w, r, model, started, err)
			return
		}
		w.Header().Set("Content-Type", result.Headers.Get("Content-Type"))
		w.Header().Set("X-Router-Model", result.UpstreamModel)
		w.Header().Set("X-Router-Project", result.Project)
		_, _ = w.Write(result.Body)
		slog.Info("request", "model", model, "upstream", result.UpstreamModel, "project", result.Project, "attempts", result.Attempts, "ms", time.Since(started).Milliseconds())
	case "streamGenerateContent":
		s.stream(w, r, request, started)
	default:
		writeError(w, &router.RouteError{StatusCode: http.StatusNotFound, Message: "unsupported method"})
	}
}

func (s *Server) failed(w http.ResponseWriter, r *http.Request, model string, started time.Time, err error) {
	slog.Warn("request failed", "model", model, "error", err, "ms", time.Since(started).Milliseconds())
	if r.Context().Err() == nil {
		writeError(w, err)
	}
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request, request router.Request, started time.Time) {
	handle, err := s.engine.OpenStream(r.Context(), request)
	if err != nil {
		s.failed(w, r, request.Model, started, err)
		return
	}
	upstream, project := handle.Upstream()
	header := w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-store")
	header.Set("X-Accel-Buffering", "no")
	header.Set("X-Router-Model", upstream)
	header.Set("X-Router-Project", project)
	control := http.NewResponseController(w)
	firstChunk := time.Since(started)
	err = handle.Run(r.Context(), func(chunk []byte) error {
		if _, errWrite := w.Write(chunk); errWrite != nil {
			return errWrite
		}
		return control.Flush()
	})
	if err != nil {
		slog.Warn("stream failed", "model", request.Model, "upstream", upstream, "project", project, "error", err)
		if r.Context().Err() == nil {
			_, _, document := errorDocument(err)
			raw, _ := json.Marshal(document)
			_, _ = fmt.Fprintf(w, "\n\ndata: %s\n\n", raw)
		}
		return
	}
	slog.Info("request", "model", request.Model, "upstream", upstream, "project", project, "first_ms", firstChunk.Milliseconds(), "ms", time.Since(started).Milliseconds())
}

func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.PathValue("service"), ".GenerativeService.BidiGenerateContent") {
		writeError(w, &router.RouteError{StatusCode: http.StatusNotFound, Message: "unsupported WebSocket service"})
		return
	}
	// Every connection carries the API key itself and there are no cookies, so
	// a foreign origin gains nothing.
	client, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
	if err != nil {
		return
	}
	defer func() { _ = client.CloseNow() }()
	client.SetReadLimit(s.maxBody)
	setupCtx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	_, setup, err := client.Read(setupCtx)
	cancel()
	if err != nil {
		return
	}
	session, err := s.engine.OpenLive(r.Context(), setup)
	if err != nil {
		slog.Warn("live failed", "error", err)
		status, _, document := errorDocument(err)
		code := websocket.StatusInternalError
		if status >= 400 && status < 500 && status != http.StatusTooManyRequests {
			code = websocket.StatusPolicyViolation
		}
		reason, _ := document["error"].(map[string]any)["message"].(string)
		_ = client.Close(code, reason[:min(len(reason), 120)])
		return
	}
	upstream, project := session.Upstream()
	started := time.Now()
	slog.Info("live started", "upstream", upstream, "project", project)
	session.Run(client)
	slog.Info("live ended", "upstream", upstream, "project", project, "seconds", int(time.Since(started).Seconds()))
}
