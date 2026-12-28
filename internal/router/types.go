// Package router implements model and project routing for the Gemini API:
// priority chains, per-(model, project) cooldowns, hedged attempts, and stats.
// It knows nothing about the HTTP server in front of it.
package router

import (
	"context"
	"errors"
	"net/http"
	"time"
)

const (
	// DefaultRouteName is the virtual model used by the top-level models list.
	DefaultRouteName = "gemini-routed"
	// DefaultBaseURL is the Google Gemini API base URL.
	DefaultBaseURL = "https://generativelanguage.googleapis.com"
	// DefaultAPIVersion is the Google Gemini API version.
	DefaultAPIVersion = "v1beta"
)

// UpstreamRequest is a protocol-agnostic HTTP request sent to the Gemini API.
type UpstreamRequest struct {
	Method  string
	URL     string
	Headers http.Header
	Body    []byte
}

// UpstreamResponse is a non-streaming upstream HTTP response.
type UpstreamResponse struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// UpstreamStream is an open streaming upstream response.
type UpstreamStream interface {
	StatusCode() int
	Headers() http.Header
	// Read returns the next raw chunk. When no more chunks remain it returns
	// done=true. err is non-nil for a transport/stream failure.
	Read(ctx context.Context) (chunk []byte, done bool, err error)
	// Close releases the upstream stream. It is safe to call more than once.
	Close() error
}

// Transport abstracts upstream HTTP calls so tests can script them.
type Transport interface {
	Do(ctx context.Context, req UpstreamRequest) (UpstreamResponse, error)
	OpenStream(ctx context.Context, req UpstreamRequest) (UpstreamStream, error)
}

// Request is one client call in native Gemini format.
type Request struct {
	// Model is the virtual model (route) name. Empty selects the first route.
	Model string
	// Action is the Gemini method; empty means generateContent.
	Action string
	Body   []byte
}

// Usage holds Google Gemini usageMetadata values when present.
type Usage struct {
	PromptTokens        int `json:"prompt_token_count,omitempty"`
	CandidatesTokens    int `json:"candidates_token_count,omitempty"`
	TotalTokens         int `json:"total_token_count,omitempty"`
	CachedContentTokens int `json:"cached_content_token_count,omitempty"`
	ThoughtsTokens      int `json:"thoughts_token_count,omitempty"`
}

// Result is a successful non-streaming execution result.
type Result struct {
	StatusCode int
	Headers    http.Header
	Body       []byte

	// Metadata describing which upstream route served the request.
	UpstreamModel string
	Project       string
	Attempts      int
	Fallbacks     int
	Usage         *Usage
}

// RouteError is the structured error returned when no route could serve the
// request, or when the request failed without fallback (for example HTTP 400).
type RouteError struct {
	StatusCode        int
	Code              string
	Message           string
	RetryAfterSeconds int
	Retryable         bool
}

// Error implements the error interface.
func (e *RouteError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code == "" {
		return e.Message
	}
	return e.Code + ": " + e.Message
}

// HTTPStatus returns the client-visible status code.
func (e *RouteError) HTTPStatus() int {
	if e == nil {
		return 0
	}
	return e.StatusCode
}

// Options carries injectable dependencies for tests.
type Options struct {
	// Now returns the current time. Defaults to time.Now.
	Now func() time.Time
	// Sleep waits for d or until ctx is done. Defaults to a timer select.
	Sleep func(ctx context.Context, d time.Duration) error
	// HistorySize optionally overrides config history_size. Zero keeps config.
	HistorySize int
}

// ErrNoUsableRoute is returned when the router is enabled but its config has
// no model/project with a usable API key.
var ErrNoUsableRoute = errors.New("config has no usable model/project route")

// errHedgeLost is the cancellation cause for attempts beaten by another one.
var errHedgeLost = errors.New("another attempt answered first")

// errAttemptTimeout is the cancellation cause used by the per-attempt budget.
var errAttemptTimeout = errors.New("upstream attempt timeout")
