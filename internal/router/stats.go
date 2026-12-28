package router

import (
	"encoding/json"
	"time"
)

// Event is one entry in the bounded in-memory history. It names projects and
// models but never contains API keys or request content.
type Event struct {
	Time           time.Time `json:"time"`
	Type           string    `json:"type"` // "request" or "fallback"
	RequestedModel string    `json:"requested_model,omitempty"`
	Model          string    `json:"upstream_model,omitempty"`
	Project        string    `json:"project,omitempty"`
	ToModel        string    `json:"to_upstream_model,omitempty"`
	ToProject      string    `json:"to_project,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	Error          string    `json:"error,omitempty"`
	StatusCode     int       `json:"status_code,omitempty"`
	Success        bool      `json:"success,omitempty"`
	Stream         bool      `json:"stream,omitempty"`
	Hedged         bool      `json:"hedged,omitempty"`
	Attempts       int       `json:"attempts,omitempty"`
	Fallbacks      int       `json:"fallbacks,omitempty"`
	FirstByteMS    int64     `json:"first_byte_ms,omitempty"`
	DurationMS     int64     `json:"duration_ms,omitempty"`
	Usage          *Usage    `json:"usage,omitempty"`
}

type eventRing struct {
	items []Event
	next  int
	count int
}

func newEventRing(capacity int) *eventRing {
	if capacity < 1 {
		capacity = 1
	}
	return &eventRing{items: make([]Event, capacity)}
}

func (r *eventRing) append(event Event) {
	if r == nil || len(r.items) == 0 {
		return
	}
	r.items[r.next] = event
	r.next = (r.next + 1) % len(r.items)
	if r.count < len(r.items) {
		r.count++
	}
}

// snapshotNewestFirst copies the ring in newest-first order.
func (r *eventRing) snapshotNewestFirst() []Event {
	if r == nil || r.count == 0 {
		return []Event{}
	}
	out := make([]Event, 0, r.count)
	capacity := len(r.items)
	for i := 0; i < r.count; i++ {
		idx := (r.next - 1 - i + capacity*2) % capacity
		out = append(out, r.items[idx])
	}
	return out
}

// PairSnapshot is the public state of one (model, project) pair.
type PairSnapshot struct {
	Model                    string           `json:"model"`
	Project                  string           `json:"project"`
	BaseURL                  string           `json:"base_url"`
	APIVersion               string           `json:"api_version"`
	Weight                   int              `json:"weight"`
	Requests                 int64            `json:"requests"`
	Successes                int64            `json:"successes"`
	Failures                 int64            `json:"failures"`
	HedgesLost               int64            `json:"hedges_lost"`
	FailuresByReason         map[string]int64 `json:"failures_by_reason"`
	FailureStreak            int              `json:"failure_streak"`
	Healthy                  bool             `json:"healthy"`
	Blocked                  bool             `json:"blocked"`
	CooldownUntil            string           `json:"cooldown_until,omitempty"`
	CooldownRemainingSeconds int              `json:"cooldown_remaining_seconds,omitempty"`
	CooldownReason           string           `json:"cooldown_reason,omitempty"`
	InFlight                 int              `json:"in_flight"`
	AvgFirstByteMS           int64            `json:"avg_first_byte_ms,omitempty"`
	LastFirstByteMS          int64            `json:"last_first_byte_ms,omitempty"`
	LastError                string           `json:"last_error,omitempty"`
	LastErrorStatus          int              `json:"last_error_status,omitempty"`
	LastErrorReason          string           `json:"last_error_reason,omitempty"`
	LastUsedAt               string           `json:"last_used_at,omitempty"`
	LastSuccessAt            string           `json:"last_success_at,omitempty"`
	LastFailureAt            string           `json:"last_failure_at,omitempty"`
}

// TotalsSnapshot summarizes client requests.
type TotalsSnapshot struct {
	Requests    int64 `json:"requests"`
	Successes   int64 `json:"successes"`
	Failures    int64 `json:"failures"`
	Fallbacks   int64 `json:"fallbacks"`
	Hedges      int64 `json:"hedges"`
	HedgeWins   int64 `json:"hedge_wins"`
	UsageTotals Usage `json:"usage_totals"`
}

// StatsSnapshot is a point-in-time copy of all routing state.
type StatsSnapshot struct {
	GeneratedAt  string          `json:"generated_at"`
	LoadedAt     string          `json:"loaded_at,omitempty"`
	Totals       TotalsSnapshot  `json:"totals"`
	Routes       []RouteSettings `json:"routes"`
	Pairs        []PairSnapshot  `json:"pairs"`
	History      []Event         `json:"history"`
	HistoryLimit int             `json:"history_limit"`
	Config       map[string]any  `json:"config,omitempty"`
}

// Snapshot copies the current state. It never includes API keys.
func (e *Engine) Snapshot() StatsSnapshot {
	now := e.now()
	routes := e.Settings()
	e.mu.Lock()
	defer e.mu.Unlock()
	pairs := make([]PairSnapshot, 0, len(e.order))
	for i, pair := range e.order {
		state := e.states[i]
		reasons := make(map[string]int64, len(state.failuresByReason))
		for reason, count := range state.failuresByReason {
			reasons[reason] = count
		}
		snap := PairSnapshot{
			Model:            pair.key.Model,
			Project:          pair.key.Project,
			BaseURL:          sanitizeBaseURL(pair.project.baseURL),
			APIVersion:       pair.project.apiVersion,
			Weight:           pair.project.weight,
			Requests:         state.requests,
			Successes:        state.successes,
			Failures:         state.failures,
			HedgesLost:       state.hedgesLost,
			FailuresByReason: reasons,
			FailureStreak:    state.failureStreak,
			Healthy:          state.failureStreak == 0 && !state.blocked,
			Blocked:          state.blocked,
			CooldownReason:   state.cooldownReason,
			InFlight:         state.inFlight,
			AvgFirstByteMS:   state.avgFirstByte.Milliseconds(),
			LastFirstByteMS:  state.lastFirstByte.Milliseconds(),
			LastError:        state.lastError,
			LastErrorStatus:  state.lastErrorStatus,
			LastErrorReason:  state.lastErrorReason,
			LastUsedAt:       formatTime(state.lastUsedAt),
			LastSuccessAt:    formatTime(state.lastSuccessAt),
			LastFailureAt:    formatTime(state.lastFailureAt),
		}
		if now.Before(state.cooldownUntil) {
			snap.CooldownRemainingSeconds = ceilSeconds(state.cooldownUntil.Sub(now))
			snap.CooldownUntil = formatTime(state.cooldownUntil)
			snap.Healthy = false
		}
		pairs = append(pairs, snap)
	}
	return StatsSnapshot{
		GeneratedAt: formatTime(now),
		LoadedAt:    formatTime(e.loadedAt),
		Totals: TotalsSnapshot{
			Requests:    e.totals.requests,
			Successes:   e.totals.successes,
			Failures:    e.totals.failures,
			Fallbacks:   e.totals.fallbacks,
			Hedges:      e.totals.hedges,
			HedgeWins:   e.totals.hedgeWins,
			UsageTotals: e.totals.usageTotal,
		},
		Routes:       routes,
		Pairs:        pairs,
		History:      e.history.snapshotNewestFirst(),
		HistoryLimit: e.cfg.d.historySize,
		Config:       e.ConfigSummary(),
	}
}

// SnapshotJSON serializes the snapshot as indented JSON.
func (e *Engine) SnapshotJSON() ([]byte, error) {
	return json.MarshalIndent(e.Snapshot(), "", "  ")
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}
