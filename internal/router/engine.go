package router

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type pairKey struct {
	Model   string
	Project string
}

type compiledPair struct {
	key     pairKey
	project *compiledProject
}

type pairState struct {
	requests         int64
	successes        int64
	failures         int64
	hedgesLost       int64
	failuresByReason map[string]int64
	failureStreak    int
	cooldownLevel    int
	cooldownUntil    time.Time
	cooldownReason   string
	blocked          bool
	inFlight         int
	probeInFlight    bool
	avgFirstByte     time.Duration
	lastFirstByte    time.Duration
	lastError        string
	lastErrorStatus  int
	lastErrorReason  string
	lastUsedAt       time.Time
	lastSuccessAt    time.Time
	lastFailureAt    time.Time
}

// modelHealth tracks overload of a model across all projects. Google overloads
// a model as a whole, so switching projects does not help.
type modelHealth struct {
	signals      int
	level        int
	demotedUntil time.Time
}

type totalsState struct {
	requests, successes, failures, fallbacks, hedges, hedgeWins int64

	usageTotal Usage
}

// candidate is one claimed (model, project) attempt slot.
type candidate struct {
	key     pairKey
	model   *compiledModel
	project *compiledProject
	probe   bool
	hedge   bool
	started time.Time
}

// Engine owns routing state. State survives restarts when a state file is set.
type Engine struct {
	cfg       *compiledConfig
	transport Transport

	mu        sync.Mutex
	pairIndex map[pairKey]int
	order     []compiledPair
	states    []pairState
	health    map[string]*modelHealth
	enabled   map[string]map[string]bool // route -> model -> on
	rr        map[string]uint64
	totals    totalsState
	history   *eventRing
	handles   *handleCache

	store settingsStore

	now      func() time.Time
	sleep    func(ctx context.Context, d time.Duration) error
	loadedAt time.Time
}

// NewEngine compiles cfg. A nil transport uses net/http.
func NewEngine(cfg *Config, transport Transport, opts ...Options) (*Engine, error) {
	compiled, err := compileConfig(cfg)
	if err != nil {
		return nil, err
	}
	e := &Engine{
		cfg:       compiled,
		transport: transport,
		pairIndex: map[pairKey]int{},
		health:    map[string]*modelHealth{},
		enabled:   map[string]map[string]bool{},
		rr:        map[string]uint64{},
		handles:   newHandleCache(4096),
		now:       time.Now,
		sleep:     sleepContext,
	}
	if e.transport == nil {
		e.transport = NewDirectTransport(nil)
	}
	for _, opt := range opts {
		if opt.Now != nil {
			e.now = opt.Now
		}
		if opt.Sleep != nil {
			e.sleep = opt.Sleep
		}
		if opt.HistorySize > 0 {
			e.cfg.d.historySize = clampInt(opt.HistorySize, 1, 4096)
		}
	}
	e.loadedAt = e.now()
	e.history = newEventRing(e.cfg.d.historySize)
	for _, route := range e.cfg.routes {
		switches := map[string]bool{}
		e.enabled[route.name] = switches
		for mi := range route.models {
			model := &route.models[mi]
			switches[model.id] = model.defaultEnabled
			if e.health[model.id] == nil {
				e.health[model.id] = &modelHealth{}
			}
			for pi := range model.projects {
				key := pairKey{Model: model.id, Project: model.projects[pi].name}
				if _, known := e.pairIndex[key]; known {
					continue
				}
				e.pairIndex[key] = len(e.order)
				e.order = append(e.order, compiledPair{key: key, project: &model.projects[pi]})
				e.states = append(e.states, pairState{failuresByReason: map[string]int64{}})
			}
		}
	}
	return e, nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (e *Engine) route(name string) *compiledRoute {
	name = strings.TrimPrefix(strings.TrimSpace(name), "models/")
	if name == "" {
		return e.cfg.routes[0]
	}
	for _, route := range e.cfg.routes {
		if route.name == name {
			return route
		}
	}
	return nil
}

// ConfigSummary returns the loaded limits. It contains no secrets.
func (e *Engine) ConfigSummary() map[string]any {
	d := e.cfg.d
	seconds := func(v time.Duration) float64 { return v.Seconds() }
	return map[string]any{
		"max_attempts_per_project":           d.maxAttemptsPerProject,
		"max_attempts_per_request":           d.maxAttemptsPerRequest,
		"default_cooldown_seconds":           seconds(d.defaultCooldown),
		"auth_failure_cooldown_seconds":      seconds(d.authFailureCooldown),
		"permanent_failure_cooldown_seconds": seconds(d.permanentFailureCooldown),
		"server_failure_cooldown_seconds":    seconds(d.serverFailureCooldown),
		"max_cooldown_seconds":               seconds(d.maxCooldown),
		"attempt_timeout_seconds":            seconds(d.attemptTimeout),
		"unary_attempt_timeout_seconds":      seconds(d.unaryAttemptTimeout),
		"stream_idle_timeout_seconds":        seconds(d.streamIdleTimeout),
		"request_timeout_seconds":            seconds(d.requestTimeout),
		"model_failure_threshold":            d.modelFailureThreshold,
		"model_cooldown_seconds":             seconds(d.modelCooldown),
		"model_max_cooldown_seconds":         seconds(d.modelMaxCooldown),
	}
}

func (e *Engine) sanitize(message string) string { return sanitizeMessage(message, e.cfg.keys) }

func buildUpstreamRequest(project *compiledProject, modelID, action string, body []byte, stream bool) UpstreamRequest {
	if action == "" {
		action = "generateContent"
	}
	accept := "application/json"
	if stream {
		action, accept = "streamGenerateContent?alt=sse", "text/event-stream"
	}
	return UpstreamRequest{
		Method: http.MethodPost,
		URL:    project.baseURL + "/" + url.PathEscape(project.apiVersion) + "/models/" + url.PathEscape(modelID) + ":" + action,
		// The key travels only in this header, never in the URL.
		Headers: http.Header{
			"Content-Type":   {"application/json"},
			"Accept":         {accept},
			"X-Goog-Api-Key": {project.apiKey},
		},
		Body: body,
	}
}

func successHeaders(upstream http.Header) http.Header {
	contentType := upstream.Get("Content-Type")
	if contentType == "" {
		contentType = "application/json"
	}
	return http.Header{"Content-Type": {contentType}}
}

type routingSession struct {
	engine   *Engine
	route    *compiledRoute
	ctx      context.Context
	cancel   context.CancelFunc
	request  Request
	features map[string]bool
	stream   bool
	start    time.Time

	// The fields below are guarded by engine.mu.
	tried         map[pairKey]bool
	totalAttempts int
	finalized     bool

	// The fields below belong to the goroutine running race.
	fallbackCount       int
	lastFailedKey       *pairKey
	lastFailedClass     *failureClass
	rejected            *RouteError
	anyRateLimit        bool
	rateLimitRetryAfter int
}

func (e *Engine) newSession(ctx context.Context, req Request, stream bool) (*routingSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	route := e.route(req.Model)
	if route == nil {
		return nil, &RouteError{StatusCode: http.StatusNotFound, Code: "model_not_found", Message: fmt.Sprintf("model %q is not served by this proxy", req.Model)}
	}
	if route.kind == KindLive && stream {
		return nil, &RouteError{StatusCode: http.StatusBadRequest, Code: "invalid_request_error", Message: "this model only supports bidiGenerateContent over WebSocket"}
	}
	req.Body = dropModelField(req.Body)
	sess := &routingSession{
		engine:  e,
		route:   route,
		request: req,
		stream:  stream,
		start:   e.now(),
		tried:   map[pairKey]bool{},
	}
	if e.cfg.d.requestTimeout > 0 && route.kind != KindLive {
		sess.ctx, sess.cancel = context.WithTimeout(ctx, e.cfg.d.requestTimeout)
	} else {
		sess.ctx, sess.cancel = context.WithCancel(ctx)
	}
	for i := range route.models {
		if len(route.models[i].skip) > 0 {
			if doc, ok := decodeBody(req.Body); ok {
				sess.features = detectFeatures(doc)
			}
			break
		}
	}
	e.mu.Lock()
	e.totals.requests++
	e.mu.Unlock()
	return sess, nil
}

// attempt is the outcome of one candidate: a success or a classified failure.
type attempt struct {
	cand      *candidate
	cls       failureClass
	firstByte time.Duration

	response UpstreamResponse // unary success
	stream   UpstreamStream   // stream success
	chunk    []byte           // first stream chunk, already read
	budget   *attemptBudget
}

// attemptBudget cancels one upstream attempt when its timer expires.
type attemptBudget struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer
}

func newAttemptBudget(parent context.Context, limit time.Duration) *attemptBudget {
	ctx, cancel := context.WithCancelCause(parent)
	return &attemptBudget{ctx: ctx, cancel: cancel, timer: time.AfterFunc(limit, func() { cancel(errAttemptTimeout) })}
}

func (b *attemptBudget) stop() {
	b.timer.Stop()
	b.cancel(nil)
}

func attemptTimedOut(ctx context.Context) bool {
	return ctx != nil && errors.Is(context.Cause(ctx), errAttemptTimeout)
}

// runAttempt performs one candidate including bounded same-pair retries.
func (e *Engine) runAttempt(ctx context.Context, sess *routingSession, cand *candidate) *attempt {
	body := adaptBody(cand.model, sess.request.Body)
	for try := 0; ; try++ {
		result := e.tryOnce(ctx, sess, cand, body)
		if result.cls.kind == failSuccess || !result.cls.retryable || try >= e.cfg.d.maxAttemptsPerProject || ctx.Err() != nil {
			return result
		}
		backoff := min(e.cfg.d.retryBackoff<<min(try, 16), e.cfg.d.retryBackoffMax)
		if e.sleep(ctx, backoff) != nil || !e.reserveRetry(sess, cand) {
			return result
		}
		e.recordFailure(cand, result.cls)
	}
}

func (e *Engine) tryOnce(ctx context.Context, sess *routingSession, cand *candidate, body []byte) *attempt {
	d := &e.cfg.d
	result := &attempt{cand: cand}
	started := time.Now()
	request := buildUpstreamRequest(cand.project, cand.key.Model, sess.request.Action, body, sess.stream)
	if !sess.stream {
		budget := newAttemptBudget(ctx, d.unaryAttemptTimeout)
		defer budget.stop()
		response, err := e.transport.Do(budget.ctx, request)
		result.firstByte = time.Since(started)
		if err != nil {
			result.cls = classifyTransportError(sess.ctx, budget.ctx, err, *d)
			return result
		}
		result.response = response
		result.cls = classifyResponse(response.StatusCode, response.Headers, response.Body, *d, e.cfg.keys, e.now())
		return result
	}

	budget := newAttemptBudget(ctx, d.attemptTimeout)
	stream, err := e.transport.OpenStream(budget.ctx, request)
	if err != nil {
		result.cls = classifyTransportError(sess.ctx, budget.ctx, err, *d)
		budget.stop()
		return result
	}
	fail := func(cls failureClass) *attempt {
		result.cls = cls
		_ = stream.Close()
		budget.stop()
		return result
	}
	if status := stream.StatusCode(); status < 200 || status >= 300 {
		errorBody := readStreamErrorBody(budget.ctx, stream, 64<<10)
		if attemptTimedOut(budget.ctx) {
			return fail(classifyTransportError(sess.ctx, budget.ctx, errAttemptTimeout, *d))
		}
		return fail(classifyResponse(status, stream.Headers(), errorBody, *d, e.cfg.keys, e.now()))
	}
	for {
		chunk, done, errRead := stream.Read(budget.ctx)
		if len(chunk) > 0 {
			budget.timer.Stop()
			result.firstByte = time.Since(started)
			result.stream, result.chunk, result.budget = stream, chunk, budget
			result.cls = failureClass{kind: failSuccess, status: stream.StatusCode()}
			return result
		}
		if errRead == nil && done {
			errRead = errors.New("upstream stream ended before first chunk")
		}
		if errRead != nil {
			return fail(e.classifyRead(sess, budget, errRead))
		}
	}
}

// race runs the chain until one attempt answers. A failed attempt is replaced
// at once; a silent one gets a parallel competitor after the hedge delay.
func (e *Engine) race(sess *routingSession, run func(context.Context, *candidate) *attempt) (*attempt, error) {
	results := make(chan *attempt)
	running := map[*candidate]context.CancelCauseFunc{}
	launch := func(cand *candidate) {
		ctx, cancel := context.WithCancelCause(sess.ctx)
		running[cand] = cancel
		go func() { results <- run(ctx, cand) }()
	}
	// abandon cancels the attempts still running and settles them off-thread.
	abandon := func(settle func(*attempt)) {
		if len(running) == 0 {
			return
		}
		for _, cancel := range running {
			cancel(errHedgeLost)
		}
		go func(pending int) {
			for ; pending > 0; pending-- {
				settle(<-results)
			}
		}(len(running))
	}
	var hedgeTimer <-chan time.Time
	hedgesLeft, delay := sess.route.maxHedges, sess.route.hedgeAfter
	if !sess.stream && sess.route.kind != KindLive {
		delay = sess.route.unaryHedgeAfter
	}
	if delay > 0 && hedgesLeft > 0 && sess.request.Action != "countTokens" {
		ticker := time.NewTicker(delay)
		defer ticker.Stop()
		hedgeTimer = ticker.C
	}

	for {
		if len(running) == 0 {
			if sess.ctx.Err() != nil {
				return nil, e.contextFailure(sess)
			}
			if sess.rejected != nil {
				return nil, e.finishFailure(sess, sess.rejected, "invalid_request")
			}
			cand, limited := e.claim(sess, nil)
			if cand == nil {
				return nil, e.exhausted(sess, limited)
			}
			sess.noteFallback(cand)
			launch(cand)
		}
		select {
		case <-hedgeTimer:
			if hedgesLeft == 0 {
				hedgeTimer = nil
				continue
			}
			if cand, _ := e.claim(sess, running); cand != nil {
				hedgesLeft--
				launch(cand)
			}
		case result := <-results:
			delete(running, result.cand)
			cls := result.cls
			switch {
			case cls.kind == failSuccess:
				e.answered(result)
				abandon(e.settleLoser)
				return result, nil
			case cls.kind == failRequestTimeout:
				e.fail(sess, result.cand, cls)
				abandon(func(a *attempt) { e.fail(nil, a.cand, cls); a.discard() })
				return nil, e.contextFailure(sess)
			case cls.kind == failAborted:
				e.release(result.cand, cls.reason)
				abandon(e.settleLoser)
				return nil, e.finishFailure(sess, routeErrorForContext(context.Canceled), cls.reason)
			case cls.immediate:
				// The request itself was refused. Another model that is already
				// running may still accept it.
				e.fail(sess, result.cand, cls)
				if sess.rejected == nil {
					sess.rejected = &RouteError{StatusCode: cls.status, Code: "invalid_request_error", Message: cls.message}
				}
			default:
				e.fail(sess, result.cand, cls)
				if len(running) > 0 && sess.rejected == nil {
					if cand, _ := e.claim(sess, running); cand != nil {
						sess.noteFallback(cand)
						launch(cand)
					}
				}
			}
		}
	}
}

func (a *attempt) discard() {
	if a.stream != nil {
		_ = a.stream.Close()
		a.budget.stop()
	}
}

// Execute runs a non-streaming request.
func (e *Engine) Execute(ctx context.Context, req Request) (*Result, error) {
	sess, err := e.newSession(ctx, req, false)
	if err != nil {
		return nil, err
	}
	defer sess.cancel()
	if sess.route.kind == KindLive {
		return nil, e.finishFailure(sess, &RouteError{StatusCode: http.StatusBadRequest, Code: "invalid_request_error", Message: "this model only supports bidiGenerateContent over WebSocket"}, "invalid_request")
	}
	won, err := e.race(sess, func(ctx context.Context, cand *candidate) *attempt { return e.runAttempt(ctx, sess, cand) })
	if err != nil {
		return nil, err
	}
	usage := parseUsageFromJSON(won.response.Body)
	e.succeed(won.cand)
	attempts := e.finishSuccess(sess, won, usage)
	return &Result{
		StatusCode:    won.response.StatusCode,
		Headers:       successHeaders(won.response.Headers),
		Body:          won.response.Body,
		UpstreamModel: won.cand.key.Model,
		Project:       won.cand.key.Project,
		Attempts:      attempts,
		Fallbacks:     sess.fallbackCount,
		Usage:         usage,
	}, nil
}

// OpenStream returns once an upstream produced its first chunk, so every error
// before that point still has a real HTTP status.
func (e *Engine) OpenStream(ctx context.Context, req Request) (*StreamHandle, error) {
	sess, err := e.newSession(ctx, req, true)
	if err != nil {
		return nil, err
	}
	won, err := e.race(sess, func(ctx context.Context, cand *candidate) *attempt { return e.runAttempt(ctx, sess, cand) })
	if err != nil {
		sess.cancel()
		return nil, err
	}
	return &StreamHandle{engine: e, sess: sess, won: won}, nil
}

// classifyRead tells timeouts and cancellations from real stream errors.
func (e *Engine) classifyRead(sess *routingSession, budget *attemptBudget, err error) failureClass {
	if budget.ctx.Err() != nil {
		return classifyTransportError(sess.ctx, budget.ctx, err, e.cfg.d)
	}
	return classifyStreamReadError(sess.ctx, err, e.cfg.d, e.cfg.keys)
}

func readStreamErrorBody(ctx context.Context, stream UpstreamStream, limit int) []byte {
	var buf []byte
	for len(buf) < limit {
		chunk, done, err := stream.Read(ctx)
		buf = append(buf, chunk...)
		if err != nil || done {
			break
		}
	}
	return buf[:min(len(buf), limit)]
}

// StreamHandle is a committed upstream stream. Run must be called once.
type StreamHandle struct {
	engine *Engine
	sess   *routingSession
	won    *attempt
}

// Upstream names the model and project that answered.
func (h *StreamHandle) Upstream() (model, project string) {
	return h.won.cand.key.Model, h.won.cand.key.Project
}

// Run forwards raw chunks. After the first chunk the route never changes, so a
// later failure ends the stream with a RouteError.
func (h *StreamHandle) Run(ctx context.Context, emit func(chunk []byte) error) error {
	e, sess, cand, budget := h.engine, h.sess, h.won.cand, h.won.budget
	defer sess.cancel()
	defer budget.stop()
	defer func() { _ = h.won.stream.Close() }()
	if ctx != nil {
		stop := context.AfterFunc(ctx, sess.cancel)
		defer stop()
	}
	parser := &sseUsageParser{}
	chunk, done, err := h.won.chunk, false, error(nil)
	for {
		if len(chunk) > 0 {
			parser.Feed(chunk)
			if errEmit := emit(chunk); errEmit != nil {
				e.release(cand, "client_closed")
				return e.finishFailure(sess, &RouteError{StatusCode: http.StatusBadGateway, Code: "stream_error", Message: "client went away"}, "client_closed")
			}
		}
		if err != nil || done {
			break
		}
		budget.timer.Reset(e.cfg.d.streamIdleTimeout)
		chunk, done, err = h.won.stream.Read(budget.ctx)
		budget.timer.Stop()
	}
	if err == nil {
		parser.Finish()
		e.succeed(cand)
		e.finishSuccess(sess, h.won, parser.Usage())
		return nil
	}
	cls := e.classifyRead(sess, budget, err)
	switch cls.kind {
	case failAborted:
		e.release(cand, cls.reason)
		return e.finishFailure(sess, routeErrorForContext(context.Canceled), cls.reason)
	case failRequestTimeout:
		e.fail(sess, cand, cls)
		return e.finishFailure(sess, routeErrorForContext(context.DeadlineExceeded), cls.reason)
	}
	e.fail(sess, cand, cls)
	return e.finishFailure(sess, &RouteError{
		StatusCode: http.StatusBadGateway,
		Code:       "upstream_stream_error",
		Message:    "upstream stream failed after the response started: " + cls.message,
	}, cls.reason)
}

// claim picks the next pair. With running set it picks a hedge or replacement
// next to attempts already in flight. Preference: idle models, another project of
// a running model, overloaded models, last-resort models.
// limited reports that max_attempts_per_request stopped the search.
func (e *Engine) claim(sess *routingSession, running map[*candidate]context.CancelCauseFunc) (cand *candidate, limited bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if limit := e.cfg.d.maxAttemptsPerRequest; limit > 0 && sess.totalAttempts >= limit {
		return nil, true
	}
	now := e.now()
	busy := map[string]bool{}
	regularRunning := false
	for other := range running {
		busy[other.key.Model] = true
		regularRunning = regularRunning || !other.model.lastResort
	}
	var best *compiledModel
	var bestProject *compiledProject
	bestRank := math.MaxInt
	for mi := range sess.route.models {
		model := &sess.route.models[mi]
		if !e.enabled[sess.route.name][model.id] || sess.skips(model) || (regularRunning && model.lastResort) {
			continue
		}
		rank := mi
		if now.Before(e.health[model.id].demotedUntil) {
			rank += 10000
		}
		if model.lastResort {
			rank += 100000
		}
		if busy[model.id] {
			rank += 1000
		}
		if rank >= bestRank {
			continue
		}
		if project := e.pickProject(sess, model, now); project != nil {
			best, bestProject, bestRank = model, project, rank
		}
	}
	if best == nil {
		return nil, false
	}
	key := pairKey{Model: best.id, Project: bestProject.name}
	state := &e.states[e.pairIndex[key]]
	cand = &candidate{key: key, model: best, project: bestProject, probe: state.failureStreak > 0 || state.blocked, hedge: len(running) > 0, started: now}
	state.inFlight++
	state.requests++
	state.lastUsedAt = now
	state.probeInFlight = state.probeInFlight || cand.probe
	sess.tried[key] = true
	sess.totalAttempts++
	e.rr[best.id]++
	if cand.hedge {
		e.totals.hedges++
	}
	return cand, false
}

func (s *routingSession) skips(model *compiledModel) bool {
	for feature := range model.skip {
		if s.features[feature] {
			return true
		}
	}
	return false
}

// pickProject returns the least loaded healthy project of a model, round-robin
// on ties. Projects that just left a cooldown get one trial request at a time
// and only when no healthy project is left.
func (e *Engine) pickProject(sess *routingSession, model *compiledModel, now time.Time) *compiledProject {
	start := int(e.rr[model.id] % uint64(len(model.projects)))
	for _, trial := range []bool{false, true} {
		var best *compiledProject
		bestLoad := 0.0
		for k := range model.projects {
			project := &model.projects[(start+k)%len(model.projects)]
			key := pairKey{Model: model.id, Project: project.name}
			state := &e.states[e.pairIndex[key]]
			if sess.tried[key] || now.Before(state.cooldownUntil) {
				continue
			}
			// Blocked pairs wait for a background probe. Live models have none.
			if state.blocked && sess.route.kind != KindLive {
				continue
			}
			if (state.failureStreak > 0 || state.blocked) != trial || (trial && state.probeInFlight) {
				continue
			}
			if load := float64(state.inFlight) / float64(project.weight); best == nil || load < bestLoad {
				best, bestLoad = project, load
			}
		}
		if best != nil {
			return best
		}
	}
	return nil
}

func (e *Engine) reserveRetry(sess *routingSession, cand *candidate) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if limit := e.cfg.d.maxAttemptsPerRequest; limit > 0 && sess.totalAttempts >= limit {
		return false
	}
	sess.totalAttempts++
	e.states[e.pairIndex[cand.key]].requests++
	return true
}

func (s *routingSession) noteFallback(cand *candidate) {
	if s.lastFailedKey == nil {
		return
	}
	s.fallbackCount++
	e := s.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	e.totals.fallbacks++
	e.history.append(Event{
		Time: e.now(), Type: "fallback", RequestedModel: s.route.name,
		Model: s.lastFailedKey.Model, Project: s.lastFailedKey.Project,
		ToModel: cand.key.Model, ToProject: cand.key.Project,
		Reason: s.lastFailedClass.reason, StatusCode: s.lastFailedClass.status,
	})
}

func (e *Engine) recordFailure(cand *candidate, cls failureClass) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.countFailure(&e.states[e.pairIndex[cand.key]], cls)
}

func (e *Engine) countFailure(state *pairState, cls failureClass) {
	now := e.now()
	state.failures++
	state.failuresByReason[cls.reason]++
	state.lastError = e.sanitize(cls.message)
	state.lastErrorStatus = cls.status
	state.lastErrorReason = cls.reason
	state.lastFailureAt = now
	if cls.kind != failInvalidRequest {
		state.failureStreak++
	}
}

func (state *pairState) leave(cand *candidate) {
	state.inFlight--
	if cand.probe {
		state.probeInFlight = false
	}
}

// fail settles a failed attempt. sess may be nil for abandoned attempts.
func (e *Engine) fail(sess *routingSession, cand *candidate, cls failureClass) {
	e.mu.Lock()
	state := &e.states[e.pairIndex[cand.key]]
	state.leave(cand)
	e.countFailure(state, cls)
	if cls.cooldown > 0 {
		e.cool(state, cls)
	}
	if cls.kind == failServer || cls.kind == failRequestTimeout {
		e.overloaded(cand.key.Model)
	}
	e.mu.Unlock()
	e.store.changed()
	if sess == nil {
		return
	}
	key := cand.key
	sess.lastFailedKey, sess.lastFailedClass = &key, &cls
	if cls.kind == failRateLimit {
		sess.anyRateLimit = true
		if sess.rateLimitRetryAfter == 0 || cls.retryAfterSeconds < sess.rateLimitRetryAfter {
			sess.rateLimitRetryAfter = cls.retryAfterSeconds
		}
	}
}

func (e *Engine) cool(state *pairState, cls failureClass) {
	cooldown := cls.cooldown
	if cls.growing {
		cooldown = max(cooldown, min(cooldown<<min(state.cooldownLevel, 16), e.cfg.d.maxCooldown))
		state.cooldownLevel++
	}
	state.cooldownUntil = e.now().Add(cooldown)
	state.cooldownReason = cls.reason
	state.blocked = cls.blocked
}

// overloaded counts one overload signal and demotes the model at the threshold.
func (e *Engine) overloaded(modelID string) {
	health := e.health[modelID]
	health.signals++
	if health.signals < e.cfg.d.modelFailureThreshold || e.now().Before(health.demotedUntil) {
		return
	}
	pause := min(e.cfg.d.modelCooldown<<min(health.level, 16), e.cfg.d.modelMaxCooldown)
	health.demotedUntil = e.now().Add(pause)
	health.level++
	// One more signal after the pause is enough to demote it again.
	health.signals = e.cfg.d.modelFailureThreshold - 1
}

// answered records the latency of a winner and clears its model's overload.
func (e *Engine) answered(result *attempt) {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := &e.states[e.pairIndex[result.cand.key]]
	state.lastFirstByte = result.firstByte
	if state.avgFirstByte == 0 {
		state.avgFirstByte = result.firstByte
	} else {
		state.avgFirstByte = (state.avgFirstByte*7 + result.firstByte*3) / 10
	}
	*e.health[result.cand.key.Model] = modelHealth{}
	if result.cand.hedge {
		e.totals.hedgeWins++
	}
}

// settleLoser settles an attempt that was cancelled because another one won.
func (e *Engine) settleLoser(result *attempt) {
	result.discard()
	switch result.cls.kind {
	case failSuccess, failAborted, failRequestTimeout:
	default:
		// It failed on its own just before the cancellation reached it.
		e.fail(nil, result.cand, result.cls)
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	state := &e.states[e.pairIndex[result.cand.key]]
	state.leave(result.cand)
	state.hedgesLost++
	// A primary that needed help is slow. A hedge that lost says nothing.
	if !result.cand.hedge && result.cls.kind != failSuccess {
		e.overloaded(result.cand.key.Model)
	}
}

// release frees a slot without judging the pair, e.g. when the client left.
func (e *Engine) release(cand *candidate, reason string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := &e.states[e.pairIndex[cand.key]]
	state.leave(cand)
	state.failures++
	state.failuresByReason[reason]++
}

func (e *Engine) succeed(cand *candidate) {
	e.mu.Lock()
	state := &e.states[e.pairIndex[cand.key]]
	state.leave(cand)
	recovered := state.failureStreak > 0 || state.blocked
	e.recover(state)
	e.mu.Unlock()
	if recovered {
		e.store.changed()
	}
}

func (e *Engine) recover(state *pairState) {
	state.successes++
	state.failureStreak = 0
	state.cooldownLevel = 0
	state.cooldownUntil = time.Time{}
	state.cooldownReason = ""
	state.blocked = false
	state.lastSuccessAt = e.now()
}

func (e *Engine) finishSuccess(sess *routingSession, won *attempt, usage *Usage) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.totals.successes++
	if usage != nil {
		total := &e.totals.usageTotal
		total.PromptTokens += usage.PromptTokens
		total.CandidatesTokens += usage.CandidatesTokens
		total.TotalTokens += usage.TotalTokens
		total.CachedContentTokens += usage.CachedContentTokens
		total.ThoughtsTokens += usage.ThoughtsTokens
	}
	now := e.now()
	e.history.append(Event{
		Time: now, Type: "request", RequestedModel: sess.route.name,
		Model: won.cand.key.Model, Project: won.cand.key.Project,
		Success: true, Stream: sess.stream, Hedged: won.cand.hedge, StatusCode: http.StatusOK,
		Attempts: sess.totalAttempts, Fallbacks: sess.fallbackCount,
		// Time the client waited, including attempts that did not answer.
		FirstByteMS: (won.cand.started.Sub(sess.start) + won.firstByte).Milliseconds(),
		DurationMS:  now.Sub(sess.start).Milliseconds(), Usage: usage,
	})
	return sess.totalAttempts
}

func (e *Engine) finishFailure(sess *routingSession, routeErr *RouteError, reason string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if sess.finalized {
		return routeErr
	}
	sess.finalized = true
	e.totals.failures++
	now := e.now()
	event := Event{
		Time: now, Type: "request", RequestedModel: sess.route.name, Stream: sess.stream,
		StatusCode: routeErr.StatusCode, Reason: reason, Error: e.sanitize(routeErr.Message),
		Attempts: sess.totalAttempts, Fallbacks: sess.fallbackCount, DurationMS: now.Sub(sess.start).Milliseconds(),
	}
	if sess.lastFailedKey != nil {
		event.Model, event.Project = sess.lastFailedKey.Model, sess.lastFailedKey.Project
	}
	e.history.append(event)
	return routeErr
}

func (e *Engine) contextFailure(sess *routingSession) error {
	reason := "canceled"
	if errors.Is(sess.ctx.Err(), context.DeadlineExceeded) {
		reason = "timeout"
	}
	return e.finishFailure(sess, routeErrorForContext(sess.ctx.Err()), reason)
}

// exhausted builds the client error when no pair is left to try.
func (e *Engine) exhausted(sess *routingSession, limited bool) error {
	reason := "unavailable"
	if sess.lastFailedClass != nil {
		reason = sess.lastFailedClass.reason
	}
	suffix := ""
	if limited {
		suffix = " (max_attempts_per_request reached)"
	}
	switch {
	case sess.anyRateLimit:
		return e.finishFailure(sess, &RouteError{
			StatusCode: http.StatusTooManyRequests, Code: "rate_limit_error", Retryable: true,
			Message:           "all projects are rate limited" + suffix,
			RetryAfterSeconds: max(1, sess.rateLimitRetryAfter),
		}, reason)
	case sess.lastFailedClass != nil:
		return e.finishFailure(sess, &RouteError{
			StatusCode: http.StatusServiceUnavailable, Code: "service_unavailable", Retryable: true,
			Message: fmt.Sprintf("all routes failed after %d attempt(s), last reason: %s%s", sess.totalAttempts, reason, suffix),
		}, reason)
	}
	remaining, cause := e.earliestCooldown(sess)
	if remaining == 0 {
		return e.finishFailure(sess, &RouteError{
			StatusCode: http.StatusServiceUnavailable, Code: "service_unavailable",
			Message: "no enabled model can serve this request",
		}, reason)
	}
	routeErr := &RouteError{
		StatusCode: http.StatusServiceUnavailable, Code: "service_unavailable", Retryable: true,
		Message:           fmt.Sprintf("all routes are cooling down, retry after %ds", ceilSeconds(remaining)),
		RetryAfterSeconds: ceilSeconds(remaining),
	}
	if strings.HasPrefix(cause, "quota") || cause == "rate_limit" {
		routeErr.StatusCode, routeErr.Code = http.StatusTooManyRequests, "rate_limit_error"
	}
	return e.finishFailure(sess, routeErr, "cooldown")
}

func (e *Engine) earliestCooldown(sess *routingSession) (remaining time.Duration, reason string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	for mi := range sess.route.models {
		model := &sess.route.models[mi]
		if !e.enabled[sess.route.name][model.id] || sess.skips(model) {
			continue
		}
		for pi := range model.projects {
			state := &e.states[e.pairIndex[pairKey{model.id, model.projects[pi].name}]]
			if left := state.cooldownUntil.Sub(now); left > 0 && (remaining == 0 || left < remaining) {
				remaining, reason = left, state.cooldownReason
			}
		}
	}
	return remaining, reason
}

func ceilSeconds(d time.Duration) int {
	return max(0, int(math.Ceil(d.Seconds())))
}

func routeErrorForContext(err error) *RouteError {
	if errors.Is(err, context.DeadlineExceeded) {
		return &RouteError{StatusCode: http.StatusGatewayTimeout, Code: "timeout", Message: "request deadline exceeded", Retryable: true}
	}
	return &RouteError{StatusCode: http.StatusServiceUnavailable, Code: "request_canceled", Message: "request canceled"}
}
