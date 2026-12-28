package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const (
	liveReadLimit    = 32 << 20
	liveSetupTimeout = 10 * time.Second
	livePathPrefix   = "/ws/google.ai.generativelanguage."
	livePathSuffix   = ".GenerativeService.BidiGenerateContent"
)

// LiveSession is an upstream WebSocket that accepted the client's setup.
type LiveSession struct {
	engine *Engine
	sess   *routingSession
	won    *attempt
	conn   *websocket.Conn
	first  []byte
}

// liveConn carries the upstream connection through the shared attempt type.
type liveConn struct {
	UpstreamStream
	conn *websocket.Conn
}

func (c *liveConn) Close() error { return c.conn.CloseNow() }

// OpenLive connects a Live API client. setup is the client's first message. The
// chain is walked until an upstream confirms the setup.
func (e *Engine) OpenLive(ctx context.Context, setup []byte) (*LiveSession, error) {
	var doc map[string]json.RawMessage
	var body map[string]json.RawMessage
	if json.Unmarshal(setup, &doc) != nil || json.Unmarshal(doc["setup"], &body) != nil {
		return nil, &RouteError{StatusCode: http.StatusBadRequest, Code: "invalid_request_error", Message: "the first message must contain setup"}
	}
	var modelName string
	_ = json.Unmarshal(body["model"], &modelName)
	route := e.route(modelName)
	if route == nil || route.kind != KindLive {
		return nil, &RouteError{StatusCode: http.StatusNotFound, Code: "model_not_found", Message: fmt.Sprintf("%q is not a live model of this proxy", modelName)}
	}
	sess, err := e.newSession(ctx, Request{Model: route.name}, false)
	if err != nil {
		return nil, err
	}
	var resumption struct {
		Handle string `json:"handle"`
	}
	_ = json.Unmarshal(body["sessionResumption"], &resumption)
	if key, known := e.handles.get(resumption.Handle); known {
		// A resumption handle is only valid on the model and project that made it.
		for i := range route.models {
			for _, project := range route.models[i].projects {
				if other := (pairKey{route.models[i].id, project.name}); other != key {
					sess.tried[other] = true
				}
			}
		}
	}
	won, err := e.race(sess, func(ctx context.Context, cand *candidate) *attempt {
		return e.dialLive(ctx, sess, cand, body)
	})
	if err != nil {
		sess.cancel()
		return nil, err
	}
	return &LiveSession{engine: e, sess: sess, won: won, conn: won.stream.(*liveConn).conn, first: won.chunk}, nil
}

func liveURL(project *compiledProject) string {
	base := strings.Replace(project.baseURL, "http", "ws", 1)
	return base + livePathPrefix + project.apiVersion + livePathSuffix
}

func (e *Engine) dialLive(ctx context.Context, sess *routingSession, cand *candidate, body map[string]json.RawMessage) *attempt {
	result := &attempt{cand: cand}
	started := time.Now()
	budget := newAttemptBudget(ctx, liveSetupTimeout)
	fail := func(cls failureClass) *attempt {
		budget.stop()
		result.cls = cls
		return result
	}
	conn, response, err := websocket.Dial(budget.ctx, liveURL(cand.project), &websocket.DialOptions{
		HTTPHeader: http.Header{"X-Goog-Api-Key": {cand.project.apiKey}},
	})
	if err != nil {
		if response != nil && response.StatusCode >= 400 {
			return fail(classifyResponse(response.StatusCode, response.Header, nil, e.cfg.d, e.cfg.keys, e.now()))
		}
		return fail(classifyTransportError(sess.ctx, budget.ctx, err, e.cfg.d))
	}
	conn.SetReadLimit(liveReadLimit)
	setup := make(map[string]json.RawMessage, len(body))
	for name, value := range body {
		setup[name] = value
	}
	setup["model"], _ = json.Marshal("models/" + cand.key.Model)
	message, _ := json.Marshal(map[string]any{"setup": setup})
	var first []byte
	if err = conn.Write(budget.ctx, websocket.MessageText, message); err == nil {
		_, first, err = conn.Read(budget.ctx)
	}
	if err != nil {
		_ = conn.CloseNow()
		return fail(e.classifyLiveError(sess, budget, err))
	}
	budget.timer.Stop()
	result.firstByte = time.Since(started)
	result.stream, result.chunk, result.budget = &liveConn{conn: conn}, first, budget
	result.cls = failureClass{kind: failSuccess, status: http.StatusOK}
	return result
}

// classifyLiveError maps close codes and reasons to the HTTP failure classes.
func (e *Engine) classifyLiveError(sess *routingSession, budget *attemptBudget, err error) failureClass {
	var closed websocket.CloseError
	if budget.ctx.Err() != nil || !errors.As(err, &closed) {
		return classifyTransportError(sess.ctx, budget.ctx, err, e.cfg.d)
	}
	reason := strings.ToLower(closed.Reason)
	contains := func(words ...string) bool {
		for _, word := range words {
			if strings.Contains(reason, word) {
				return true
			}
		}
		return false
	}
	status := http.StatusBadGateway
	switch {
	case contains("quota", "resource_exhausted", "rate limit"):
		status = http.StatusTooManyRequests
	case contains("api key", "unauthenticated"):
		status = http.StatusUnauthorized
	case contains("not found", "not supported for bidi"):
		status = http.StatusNotFound
	case contains("permission", "denied"):
		status = http.StatusForbidden
	case closed.Code == websocket.StatusInvalidFramePayloadData, closed.Code == websocket.StatusPolicyViolation:
		status = http.StatusBadRequest
	}
	body, _ := json.Marshal(map[string]any{"error": map[string]any{"code": status, "message": closed.Reason}})
	return classifyResponse(status, nil, body, e.cfg.d, e.cfg.keys, e.now())
}

// Upstream names the model and project serving the session.
func (l *LiveSession) Upstream() (model, project string) {
	return l.won.cand.key.Model, l.won.cand.key.Project
}

// Run relays messages both ways until either side closes. The route never
// changes after setup because a live session has server-side state.
func (l *LiveSession) Run(client *websocket.Conn) {
	e, cand := l.engine, l.won.cand
	defer l.sess.cancel()
	defer l.won.budget.stop()
	defer func() { _ = l.conn.CloseNow() }()
	ctx, cancel := context.WithCancel(l.won.budget.ctx)
	defer cancel()

	type ending struct {
		upstream bool
		err      error
	}
	endings := make(chan ending, 2)
	pump := func(dst, src *websocket.Conn, upstream bool) {
		for {
			kind, message, err := src.Read(ctx)
			if err != nil {
				endings <- ending{upstream, err}
				return
			}
			if upstream {
				e.handles.learn(message, cand.key)
			}
			if err = dst.Write(ctx, kind, message); err != nil {
				endings <- ending{!upstream, err}
				return
			}
		}
	}
	e.handles.learn(l.first, cand.key)
	// Google sends JSON in binary frames, and clients rely on that.
	if err := client.Write(ctx, websocket.MessageBinary, l.first); err != nil {
		e.succeed(cand)
		e.finishSuccess(l.sess, l.won, nil)
		return
	}
	go pump(l.conn, client, false)
	go pump(client, l.conn, true)
	end := <-endings

	code, reason := websocket.StatusNormalClosure, ""
	var closed websocket.CloseError
	if errors.As(end.err, &closed) {
		code, reason = closed.Code, closed.Reason
		if code == websocket.StatusNoStatusRcvd || code == websocket.StatusAbnormalClosure {
			code = websocket.StatusNormalClosure
		}
	} else if end.upstream {
		code, reason = websocket.StatusInternalError, "upstream connection lost"
	}
	reason = e.sanitize(reason)
	reason = reason[:min(len(reason), 120)]
	if !end.upstream {
		_ = l.conn.Close(code, reason)
	} else {
		_ = client.Close(code, reason)
	}
	if end.upstream && code != websocket.StatusNormalClosure && code != websocket.StatusGoingAway {
		cls := e.classifyLiveError(l.sess, l.won.budget, end.err)
		if cls.kind != failAborted {
			e.fail(l.sess, cand, cls)
			_ = e.finishFailure(l.sess, &RouteError{StatusCode: http.StatusBadGateway, Code: "upstream_stream_error", Message: cls.message}, cls.reason)
			return
		}
	}
	e.succeed(cand)
	e.finishSuccess(l.sess, l.won, nil)
}

// handleCache remembers which pair issued a session resumption handle.
type handleCache struct {
	mu    sync.Mutex
	pairs map[string]pairKey
	order []string
	limit int
}

func newHandleCache(limit int) *handleCache {
	return &handleCache{pairs: map[string]pairKey{}, limit: limit}
}

func (c *handleCache) get(handle string) (pairKey, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key, ok := c.pairs[handle]
	return key, ok && handle != ""
}

func (c *handleCache) learn(message []byte, key pairKey) {
	if len(message) > 64<<10 || !strings.Contains(string(message), `"newHandle"`) {
		return
	}
	var doc struct {
		Update struct {
			Handle string `json:"newHandle"`
		} `json:"sessionResumptionUpdate"`
	}
	if json.Unmarshal(message, &doc) != nil || doc.Update.Handle == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, known := c.pairs[doc.Update.Handle]; !known {
		c.order = append(c.order, doc.Update.Handle)
	}
	c.pairs[doc.Update.Handle] = key
	if len(c.order) > c.limit {
		delete(c.pairs, c.order[0])
		c.order = c.order[1:]
	}
}
