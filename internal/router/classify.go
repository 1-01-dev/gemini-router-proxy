package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type failureKind int

const (
	failSuccess failureKind = iota
	failRateLimit
	failAuth
	failForbiddenQuota
	failForbiddenPermanent
	failServer
	failInvalidRequest
	failAborted
	failRequestTimeout
)

type failureClass struct {
	kind              failureKind
	status            int // upstream HTTP status, 0 for transport failures
	reason            string
	message           string // sanitized, never contains API keys
	cooldown          time.Duration
	retryAfterSeconds int
	blocked           bool // needs a background probe, never retried by requests
	growing           bool // cooldown is a guess and grows with repeated failures
	retryable         bool // same (model, project) retry with backoff is allowed
	immediate         bool // return to client without any fallback
}

type googleErrorDocument struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
		Details []struct {
			Type       string `json:"@type"`
			Reason     string `json:"reason"`
			Domain     string `json:"domain"`
			RetryDelay string `json:"retryDelay"`
			Violations []struct {
				QuotaID    string `json:"quotaId"`
				QuotaValue string `json:"quotaValue"`
			} `json:"violations"`
			Metadata map[string]string `json:"metadata"`
		} `json:"details"`
	} `json:"error"`
}

var retryDelayPattern = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)s$`)
var apiKeyPattern = regexp.MustCompile(`AIza[0-9A-Za-z_-]{20,}|AQ\.[0-9A-Za-z_-]{20,}`)
var zeroLimitPattern = regexp.MustCompile(`limit: 0(?:[^0-9.]|$)`)

var pacific = func() *time.Location {
	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		return time.FixedZone("PST", -8*3600)
	}
	return loc
}()

// nextQuotaReset returns shortly after the next midnight Pacific time, which is
// when Google resets per-day quotas.
func nextQuotaReset(now time.Time) time.Time {
	local := now.In(pacific)
	return time.Date(local.Year(), local.Month(), local.Day()+1, 0, 1, 0, 0, pacific)
}

// quotaScope inspects a 429 body. zero means the project has no quota at all
// for this model; daily means a per-day quota was used up.
func quotaScope(body []byte) (zero, daily bool) {
	doc, ok := parseGoogleError(body)
	if !ok {
		return false, false
	}
	zero = zeroLimitPattern.MatchString(doc.Error.Message)
	for _, detail := range doc.Error.Details {
		for _, violation := range detail.Violations {
			if violation.QuotaValue == "0" {
				zero = true
			}
			if strings.Contains(violation.QuotaID, "PerDay") {
				daily = true
			}
		}
	}
	return zero, daily
}

func hasErrorReason(body []byte, reason string) bool {
	doc, _ := parseGoogleError(body)
	for _, detail := range doc.Error.Details {
		if detail.Reason == reason {
			return true
		}
	}
	return false
}

func parseGoogleError(body []byte) (googleErrorDocument, bool) {
	var doc googleErrorDocument
	if len(body) == 0 {
		return doc, false
	}
	if errUnmarshal := json.Unmarshal(body, &doc); errUnmarshal != nil {
		return doc, false
	}
	if doc.Error.Code == 0 && strings.TrimSpace(doc.Error.Message) == "" && strings.TrimSpace(doc.Error.Status) == "" {
		return doc, false
	}
	return doc, true
}

func parseRetryAfterHeader(headers http.Header, now time.Time) (int, bool) {
	if headers == nil {
		return 0, false
	}
	raw := strings.TrimSpace(headers.Get("Retry-After"))
	if raw == "" {
		return 0, false
	}
	if seconds, errAtoi := strconv.Atoi(raw); errAtoi == nil {
		if seconds < 0 {
			seconds = 0
		}
		return seconds, true
	}
	if when, errTime := http.ParseTime(raw); errTime == nil {
		seconds := int(math.Ceil(when.Sub(now).Seconds()))
		if seconds < 0 {
			seconds = 0
		}
		return seconds, true
	}
	return 0, false
}

func parseRetryInfo(body []byte) (int, bool) {
	doc, ok := parseGoogleError(body)
	if !ok {
		return 0, false
	}
	best := 0
	found := false
	for _, detail := range doc.Error.Details {
		raw := strings.TrimSpace(detail.RetryDelay)
		if raw == "" {
			continue
		}
		match := retryDelayPattern.FindStringSubmatch(raw)
		if len(match) != 2 {
			continue
		}
		secondsFloat, errParse := strconv.ParseFloat(match[1], 64)
		if errParse != nil {
			continue
		}
		seconds := int(math.Ceil(secondsFloat))
		if seconds < 0 {
			seconds = 0
		}
		if !found || seconds > best {
			best = seconds
			found = true
		}
	}
	return best, found
}

func retrySecondsOrDefault(headers http.Header, body []byte, now time.Time, fallback int) int {
	headerSeconds, hasHeader := parseRetryAfterHeader(headers, now)
	bodySeconds, hasBody := parseRetryInfo(body)
	switch {
	case hasHeader && hasBody:
		if headerSeconds > bodySeconds {
			return headerSeconds
		}
		return bodySeconds
	case hasHeader:
		return headerSeconds
	case hasBody:
		return bodySeconds
	default:
		if fallback < 1 {
			fallback = 1
		}
		return fallback
	}
}

func quotaSignal(doc googleErrorDocument, body []byte) bool {
	parts := []string{doc.Error.Status, doc.Error.Message}
	for _, detail := range doc.Error.Details {
		parts = append(parts, detail.Reason, detail.Domain)
		for key, value := range detail.Metadata {
			parts = append(parts, key, value)
		}
	}
	if len(parts) == 1 && len(body) > 0 && len([]byte(parts[0])) < 200 {
		parts = append(parts, string(body))
	}
	joined := strings.ToLower(strings.Join(parts, " "))
	for _, signal := range []string{
		"quota", "rate limit", "rate_limit", "rate-limit", "resource_exhausted", "resource exhausted",
		"limit exceeded", "limits exceeded", "too many requests", "exceeded your",
	} {
		if strings.Contains(joined, signal) {
			return true
		}
	}
	return false
}

func upstreamMessage(status int, body []byte, keys []string) string {
	message := ""
	if doc, ok := parseGoogleError(body); ok {
		message = strings.TrimSpace(doc.Error.Message)
		if statusName := strings.TrimSpace(doc.Error.Status); statusName != "" && message == "" {
			message = statusName
		}
	}
	if message == "" && len(body) > 0 {
		message = strings.TrimSpace(string(body))
	}
	if message == "" {
		return fmt.Sprintf("upstream status %d", status)
	}
	return fmt.Sprintf("upstream status %d: %s", status, sanitizeMessage(message, keys))
}

func sanitizeMessage(message string, keys []string) string {
	if len(message) > 400 {
		message = message[:400] + "..."
	}
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		message = strings.ReplaceAll(message, key, "[redacted]")
	}
	message = apiKeyPattern.ReplaceAllString(message, "[redacted]")
	return strings.TrimSpace(message)
}

func classifyResponse(status int, headers http.Header, body []byte, defaults compiledDefaults, keys []string, now time.Time) failureClass {
	switch {
	case status >= 200 && status < 300:
		return failureClass{kind: failSuccess, status: status}

	case status == http.StatusTooManyRequests:
		seconds := retrySecondsOrDefault(headers, body, now, defaults.defaultCooldownSeconds)
		if zero, daily := quotaScope(body); zero || daily {
			cls := failureClass{
				kind:              failRateLimit,
				status:            status,
				reason:            "quota_daily",
				message:           upstreamMessage(status, body, keys),
				retryAfterSeconds: maxInt(seconds, ceilSeconds(nextQuotaReset(now).Sub(now))),
			}
			if zero {
				cls.reason = "quota_zero"
				cls.blocked = true
			}
			cls.cooldown = time.Duration(cls.retryAfterSeconds) * time.Second
			return cls
		}
		_, hasHeader := parseRetryAfterHeader(headers, now)
		_, hasInfo := parseRetryInfo(body)
		return failureClass{
			growing:           !hasHeader && !hasInfo,
			kind:              failRateLimit,
			status:            status,
			reason:            "rate_limit",
			message:           upstreamMessage(status, body, keys),
			cooldown:          time.Duration(seconds) * time.Second,
			retryAfterSeconds: seconds,
		}

	case status == http.StatusUnauthorized, status == http.StatusBadRequest && hasErrorReason(body, "API_KEY_INVALID"):
		return failureClass{
			blocked:  true,
			kind:     failAuth,
			status:   status,
			reason:   "auth",
			message:  upstreamMessage(status, body, keys),
			cooldown: defaults.authFailureCooldown,
		}

	case status == http.StatusForbidden:
		doc, _ := parseGoogleError(body)
		if quotaSignal(doc, body) {
			seconds := retrySecondsOrDefault(headers, body, now, defaults.defaultCooldownSeconds)
			return failureClass{
				kind:              failForbiddenQuota,
				status:            status,
				reason:            "forbidden_quota",
				message:           upstreamMessage(status, body, keys),
				cooldown:          time.Duration(seconds) * time.Second,
				retryAfterSeconds: seconds,
			}
		}
		return failureClass{
			blocked:  true,
			kind:     failForbiddenPermanent,
			status:   status,
			reason:   "forbidden_permanent",
			message:  upstreamMessage(status, body, keys),
			cooldown: defaults.permanentFailureCooldown,
		}

	case status == http.StatusNotFound:
		return failureClass{
			blocked:  true,
			kind:     failForbiddenPermanent,
			status:   status,
			reason:   "model_not_found",
			message:  upstreamMessage(status, body, keys),
			cooldown: defaults.permanentFailureCooldown,
		}

	case status == http.StatusRequestTimeout:
		return failureClass{
			kind:      failServer,
			status:    status,
			reason:    "timeout",
			message:   upstreamMessage(status, body, keys),
			cooldown:  defaults.serverFailureCooldown,
			growing:   true,
			retryable: true,
		}

	case status >= 500:
		cooldown := defaults.serverFailureCooldown
		retryAfterSeconds := 0
		if seconds, ok := parseRetryAfterHeader(headers, now); ok && seconds > 0 {
			retryAfterSeconds = seconds
			cooldown = time.Duration(seconds) * time.Second
		}
		return failureClass{
			kind:              failServer,
			status:            status,
			reason:            "server_error",
			message:           upstreamMessage(status, body, keys),
			cooldown:          cooldown,
			growing:           retryAfterSeconds == 0,
			retryAfterSeconds: retryAfterSeconds,
			retryable:         true,
		}

	case status >= 400:
		return failureClass{
			kind:      failInvalidRequest,
			status:    status,
			reason:    "invalid_request",
			message:   upstreamMessage(status, body, keys),
			immediate: true,
		}

	default:
		return failureClass{
			kind:      failServer,
			status:    status,
			reason:    "unexpected_status",
			message:   upstreamMessage(status, body, keys),
			cooldown:  defaults.serverFailureCooldown,
			growing:   true,
			retryable: true,
		}
	}
}

func classifyTransportError(sessionCtx, attemptCtx context.Context, err error, defaults compiledDefaults) failureClass {
	if sessionCtx != nil && sessionCtx.Err() != nil {
		if errors.Is(sessionCtx.Err(), context.DeadlineExceeded) {
			return failureClass{
				kind:     failRequestTimeout,
				reason:   "timeout",
				message:  "request timeout exceeded",
				cooldown: defaults.serverFailureCooldown,
				growing:  true,
			}
		}
		return failureClass{
			kind:    failAborted,
			reason:  "canceled",
			message: "request canceled: " + sessionCtx.Err().Error(),
		}
	}
	if attemptTimedOut(attemptCtx) {
		return failureClass{
			kind:      failServer,
			reason:    "timeout",
			message:   "upstream attempt timed out",
			cooldown:  defaults.serverFailureCooldown,
			growing:   true,
			retryable: true,
		}
	}
	if errors.Is(err, context.Canceled) || (attemptCtx != nil && attemptCtx.Err() != nil) {
		message := "request canceled"
		if err != nil {
			message = "request canceled: " + sanitizeMessage(err.Error(), nil)
		}
		return failureClass{
			kind:    failAborted,
			reason:  "canceled",
			message: message,
		}
	}
	timedOut := errors.Is(err, context.DeadlineExceeded) ||
		(attemptCtx != nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded))
	if !timedOut {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			timedOut = true
		}
	}
	if timedOut {
		return failureClass{
			kind:      failServer,
			reason:    "timeout",
			message:   "upstream request timed out",
			cooldown:  defaults.serverFailureCooldown,
			growing:   true,
			retryable: true,
		}
	}
	message := "upstream network error"
	if err != nil {
		message = "upstream network error: " + sanitizeMessage(err.Error(), nil)
	}
	return failureClass{
		kind:      failServer,
		reason:    "network",
		message:   message,
		cooldown:  defaults.serverFailureCooldown,
		growing:   true,
		retryable: true,
	}
}

func classifyStreamReadError(sessionCtx context.Context, err error, defaults compiledDefaults, keys []string) failureClass {
	if sessionCtx != nil && sessionCtx.Err() != nil {
		if errors.Is(sessionCtx.Err(), context.DeadlineExceeded) {
			return failureClass{
				kind:     failRequestTimeout,
				reason:   "timeout",
				status:   http.StatusGatewayTimeout,
				message:  "request timeout exceeded",
				cooldown: defaults.serverFailureCooldown,
				growing:  true,
			}
		}
		return failureClass{
			kind:    failAborted,
			reason:  "canceled",
			message: "request canceled: " + sessionCtx.Err().Error(),
		}
	}
	if errors.Is(err, context.Canceled) {
		return failureClass{
			kind:    failAborted,
			reason:  "canceled",
			message: "request canceled",
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return failureClass{
			kind:     failServer,
			reason:   "timeout",
			status:   http.StatusGatewayTimeout,
			message:  "upstream stream timed out",
			cooldown: defaults.serverFailureCooldown,
			growing:  true,
		}
	}
	return failureClass{
		kind:     failServer,
		reason:   "stream_error",
		status:   http.StatusBadGateway,
		message:  "upstream stream error: " + sanitizeMessage(err.Error(), keys),
		cooldown: defaults.serverFailureCooldown,
		growing:  true,
	}
}
