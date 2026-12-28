package router

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

// ModelSetting is one switch on the settings page.
type ModelSetting struct {
	ID         string `json:"id"`
	Enabled    bool   `json:"enabled"`
	LastResort bool   `json:"last_resort,omitempty"`
	// Demoted reports that the model is overloaded and tried after the others.
	DemotedSeconds int `json:"demoted_seconds,omitempty"`
}

// RouteSettings is a virtual model with its chain in priority order.
type RouteSettings struct {
	Name   string         `json:"name"`
	Kind   string         `json:"kind"`
	Models []ModelSetting `json:"models"`
}

// Settings returns the current switches of every route.
func (e *Engine) Settings() []RouteSettings {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	out := make([]RouteSettings, 0, len(e.cfg.routes))
	for _, route := range e.cfg.routes {
		settings := RouteSettings{Name: route.name, Kind: route.kind}
		for _, model := range route.models {
			settings.Models = append(settings.Models, ModelSetting{
				ID:             model.id,
				Enabled:        e.enabled[route.name][model.id],
				LastResort:     model.lastResort,
				DemotedSeconds: ceilSeconds(e.health[model.id].demotedUntil.Sub(now)),
			})
		}
		out = append(out, settings)
	}
	return out
}

// ActiveRoutes lists the routes that have at least one enabled model.
func (e *Engine) ActiveRoutes() []RouteSettings {
	var out []RouteSettings
	for _, route := range e.Settings() {
		for _, model := range route.Models {
			if model.Enabled {
				out = append(out, route)
				break
			}
		}
	}
	return out
}

// UpdateSettings applies switches (route -> model -> on) to running traffic and
// saves them. Unknown names reject the whole update.
func (e *Engine) UpdateSettings(update map[string]map[string]bool) error {
	e.mu.Lock()
	for routeName, models := range update {
		for modelID := range models {
			if _, known := e.enabled[routeName][modelID]; !known {
				e.mu.Unlock()
				return fmt.Errorf("unknown model %q in route %q", modelID, routeName)
			}
		}
	}
	for routeName, models := range update {
		for modelID, on := range models {
			e.enabled[routeName][modelID] = on
		}
	}
	e.store.customized = true
	e.mu.Unlock()
	return e.SaveState()
}

// ResetSettings returns every switch to the value from the config file.
func (e *Engine) ResetSettings() error {
	e.mu.Lock()
	for _, route := range e.cfg.routes {
		for _, model := range route.models {
			e.enabled[route.name][model.id] = model.defaultEnabled
		}
	}
	e.store.customized = false
	e.mu.Unlock()
	return e.SaveState()
}

// SettingsInfo reports whether switches were changed at runtime and whether
// they survive a restart.
func (e *Engine) SettingsInfo() (customized, persistent bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.store.customized, e.store.path != ""
}

type settingsStore struct {
	path       string
	customized bool
	dirty      chan struct{}
}

func (s *settingsStore) changed() {
	if s.dirty == nil {
		return
	}
	select {
	case s.dirty <- struct{}{}:
	default:
	}
}

type stateFile struct {
	Version  int                        `json:"version"`
	Settings map[string]map[string]bool `json:"settings,omitempty"`
	Pairs    []savedPair                `json:"pairs,omitempty"`
}

type savedPair struct {
	Model   string    `json:"model"`
	Project string    `json:"project"`
	KeyID   string    `json:"key_id"`
	Until   time.Time `json:"until"`
	Reason  string    `json:"reason"`
	Status  int       `json:"status,omitempty"`
	Blocked bool      `json:"blocked,omitempty"`
	Level   int       `json:"level,omitempty"`
}

// keyID is a short fingerprint that notices a replaced key without storing it.
func keyID(apiKey string) string {
	sum := sha256.Sum256([]byte("gemini-router-proxy:" + apiKey))
	return hex.EncodeToString(sum[:8])
}

// UseStateFile restores settings and cooldowns and keeps the file up to date.
// A missing file is fine. Call it before serving traffic.
func (e *Engine) UseStateFile(path string) error {
	e.store.path = path
	e.store.dirty = make(chan struct{}, 1)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return e.SaveState()
	}
	if err != nil {
		return fmt.Errorf("read state file: %w", err)
	}
	var saved stateFile
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("state file is damaged, move it away to start fresh: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.store.customized = saved.Settings != nil
	for routeName, models := range saved.Settings {
		for modelID, on := range models {
			if _, known := e.enabled[routeName][modelID]; known {
				e.enabled[routeName][modelID] = on
			}
		}
	}
	for _, pair := range saved.Pairs {
		index, known := e.pairIndex[pairKey{pair.Model, pair.Project}]
		if !known || keyID(e.order[index].project.apiKey) != pair.KeyID {
			continue
		}
		state := &e.states[index]
		state.cooldownUntil = pair.Until
		state.cooldownReason = pair.Reason
		state.lastErrorReason = pair.Reason
		state.lastErrorStatus = pair.Status
		state.blocked = pair.Blocked
		state.cooldownLevel = pair.Level
		state.failureStreak = 1
	}
	return nil
}

// SaveState writes the state file atomically with mode 0600.
func (e *Engine) SaveState() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.store.path == "" {
		return nil
	}
	now := e.now()
	out := stateFile{Version: 1}
	if e.store.customized {
		out.Settings = e.enabled
	}
	for i, pair := range e.order {
		state := &e.states[i]
		if !state.blocked && !now.Before(state.cooldownUntil) {
			continue
		}
		out.Pairs = append(out.Pairs, savedPair{
			Model: pair.key.Model, Project: pair.key.Project, KeyID: keyID(pair.project.apiKey),
			Until: state.cooldownUntil.UTC(), Reason: state.cooldownReason, Status: state.lastErrorStatus,
			Blocked: state.blocked, Level: state.cooldownLevel,
		})
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(e.store.path), ".state-*")
	if err != nil {
		return fmt.Errorf("write state file: %w", err)
	}
	defer func() { _ = os.Remove(temp.Name()) }()
	_, err = temp.Write(append(raw, '\n'))
	if errClose := temp.Close(); err == nil {
		err = errClose
	}
	if err == nil {
		err = os.Rename(temp.Name(), e.store.path)
	}
	if err != nil {
		return fmt.Errorf("write state file: %w", err)
	}
	return nil
}

// Background saves state and probes blocked pairs until ctx ends.
func (e *Engine) Background(ctx context.Context) {
	probes := time.NewTicker(time.Minute)
	defer probes.Stop()
	for {
		select {
		case <-ctx.Done():
			if err := e.SaveState(); err != nil {
				slog.Error("save state", "error", err)
			}
			return
		case <-e.store.dirty:
			if err := e.SaveState(); err != nil {
				slog.Error("save state", "error", err)
			}
			_ = e.sleep(ctx, 2*time.Second)
		case <-probes.C:
			e.ProbeBlocked(ctx)
		}
	}
}

// silentWAV is 0.1 s of 8 kHz 16-bit silence for transcription probes.
var silentWAV = func() []byte {
	const samples = 1600
	header := []byte("RIFF\x00\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x40\x1f\x00\x00\x80\x3e\x00\x00\x02\x00\x10\x00data\x00\x00\x00\x00")
	size := samples + 36
	header[4], header[5] = byte(size), byte(size>>8)
	header[40], header[41] = byte(samples&0xff), byte(samples>>8)
	return append(header, make([]byte, samples)...)
}()

func probeBody(kind string) []byte {
	part := map[string]any{"text": "Say: hi"}
	config := map[string]any{}
	switch kind {
	case KindTTS:
		config["responseModalities"] = []string{"AUDIO"}
		config["speechConfig"] = map[string]any{"voiceConfig": map[string]any{"prebuiltVoiceConfig": map[string]any{"voiceName": "Kore"}}}
	case KindSTT:
		part = map[string]any{"inlineData": map[string]any{"mimeType": "audio/wav", "data": silentWAV}}
	default:
		config["maxOutputTokens"] = 1
	}
	raw, _ := json.Marshal(map[string]any{
		"contents":         []any{map[string]any{"role": "user", "parts": []any{part}}},
		"generationConfig": config,
	})
	return raw
}

// ProbeBlocked checks at most one expired blocked pair per enabled model, so
// client requests never pay for finding out that a quota is still missing.
func (e *Engine) ProbeBlocked(ctx context.Context) {
	type job struct {
		cand *candidate
		kind string
	}
	var jobs []job
	e.mu.Lock()
	now := e.now()
	seen := map[string]bool{}
	for _, route := range e.cfg.routes {
		if route.kind == KindLive {
			continue
		}
		for mi := range route.models {
			model := &route.models[mi]
			if seen[model.id] || !e.enabled[route.name][model.id] {
				continue
			}
			for pi := range model.projects {
				key := pairKey{model.id, model.projects[pi].name}
				state := &e.states[e.pairIndex[key]]
				if !state.blocked || state.probeInFlight || now.Before(state.cooldownUntil) {
					continue
				}
				seen[model.id] = true
				state.probeInFlight = true
				state.inFlight++
				jobs = append(jobs, job{&candidate{key: key, model: model, project: &model.projects[pi], probe: true}, route.kind})
				break
			}
		}
	}
	e.mu.Unlock()
	for _, job := range jobs {
		probeCtx, cancel := context.WithTimeout(ctx, e.cfg.d.attemptTimeout)
		response, err := e.transport.Do(probeCtx, buildUpstreamRequest(job.cand.project, job.cand.key.Model, "", adaptBody(job.cand.model, probeBody(job.kind)), false))
		cancel()
		var cls failureClass
		if err == nil {
			cls = classifyResponse(response.StatusCode, response.Headers, response.Body, e.cfg.d, e.cfg.keys, e.now())
		}
		e.settleProbe(job.cand, cls, err)
	}
	if len(jobs) > 0 {
		e.store.changed()
	}
}

func (e *Engine) settleProbe(cand *candidate, cls failureClass, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := &e.states[e.pairIndex[cand.key]]
	state.leave(cand)
	switch {
	case err != nil || cls.kind == failServer:
		// Says nothing about the quota. Look again later.
		state.cooldownUntil = e.now().Add(10 * time.Minute)
	case cls.blocked:
		e.countFailure(state, cls)
		e.cool(state, cls)
	default:
		// Accepted, rate limited, or refused only for its content: the pair has
		// quota again and may serve requests.
		state.failureStreak = 0
		state.cooldownLevel = 0
		state.blocked = false
		state.cooldownReason = ""
		state.cooldownUntil = time.Time{}
		if cls.kind == failRateLimit {
			e.countFailure(state, cls)
			e.cool(state, cls)
		}
	}
}
