package router

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds the routing part of the YAML file.
type Config struct {
	MaxAttemptsPerProject int `yaml:"max_attempts_per_project"`
	MaxAttemptsPerRequest int `yaml:"max_attempts_per_request"`

	DefaultCooldownSeconds          int `yaml:"default_cooldown_seconds"`
	AuthFailureCooldownSeconds      int `yaml:"auth_failure_cooldown_seconds"`
	PermanentFailureCooldownSeconds int `yaml:"permanent_failure_cooldown_seconds"`
	ServerFailureCooldownSeconds    int `yaml:"server_failure_cooldown_seconds"`
	MaxCooldownSeconds              int `yaml:"max_cooldown_seconds"`

	RetryBackoffMillis    int `yaml:"retry_backoff_ms"`
	RetryBackoffMaxMillis int `yaml:"retry_backoff_max_ms"`

	// AttemptTimeoutSeconds bounds a streaming attempt until its first chunk.
	AttemptTimeoutSeconds int `yaml:"attempt_timeout_seconds"`
	// UnaryAttemptTimeoutSeconds bounds a whole non-streaming attempt.
	UnaryAttemptTimeoutSeconds int `yaml:"unary_attempt_timeout_seconds"`
	// StreamIdleTimeoutSeconds bounds silence between chunks of an open stream.
	StreamIdleTimeoutSeconds int `yaml:"stream_idle_timeout_seconds"`
	// RequestTimeoutSeconds bounds the whole client request. Zero disables it.
	RequestTimeoutSeconds int `yaml:"request_timeout_seconds"`

	// HedgeAfterSeconds starts a parallel attempt when a stream has not
	// produced its first chunk. Nil uses the default, zero disables hedging.
	HedgeAfterSeconds *float64 `yaml:"hedge_after_seconds"`
	// UnaryHedgeAfterSeconds is the same for non-streaming calls, which only
	// answer once the whole response has been generated.
	UnaryHedgeAfterSeconds *float64 `yaml:"unary_hedge_after_seconds"`
	// MaxHedges caps the extra parallel attempts per request.
	MaxHedges *int `yaml:"max_hedges"`

	// ModelFailureThreshold is how many overload signals in a row (5xx,
	// timeout, lost hedge) move a model behind the rest of its chain.
	ModelFailureThreshold   int `yaml:"model_failure_threshold"`
	ModelCooldownSeconds    int `yaml:"model_cooldown_seconds"`
	ModelMaxCooldownSeconds int `yaml:"model_max_cooldown_seconds"`

	HistorySize int `yaml:"history_size"`

	// Projects are shared project definitions keyed by name.
	Projects map[string]ProjectConfig `yaml:"projects"`
	// Models is shorthand for a single text route named gemini-routed.
	Models []ModelConfig `yaml:"models"`
	// Routes are the virtual models offered to clients.
	Routes []RouteConfig `yaml:"routes"`
}

// Route kinds. The kind selects the background probe and the request fix-ups.
const (
	KindText = "text"
	KindTTS  = "tts"
	KindSTT  = "stt"
	KindLive = "live"
)

// RouteConfig is one virtual model and its fallback chain.
type RouteConfig struct {
	Name   string        `yaml:"name"`
	Kind   string        `yaml:"kind"`
	Models []ModelConfig `yaml:"models"`

	HedgeAfterSeconds      *float64 `yaml:"hedge_after_seconds"`
	UnaryHedgeAfterSeconds *float64 `yaml:"unary_hedge_after_seconds"`
	MaxHedges              *int     `yaml:"max_hedges"`
}

// ModelConfig is one upstream model in a chain.
type ModelConfig struct {
	ID string `yaml:"id"`
	// Enabled is the initial on/off state; settings saved at runtime win.
	Enabled *bool `yaml:"enabled"`
	// Priority orders models, lower first. Equal priorities keep file order.
	Priority int `yaml:"priority"`
	// Projects limits the model to these projects. Omitted means all shared ones.
	Projects []ProjectConfig `yaml:"projects"`

	// LastResort models are tried only when no regular model is left or running.
	LastResort bool `yaml:"last_resort"`
	// SkipFeatures skips the model for requests that use one of: tools, media,
	// json_schema, cached_content.
	SkipFeatures []string `yaml:"skip_features"`
	// DropThinkingConfig removes generationConfig.thinkingConfig.
	DropThinkingConfig bool `yaml:"drop_thinking_config"`
	// AudioOnly removes text parts and systemInstruction. Dedicated
	// transcription models reject requests that contain them.
	AudioOnly bool `yaml:"audio_only"`
	// DefaultPrompt is added when a request has no text part at all.
	DefaultPrompt string `yaml:"default_prompt"`
}

// ProjectConfig is one Google Cloud project with its API key. In a model's
// projects list a plain string refers to a shared project.
type ProjectConfig struct {
	Name       string `yaml:"name"`
	Ref        string `yaml:"ref"`
	APIKey     string `yaml:"api_key"`
	BaseURL    string `yaml:"base_url"`
	APIVersion string `yaml:"api_version"`
	Weight     int    `yaml:"weight"`
}

// UnmarshalYAML accepts either a mapping or a shared project name.
func (p *ProjectConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		p.Ref = node.Value
		return nil
	}
	type plain ProjectConfig
	return node.Decode((*plain)(p))
}

type compiledConfig struct {
	routes []*compiledRoute
	d      compiledDefaults
	keys   []string
}

type compiledDefaults struct {
	maxAttemptsPerProject    int
	maxAttemptsPerRequest    int
	defaultCooldown          time.Duration
	authFailureCooldown      time.Duration
	permanentFailureCooldown time.Duration
	serverFailureCooldown    time.Duration
	maxCooldown              time.Duration
	retryBackoff             time.Duration
	retryBackoffMax          time.Duration
	attemptTimeout           time.Duration
	unaryAttemptTimeout      time.Duration
	streamIdleTimeout        time.Duration
	requestTimeout           time.Duration
	modelFailureThreshold    int
	modelCooldown            time.Duration
	modelMaxCooldown         time.Duration
	historySize              int
	defaultCooldownSeconds   int
}

type compiledRoute struct {
	name            string
	kind            string
	models          []compiledModel
	hedgeAfter      time.Duration
	unaryHedgeAfter time.Duration
	maxHedges       int
}

type compiledModel struct {
	id             string
	defaultEnabled bool
	lastResort     bool
	skip           map[string]bool
	dropThinking   bool
	audioOnly      bool
	defaultPrompt  string
	projects       []compiledProject
}

type compiledProject struct {
	name       string
	apiKey     string
	baseURL    string
	apiVersion string
	weight     int
}

var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// ExpandEnv replaces ${NAME} with environment values. Unset names become empty.
func ExpandEnv(s string) string {
	return envPattern.ReplaceAllStringFunc(s, func(match string) string {
		return os.Getenv(match[2 : len(match)-1])
	})
}

// LoadConfig reads and validates a YAML file.
func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return ParseConfig(raw)
}

// ParseConfig parses and validates YAML bytes. Environment references are
// expanded after parsing, so values may contain YAML punctuation.
func ParseConfig(raw []byte) (*Config, error) {
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		// The decoder error can quote a line that holds an API key.
		return nil, errors.New("parse config: invalid YAML syntax or field type")
	}
	cfg.expandEnv()
	if _, err := compileConfig(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (cfg *Config) expandEnv() {
	expand := func(p *ProjectConfig) {
		for _, field := range []*string{&p.Name, &p.Ref, &p.APIKey, &p.BaseURL, &p.APIVersion} {
			*field = ExpandEnv(*field)
		}
	}
	for name, shared := range cfg.Projects {
		expand(&shared)
		cfg.Projects[name] = shared
	}
	expandModels := func(models []ModelConfig) {
		for i := range models {
			models[i].ID = ExpandEnv(models[i].ID)
			for j := range models[i].Projects {
				expand(&models[i].Projects[j])
			}
		}
	}
	expandModels(cfg.Models)
	for i := range cfg.Routes {
		expandModels(cfg.Routes[i].Models)
	}
}

func positiveOr(value, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}

func secondsOr(value, fallback int) time.Duration {
	return time.Duration(positiveOr(value, fallback)) * time.Second
}

func hedgeDelay(fallback time.Duration, values ...*float64) time.Duration {
	for _, value := range values {
		if value != nil {
			if *value <= 0 {
				return 0
			}
			return time.Duration(*value * float64(time.Second))
		}
	}
	return fallback
}

func compileConfig(cfg *Config) (*compiledConfig, error) {
	if cfg == nil {
		return nil, errors.New("config is nil")
	}
	out := &compiledConfig{d: compiledDefaults{
		maxAttemptsPerProject:    maxInt(cfg.MaxAttemptsPerProject, 0),
		maxAttemptsPerRequest:    maxInt(cfg.MaxAttemptsPerRequest, 0),
		defaultCooldown:          secondsOr(cfg.DefaultCooldownSeconds, 60),
		authFailureCooldown:      secondsOr(cfg.AuthFailureCooldownSeconds, 3600),
		permanentFailureCooldown: secondsOr(cfg.PermanentFailureCooldownSeconds, 86400),
		serverFailureCooldown:    secondsOr(cfg.ServerFailureCooldownSeconds, 30),
		maxCooldown:              secondsOr(cfg.MaxCooldownSeconds, 1800),
		retryBackoff:             time.Duration(positiveOr(cfg.RetryBackoffMillis, 250)) * time.Millisecond,
		retryBackoffMax:          time.Duration(positiveOr(cfg.RetryBackoffMaxMillis, 5000)) * time.Millisecond,
		attemptTimeout:           secondsOr(cfg.AttemptTimeoutSeconds, 60),
		unaryAttemptTimeout:      secondsOr(cfg.UnaryAttemptTimeoutSeconds, 180),
		streamIdleTimeout:        secondsOr(cfg.StreamIdleTimeoutSeconds, 90),
		requestTimeout:           time.Duration(maxInt(cfg.RequestTimeoutSeconds, 0)) * time.Second,
		modelFailureThreshold:    positiveOr(cfg.ModelFailureThreshold, 2),
		modelCooldown:            secondsOr(cfg.ModelCooldownSeconds, 60),
		modelMaxCooldown:         secondsOr(cfg.ModelMaxCooldownSeconds, 900),
		historySize:              clampInt(positiveOr(cfg.HistorySize, 256), 1, 4096),
	}}
	out.d.defaultCooldownSeconds = int(out.d.defaultCooldown / time.Second)
	if out.d.retryBackoffMax < out.d.retryBackoff {
		out.d.retryBackoffMax = out.d.retryBackoff
	}

	routes := cfg.Routes
	if len(cfg.Models) > 0 {
		routes = append([]RouteConfig{{Name: DefaultRouteName, Models: cfg.Models}}, routes...)
	}
	names := map[string]bool{}
	owners := map[pairKey]compiledProject{}
	for _, routeCfg := range routes {
		route, err := compileRoute(cfg, routeCfg)
		if err != nil {
			return nil, err
		}
		if names[route.name] {
			return nil, fmt.Errorf("route %q is defined twice", route.name)
		}
		names[route.name] = true
		if len(route.models) == 0 {
			continue
		}
		for _, model := range route.models {
			for _, project := range model.projects {
				key := pairKey{model.id, project.name}
				if known, ok := owners[key]; ok && known != project {
					return nil, fmt.Errorf("model %q uses project name %q for two different projects", model.id, project.name)
				}
				owners[key] = project
				out.keys = append(out.keys, project.apiKey)
			}
		}
		out.routes = append(out.routes, route)
	}
	if len(out.routes) == 0 {
		return nil, ErrNoUsableRoute
	}
	return out, nil
}

func compileRoute(cfg *Config, rc RouteConfig) (*compiledRoute, error) {
	route := &compiledRoute{
		name:            strings.TrimPrefix(strings.TrimSpace(rc.Name), "models/"),
		kind:            strings.ToLower(strings.TrimSpace(rc.Kind)),
		hedgeAfter:      hedgeDelay(4*time.Second, rc.HedgeAfterSeconds, cfg.HedgeAfterSeconds),
		unaryHedgeAfter: hedgeDelay(12*time.Second, rc.UnaryHedgeAfterSeconds, cfg.UnaryHedgeAfterSeconds),
		maxHedges:       1,
	}
	for _, value := range []*int{cfg.MaxHedges, rc.MaxHedges} {
		if value != nil {
			route.maxHedges = maxInt(*value, 0)
		}
	}
	if route.name == "" {
		return nil, errors.New("every route needs a name")
	}
	switch route.kind {
	case "":
		route.kind = KindText
	case KindText, KindTTS, KindSTT, KindLive:
	default:
		return nil, fmt.Errorf("route %q: unknown kind %q", route.name, rc.Kind)
	}
	models := append([]ModelConfig(nil), rc.Models...)
	sort.SliceStable(models, func(i, j int) bool { return models[i].Priority < models[j].Priority })
	seen := map[string]bool{}
	for _, mc := range models {
		id := strings.TrimPrefix(strings.TrimSpace(mc.ID), "models/")
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		model := compiledModel{
			id:             id,
			defaultEnabled: mc.Enabled == nil || *mc.Enabled,
			lastResort:     mc.LastResort,
			skip:           map[string]bool{},
			dropThinking:   mc.DropThinkingConfig,
			audioOnly:      mc.AudioOnly,
			defaultPrompt:  mc.DefaultPrompt,
		}
		for _, feature := range mc.SkipFeatures {
			switch feature {
			case featureTools, featureMedia, featureJSONSchema, featureCachedContent:
				model.skip[feature] = true
			default:
				return nil, fmt.Errorf("model %q: unknown skip_features value %q", id, feature)
			}
		}
		projects := mc.Projects
		if projects == nil {
			for name := range cfg.Projects {
				projects = append(projects, ProjectConfig{Ref: name})
			}
			sort.Slice(projects, func(i, j int) bool { return naturalLess(projects[i].Ref, projects[j].Ref) })
		}
		used := map[string]bool{}
		for index, pc := range projects {
			project, ok := resolveProject(cfg, pc, index)
			if !ok || used[project.name] {
				continue
			}
			used[project.name] = true
			model.projects = append(model.projects, project)
		}
		if len(model.projects) > 0 {
			route.models = append(route.models, model)
		}
	}
	return route, nil
}

// naturalLess sorts project-2 before project-10.
func naturalLess(a, b string) bool {
	pa, pb := strings.TrimRight(a, "0123456789"), strings.TrimRight(b, "0123456789")
	if pa == pb && len(a) != len(b) {
		return len(a) < len(b)
	}
	return a < b
}

func resolveProject(cfg *Config, entry ProjectConfig, index int) (compiledProject, bool) {
	ref := strings.TrimSpace(entry.Ref)
	inline := entry.APIKey != "" || entry.BaseURL != "" || entry.APIVersion != ""
	if ref == "" && !inline {
		ref = strings.TrimSpace(entry.Name)
	}
	merged, found := cfg.Projects[ref]
	if entry.Ref != "" && !found {
		return compiledProject{}, false
	}
	override := func(dst *string, values ...string) {
		for _, value := range values {
			if value = strings.TrimSpace(value); value != "" {
				*dst = value
				return
			}
		}
	}
	override(&merged.Name, entry.Name, merged.Name, ref, fmt.Sprintf("project-%d", index+1))
	override(&merged.APIKey, entry.APIKey, merged.APIKey)
	override(&merged.BaseURL, entry.BaseURL, merged.BaseURL, DefaultBaseURL)
	override(&merged.APIVersion, entry.APIVersion, merged.APIVersion, DefaultAPIVersion)
	if entry.Weight > 0 {
		merged.Weight = entry.Weight
	}
	if merged.APIKey == "" {
		return compiledProject{}, false
	}
	if u, err := url.Parse(merged.BaseURL); err != nil || u.Host == "" {
		return compiledProject{}, false
	}
	return compiledProject{
		name:       merged.Name,
		apiKey:     merged.APIKey,
		baseURL:    strings.TrimRight(merged.BaseURL, "/"),
		apiVersion: strings.Trim(merged.APIVersion, "/"),
		weight:     positiveOr(merged.Weight, 1),
	}, true
}

func maxInt(value, floor int) int { return max(value, floor) }

func clampInt(value, low, high int) int { return min(max(value, low), high) }

func sanitizeBaseURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host + u.Path
}
