// Package server exposes the router as a small Gemini-compatible HTTP service.
package server

import (
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/1-01-dev/gemini-router-proxy/internal/router"
)

// Config is the whole YAML file: service options plus the routing section.
type Config struct {
	// Listen is the TCP address, 127.0.0.1:8787 by default.
	Listen string `yaml:"listen"`
	// APIKeys are the keys clients must present.
	APIKeys []string `yaml:"api_keys"`
	// AdminKey protects statistics and settings. API keys work when it is empty.
	AdminKey string `yaml:"admin_key"`
	// StateFile keeps settings and cooldowns across restarts.
	StateFile string `yaml:"state_file"`
	// MaxBodyMB limits request bodies.
	MaxBodyMB int `yaml:"max_body_mb"`

	Router *router.Config `yaml:"-"`
}

var envReference = regexp.MustCompile(`^\$\{[A-Za-z_][A-Za-z0-9_]*\}$`)

const minKeyLength = 16

// LoadConfig reads the file, expands ${ENV} references, and checks that a file
// with literal keys is readable by its owner only.
func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	var routing router.Config
	if yaml.Unmarshal(raw, &cfg) != nil || yaml.Unmarshal(raw, &routing) != nil {
		// Decoder messages can quote a line that holds a key.
		return nil, errors.New("parse config: invalid YAML syntax or field type")
	}
	if info.Mode().Perm()&0o077 != 0 && hasLiteralKey(&cfg, &routing) {
		return nil, fmt.Errorf("%s contains API keys and is readable by other users: run chmod 600 or use ${ENV} references", path)
	}
	if cfg.Router, err = router.ParseConfig(raw); err != nil {
		return nil, err
	}
	keys := cfg.APIKeys[:0]
	for _, key := range cfg.APIKeys {
		if key = strings.TrimSpace(router.ExpandEnv(key)); key != "" {
			keys = append(keys, key)
		}
	}
	cfg.APIKeys = keys
	cfg.AdminKey = strings.TrimSpace(router.ExpandEnv(cfg.AdminKey))
	cfg.StateFile = router.ExpandEnv(cfg.StateFile)
	if cfg.Listen = router.ExpandEnv(cfg.Listen); cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:8787"
	}
	if _, _, err := net.SplitHostPort(cfg.Listen); err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	if cfg.MaxBodyMB <= 0 {
		cfg.MaxBodyMB = 32
	}
	if len(cfg.APIKeys) == 0 {
		return nil, errors.New("api_keys is empty: the proxy does not run without client authentication")
	}
	for _, key := range append([]string{cfg.AdminKey}, cfg.APIKeys...) {
		if key != "" && len(key) < minKeyLength {
			return nil, fmt.Errorf("api_keys and admin_key need at least %d characters", minKeyLength)
		}
	}
	return &cfg, nil
}

func hasLiteralKey(cfg *Config, routing *router.Config) bool {
	literal := func(value string) bool {
		value = strings.TrimSpace(value)
		return value != "" && !envReference.MatchString(value)
	}
	for _, key := range append([]string{cfg.AdminKey}, cfg.APIKeys...) {
		if literal(key) {
			return true
		}
	}
	for _, project := range routing.Projects {
		if literal(project.APIKey) {
			return true
		}
	}
	models := routing.Models
	for _, route := range routing.Routes {
		models = append(models, route.Models...)
	}
	for _, model := range models {
		for _, project := range model.Projects {
			if literal(project.APIKey) {
				return true
			}
		}
	}
	return false
}
