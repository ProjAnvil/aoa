// Package mcpbridge loads MCP servers at startup and adapts their tools to
// the AOA permission and human-in-the-loop boundary.
package mcpbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/projanvil/langchain-golang/langchain/agents/middleware"
	langmcp "github.com/projanvil/langchain-golang/partners/mcp"

	"github.com/projanvil/aoa/internal/permission"
	coretools "github.com/projanvil/langchain-golang/core/tools"
)

// ServerSpec declares one MCP backend. Exactly one transport must be set.
type ServerSpec struct {
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     []string          `json:"env,omitempty"`
}

// Config is the AOA_MCP_CONFIG document. Tool names are the namespaced
// names produced by langchain-golang: {server_key}_{remote_tool}.
type Config struct {
	Servers    map[string]ServerSpec `json:"servers"`
	BlockTools []string              `json:"block_tools,omitempty"`
	DeferTools []string              `json:"defer_tools,omitempty"`
}

// adapter is the small part of langmcp.Adapter that AOA uses. Injection
// keeps the startup path testable without a live MCP server.
type adapter interface {
	LoadTools(ctx context.Context, opts ...langmcp.LoadOption) ([]coretools.Tool, error)
	Close() error
}

var openAdapter = func(ctx context.Context, cfg langmcp.MCPConfig) (adapter, error) {
	return langmcp.New(ctx, cfg)
}

// Set holds the startup result. The adapter stays open for the process
// lifetime; every run receives the same tool slice.
type Set struct {
	Tools      []coretools.Tool
	Classifier permission.Classifier
	HITL       map[string]middleware.InterruptConfig
	adapter    adapter
}

// Parse decodes an AOA_MCP_CONFIG document. An empty document yields an
// empty config so the feature stays opt-in.
func Parse(raw string) (Config, error) {
	var cfg Config
	if raw == "" {
		return cfg, nil
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("mcpbridge: parse config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks keys, transports, URLs, and policy overlaps.
func (c Config) Validate() error {
	if len(c.Servers) == 0 {
		return fmt.Errorf("mcpbridge: config has no servers")
	}
	names := make(map[string]bool, len(c.Servers))
	for key, spec := range c.Servers {
		if key == "" {
			return fmt.Errorf("mcpbridge: server key must not be empty")
		}
		if (spec.URL == "") == (spec.Command == "") {
			return fmt.Errorf("mcpbridge: server %q needs exactly one of url or command", key)
		}
		if spec.URL != "" {
			u, err := url.Parse(spec.URL)
			if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
				return fmt.Errorf("mcpbridge: server %q needs an absolute http(s) url", key)
			}
		}
		names[key] = true
	}
	blocked := map[string]bool{}
	for _, name := range c.BlockTools {
		if name == "" || blocked[name] {
			return fmt.Errorf("mcpbridge: block_tools needs unique non-empty names")
		}
		blocked[name] = true
	}
	deferred := map[string]bool{}
	for _, name := range c.DeferTools {
		if name == "" || deferred[name] || blocked[name] {
			return fmt.Errorf("mcpbridge: defer_tools needs unique names outside block_tools")
		}
		deferred[name] = true
	}
	return nil
}

// LoadFromFile reads AOA_MCP_CONFIG_PATH. A missing path is an empty config.
func LoadFromFile(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("mcpbridge: read config file: %w", err)
	}
	return string(b), nil
}

// Open parses the config, connects each backend, and loads all tools.
// The caller must Close the returned Set during shutdown.
func Open(ctx context.Context, raw string, logger *slog.Logger) (*Set, error) {
	cfg, err := Parse(raw)
	if err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	if len(cfg.Servers) == 0 {
		return &Set{Classifier: permission.DefaultClassifier()}, nil
	}
	langCfg := langmcp.MCPConfig{Servers: make(map[string]langmcp.Server, len(cfg.Servers))}
	for key, spec := range cfg.Servers {
		if spec.URL != "" {
			langCfg.Servers[key] = &langmcp.HTTPServer{URL: spec.URL, Headers: spec.Headers}
			continue
		}
		langCfg.Servers[key] = &langmcp.StdioServer{Command: spec.Command, Args: spec.Args, Env: spec.Env}
	}
	adapter, err := openAdapter(ctx, langCfg)
	if err != nil {
		return nil, fmt.Errorf("mcpbridge: connect servers: %w", err)
	}
	tools, err := adapter.LoadTools(ctx)
	if err != nil {
		_ = adapter.Close()
		return nil, fmt.Errorf("mcpbridge: load tools: %w", err)
	}
	byName := make(map[string]coretools.Tool, len(tools))
	for _, tool := range tools {
		byName[tool.Name()] = tool
	}
	if len(byName) != len(tools) {
		_ = adapter.Close()
		return nil, fmt.Errorf("mcpbridge: duplicate tool names across servers")
	}
	var blocked, deferred []string
	for _, name := range cfg.BlockTools {
		if _, ok := byName[name]; !ok {
			_ = adapter.Close()
			return nil, fmt.Errorf("mcpbridge: block_tools name %q not loaded", name)
		}
		blocked = append(blocked, name)
	}
	for _, name := range cfg.DeferTools {
		if _, ok := byName[name]; !ok {
			_ = adapter.Close()
			return nil, fmt.Errorf("mcpbridge: defer_tools name %q not loaded", name)
		}
		deferred = append(deferred, name)
	}
	rules := permission.DefaultClassifier()
	classifier := permission.NewRulesClassifier(
		union(rules.BlockTools, blocked), union(rules.DeferTools, deferred), rules.BlockPhrases)
	hitl := make(map[string]middleware.InterruptConfig, len(deferred))
	for _, name := range deferred {
		hitl[name] = middleware.InterruptConfig{
			AllowedDecisions: []middleware.DecisionType{
				middleware.DecisionApprove, middleware.DecisionReject,
			},
			Description: "MCP tool requires human approval.",
		}
	}
	sort.Strings(blocked)
	sort.Strings(deferred)
	logger.Info("MCP tools loaded", "servers", len(cfg.Servers), "tools", len(tools),
		"blocked", blocked, "deferred", deferred)
	return &Set{Tools: tools, Classifier: classifier, HITL: hitl, adapter: adapter}, nil
}

// Close releases MCP connections. It is safe on an empty Set.
func (s *Set) Close() error {
	if s == nil || s.adapter == nil {
		return nil
	}
	return s.adapter.Close()
}

func union(base map[string]bool, extra []string) map[string]bool {
	out := make(map[string]bool, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for _, k := range extra {
		out[k] = true
	}
	return out
}
