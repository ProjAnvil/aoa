package mcpbridge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/projanvil/langchain-golang/core/schema"
	coretools "github.com/projanvil/langchain-golang/core/tools"
	langmcp "github.com/projanvil/langchain-golang/partners/mcp"

	"github.com/projanvil/aoa/internal/permission"
)

type stubTool struct {
	name string
}

func (t stubTool) Name() string        { return t.name }
func (t stubTool) Description() string { return "stub" }
func (t stubTool) ArgsSchema() schema.Schema {
	return schema.Object(map[string]schema.Schema{}, "")
}
func (t stubTool) Invoke(context.Context, map[string]any) (coretools.Result, error) {
	return coretools.Result{Content: "ok"}, nil
}

type stubAdapter struct {
	tools       []coretools.Tool
	loadErr     error
	closeErr    error
	closeCalled bool
}

func (a *stubAdapter) LoadTools(context.Context, ...langmcp.LoadOption) ([]coretools.Tool, error) {
	return a.tools, a.loadErr
}

func (a *stubAdapter) Close() error {
	a.closeCalled = true
	return a.closeErr
}

func stubOpen(t *testing.T, a *stubAdapter) {
	t.Helper()
	old := openAdapter
	openAdapter = func(context.Context, langmcp.MCPConfig) (adapter, error) { return a, nil }
	t.Cleanup(func() { openAdapter = old })
}

const validConfig = `{"servers":{"docs":{"url":"https://example.com/mcp","headers":{"X-Key":"v"}}},"block_tools":["docs_drop"],"defer_tools":["docs_rollback"]}`

func TestParseEmpty(t *testing.T) {
	cfg, err := Parse("")
	if err != nil || len(cfg.Servers) != 0 {
		t.Fatalf("Parse empty = %+v, %v", cfg, err)
	}
}

func TestParseValid(t *testing.T) {
	cfg, err := Parse(validConfig)
	if err != nil {
		t.Fatalf("Parse valid: %v", err)
	}
	spec := cfg.Servers["docs"]
	if spec.URL != "https://example.com/mcp" || spec.Headers["X-Key"] != "v" {
		t.Fatalf("spec = %+v", spec)
	}
	if len(cfg.BlockTools) != 1 || cfg.BlockTools[0] != "docs_drop" {
		t.Fatalf("block tools = %v", cfg.BlockTools)
	}
}

func TestParseRejectsInvalid(t *testing.T) {
	cases := []string{
		`{`,
		`{"unknown":1}`,
		`{"servers":{}}`,
		`{"servers":{"":{"command":"x"}}}`,
		`{"servers":{"s":{}}}`,
		`{"servers":{"s":{"url":"ftp://x","command":"x"}}}`,
		`{"servers":{"s":{"url":"ftp://x"}}}`,
		`{"servers":{"s":{"url":"https://x"}},"block_tools":["", ""]}`,
		`{"servers":{"s":{"url":"https://x"}},"block_tools":["a"],"defer_tools":["a"]}`,
	}
	for i, raw := range cases {
		if _, err := Parse(raw); err == nil {
			t.Fatalf("case %d accepted %s", i, raw)
		}
	}
}

func TestParseStdio(t *testing.T) {
	cfg, err := Parse(`{"servers":{"local":{"command":"mcp-server","args":["--x"],"env":["A=B"]}}}`)
	if err != nil || cfg.Servers["local"].Command != "mcp-server" {
		t.Fatalf("Parse stdio = %+v, %v", cfg, err)
	}
}

func TestLoadFromFile(t *testing.T) {
	if raw, err := LoadFromFile(""); err != nil || raw != "" {
		t.Fatalf("LoadFromFile empty = %q, %v", raw, err)
	}
	path := filepath.Join(t.TempDir(), "mcp.json")
	if err := os.WriteFile(path, []byte(validConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := LoadFromFile(path)
	if err != nil || raw != validConfig {
		t.Fatalf("LoadFromFile = %q, %v", raw, err)
	}
	if _, err := LoadFromFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("LoadFromFile missing succeeded")
	}
}

func TestOpenEmpty(t *testing.T) {
	set, err := Open(context.Background(), "", nil)
	if err != nil || set.Classifier == nil || len(set.Tools) != 0 {
		t.Fatalf("Open empty = %+v, %v", set, err)
	}
	if err := set.Close(); err != nil {
		t.Fatalf("Close empty: %v", err)
	}
}

func TestOpenLoadsToolsAndPolicy(t *testing.T) {
	a := &stubAdapter{tools: []coretools.Tool{
		stubTool{name: "docs_drop"}, stubTool{name: "docs_rollback"}, stubTool{name: "docs_read"},
	}}
	stubOpen(t, a)
	set, err := Open(context.Background(), validConfig, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(set.Tools) != 3 {
		t.Fatalf("tools = %d, want 3", len(set.Tools))
	}
	if set.Classifier.Classify("docs_drop", nil) != permission.Block {
		t.Fatal("docs_drop not blocked")
	}
	if set.Classifier.Classify("docs_rollback", nil) != permission.Defer {
		t.Fatal("docs_rollback not deferred")
	}
	if set.Classifier.Classify("docs_read", nil) != permission.Allow {
		t.Fatal("docs_read not allowed")
	}
	if len(set.HITL) != 1 || set.HITL["docs_rollback"].Description == "" {
		t.Fatalf("HITL = %+v", set.HITL)
	}
	if err := set.Close(); err != nil || !a.closeCalled {
		t.Fatalf("Close = %v, called=%v", err, a.closeCalled)
	}
}

func TestOpenClosesOnFailure(t *testing.T) {
	cases := []*stubAdapter{
		{tools: []coretools.Tool{stubTool{name: "docs_drop"}}, loadErr: errors.New("load")},
		{tools: []coretools.Tool{stubTool{name: "docs_drop"}, stubTool{name: "docs_drop"}}},
		{tools: []coretools.Tool{stubTool{name: "docs_read"}}},
	}
	for i, a := range cases {
		stubOpen(t, a)
		if _, err := Open(context.Background(), validConfig, nil); err == nil {
			t.Errorf("case %d Open succeeded", i)
		}
		if !a.closeCalled {
			t.Errorf("case %d did not close adapter", i)
		}
	}
}

func TestCloseReportsError(t *testing.T) {
	a := &stubAdapter{tools: []coretools.Tool{
		stubTool{name: "docs_drop"}, stubTool{name: "docs_rollback"},
	}, closeErr: errors.New("close")}
	stubOpen(t, a)
	set, err := Open(context.Background(), validConfig, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := set.Close(); err == nil {
		t.Fatal("Close did not report error")
	}
}
