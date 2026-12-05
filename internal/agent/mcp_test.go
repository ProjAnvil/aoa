package agent

import (
	"context"
	"strings"
	"testing"

	"github.com/projanvil/langchain-golang/core/schema"
	coretools "github.com/projanvil/langchain-golang/core/tools"
	"github.com/projanvil/langchain-golang/langchain/agents/middleware"
	"github.com/projanvil/langchain-golang/langgraph/checkpoint"

	"github.com/projanvil/aoa/internal/memory"
	"github.com/projanvil/aoa/internal/permission"
	"github.com/projanvil/aoa/internal/store"
)

func testScopeExtra(t *testing.T) Scope {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	mem, err := memory.Open(t.TempDir())
	if err != nil {
		t.Fatalf("memory.Open: %v", err)
	}
	return Scope{
		Store:      st,
		Memory:     mem,
		SessionID:  "s1",
		TaskID:     "t1",
		Classifier: permission.DefaultClassifier(),
	}
}

type externalTool struct {
	name string
}

func (t externalTool) Name() string        { return t.name }
func (t externalTool) Description() string { return "external" }
func (t externalTool) ArgsSchema() schema.Schema {
	return schema.Object(map[string]schema.Schema{}, "")
}
func (t externalTool) Invoke(context.Context, map[string]any) (coretools.Result, error) {
	return coretools.Result{Content: "external ok"}, nil
}

func TestBuildToolsAddsExternalTools(t *testing.T) {
	scope := testScopeExtra(t)
	scope.ExtraTools = []coretools.Tool{externalTool{name: "docs_read"}}
	tools, err := buildTools(scope)
	if err != nil {
		t.Fatalf("buildTools: %v", err)
	}
	found := false
	for _, tool := range tools {
		if tool.Name() == "docs_read" {
			found = true
		}
	}
	if !found {
		t.Fatal("external tool missing")
	}
}

func TestBuildToolsRejectsDuplicates(t *testing.T) {
	scope := testScopeExtra(t)
	scope.ExtraTools = []coretools.Tool{externalTool{name: "aoa_send"}}
	if _, err := buildTools(scope); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("buildTools duplicate = %v", err)
	}
	scope.ExtraTools = []coretools.Tool{nil}
	if _, err := buildTools(scope); err == nil || !strings.Contains(err.Error(), "nil") {
		t.Fatalf("buildTools nil = %v", err)
	}
}

func TestBuildMergesExtraHITL(t *testing.T) {
	scope := testScopeExtra(t)
	scope.ExtraHITL = map[string]middleware.InterruptConfig{
		"docs_rollback": {AllowedDecisions: []middleware.DecisionType{middleware.DecisionApprove}},
	}
	if _, err := Build(NewDemoModel(), checkpoint.NewMemorySaver(), scope); err != nil {
		t.Fatalf("Build: %v", err)
	}
	scope.ExtraHITL[""] = middleware.InterruptConfig{}
	if _, err := Build(NewDemoModel(), checkpoint.NewMemorySaver(), scope); err == nil {
		t.Fatal("Build accepted empty HITL name")
	}
	scope.ExtraHITL = map[string]middleware.InterruptConfig{
		"aoa_rollback": {AllowedDecisions: []middleware.DecisionType{middleware.DecisionApprove}},
	}
	if _, err := Build(NewDemoModel(), checkpoint.NewMemorySaver(), scope); err == nil {
		t.Fatal("Build accepted duplicate HITL name")
	}
}
