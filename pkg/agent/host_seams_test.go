package agent

import (
	"strings"
	"testing"

	"github.com/projanvil/langchain-golang/langchain/agents"
	"github.com/projanvil/langchain-golang/langchain/agents/middleware"
	"github.com/projanvil/langchain-golang/langgraph/checkpoint"
)

func TestBuildSystemPromptHostInstructions(t *testing.T) {
	scope, _, _ := testScope(t, false)
	base, err := buildSystemPrompt(scope)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(base, "## Run context") {
		t.Fatalf("default prompt lost its run context: %q", base)
	}

	scope.ExtraSystemPrompt = "Always answer in short sentences."
	extended, err := buildSystemPrompt(scope)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(extended, "## Host instructions") ||
		!strings.Contains(extended, scope.ExtraSystemPrompt) {
		t.Fatalf("host instructions missing: %q", extended)
	}
	if !strings.HasSuffix(extended, scope.ExtraSystemPrompt+"\n") {
		t.Fatal("host instructions must come after the run contract")
	}
}

func TestBuildAcceptsHostMiddlewareAndOptions(t *testing.T) {
	scope, _, _ := testScope(t, false)
	retry, err := middleware.NewToolRetryMiddleware()
	if err != nil {
		t.Fatal(err)
	}
	scope.Middleware = []any{retry}
	scope.AgentOptions = []agents.AgentOption{
		agents.WithAgentRecursionLimit(3),
	}
	if _, err := Build(NewDemoModel(), checkpoint.NewMemorySaver(), scope); err != nil {
		t.Fatalf("Build with host middleware: %v", err)
	}
}

func TestBuildKeepDefaultHITLWhenNoOverride(t *testing.T) {
	scope, _, _ := testScope(t, false)
	scope.ExtraHITL = map[string]middleware.InterruptConfig{
		"aoa_send": {
			AllowedDecisions: []middleware.DecisionType{middleware.DecisionApprove},
			Description:      "Approve outbound message.",
		},
	}
	if _, err := Build(NewDemoModel(), checkpoint.NewMemorySaver(), scope); err != nil {
		t.Fatalf("Build with extra HITL: %v", err)
	}
}
