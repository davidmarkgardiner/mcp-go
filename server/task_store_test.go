package server

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
)

func TestFileTaskStoreRestoresCompletedTask(t *testing.T) {
	store := NewFileTaskStore(t.TempDir())
	first := NewMCPServer("test", "1.0", WithTaskStore(store))
	entry, err := first.createTask(context.Background(), "durable-task", "read-only-tool", nil, nil)
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	first.completeTask(entry, &mcp.CallToolResult{
		Content: []mcp.Content{mcp.NewTextContent("durable result")},
	}, nil)

	restarted := NewMCPServer("test", "1.0", WithTaskStore(store))
	if restarted.taskStoreErr != nil {
		t.Fatalf("restore tasks: %v", restarted.taskStoreErr)
	}
	task, _, err := restarted.getTask(context.Background(), "durable-task")
	if err != nil {
		t.Fatalf("get restored task: %v", err)
	}
	if task.Status != mcp.TaskStatusCompleted {
		t.Fatalf("restored task status = %q, want completed", task.Status)
	}
	result, requestErr := restarted.handleTaskResult(context.Background(), 1, mcp.TaskResultRequest{
		Params: mcp.TaskResultParams{TaskId: "durable-task"},
	})
	if requestErr != nil {
		t.Fatalf("get restored result: %v", requestErr)
	}
	if len(result.Content) != 1 {
		t.Fatalf("restored result content = %#v", result.Content)
	}
	text, ok := result.Content[0].(mcp.TextContent)
	if !ok || text.Text != "durable result" {
		t.Fatalf("restored text = %#v", result.Content[0])
	}
}

func TestTaskTTLBoundsSupplyDefaultAndRejectUnsafeValues(t *testing.T) {
	server := NewMCPServer("test", "1.0", WithTaskTTLBounds(60_000, 120_000))
	ttl, err := server.taskTTL(nil)
	if err != nil || ttl == nil || *ttl != 60_000 {
		t.Fatalf("default task TTL = %v, %v", ttl, err)
	}
	zero := int64(0)
	if _, err := server.taskTTL(&mcp.TaskParams{TTL: &zero}); err == nil {
		t.Fatal("zero task TTL was accepted")
	}
	tooLong := int64(120_001)
	if _, err := server.taskTTL(&mcp.TaskParams{TTL: &tooLong}); err == nil {
		t.Fatal("over-maximum task TTL was accepted")
	}
}

func TestTaskStorePersistsSanitisedScopeWithoutArguments(t *testing.T) {
	store := NewFileTaskStore(t.TempDir())
	first := NewMCPServer("test", "1.0", WithTaskStore(store), WithTaskScopeExtractor(func(_ mcp.CallToolRequest) (json.RawMessage, error) {
		return json.RawMessage(`{"cluster":"aks-a","namespace":"team-a"}`), nil
	}))
	request := mcp.CallToolRequest{}
	request.Params.Arguments = map[string]any{"cluster": "aks-a", "token": "must-not-be-persisted"}
	scope, err := first.taskScope(request)
	if err != nil {
		t.Fatalf("scope: %v", err)
	}
	ctx := context.WithValue(context.Background(), taskScopeContextKey{}, scope)
	entry, err := first.createTask(ctx, "scoped-task", "read-only-tool", nil, nil)
	if err != nil {
		t.Fatalf("create task: %v", err)
	}
	first.completeTask(entry, &mcp.CallToolResult{}, nil)
	records, err := store.Load(context.Background())
	if err != nil || len(records) != 1 {
		t.Fatalf("load durable scope: records=%#v err=%v", records, err)
	}
	if string(records[0].Scope) != `{"cluster":"aks-a","namespace":"team-a"}` {
		t.Fatalf("unsafe or missing task scope: %s", records[0].Scope)
	}
}

func TestFileTaskStoreMarksInterruptedTaskFailedAfterRestart(t *testing.T) {
	store := NewFileTaskStore(t.TempDir())
	first := NewMCPServer("test", "1.0", WithTaskStore(store))
	if _, err := first.createTask(context.Background(), "interrupted-task", "read-only-tool", nil, nil); err != nil {
		t.Fatalf("create task: %v", err)
	}

	restarted := NewMCPServer("test", "1.0", WithTaskStore(store))
	task, _, err := restarted.getTask(context.Background(), "interrupted-task")
	if err != nil {
		t.Fatalf("get restarted task: %v", err)
	}
	if task.Status != mcp.TaskStatusFailed || task.StatusMessage != "server restarted before task completed" {
		t.Fatalf("interrupted task was not safely failed: %#v", task)
	}
}
