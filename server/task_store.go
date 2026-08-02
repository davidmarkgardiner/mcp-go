package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

// PersistedTask is the durable representation of an MCP task. It deliberately
// stores the task's client-visible state, its access scope, and the completed
// result, but never request headers or credentials.
type PersistedTask struct {
	Task        mcp.Task        `json:"task"`
	SessionID   string          `json:"sessionId,omitempty"`
	ToolName    string          `json:"toolName"`
	Scope       json.RawMessage `json:"scope,omitempty"`
	CreatedAt   time.Time       `json:"createdAt"`
	Completed   bool            `json:"completed"`
	ResultKind  string          `json:"resultKind,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	ResultError string          `json:"resultError,omitempty"`
}

// TaskStore persists task snapshots. Implementations must make Save atomic:
// task lifecycle transitions are acknowledged to a client only after the
// durable record has been updated.
type TaskStore interface {
	Load(context.Context) ([]PersistedTask, error)
	Save(context.Context, PersistedTask) error
	Delete(context.Context, string) error
}

// FileTaskStore is a small, dependency-free JSON store suited to a single
// server replica with a durable volume. It uses atomic rename to avoid partial
// task files after a process crash. Multi-replica deployments should provide a
// shared TaskStore implementation instead.
type FileTaskStore struct {
	dir string
	mu  sync.Mutex
}

func (s *MCPServer) restoreTasks(ctx context.Context) error {
	records, err := s.taskStore.Load(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, record := range records {
		createdAt, err := time.Parse(time.RFC3339, record.Task.CreatedAt)
		if err != nil {
			return fmt.Errorf("restore task %q: invalid createdAt: %w", record.Task.TaskId, err)
		}
		if record.Task.TTL != nil && createdAt.Add(time.Duration(*record.Task.TTL)*time.Millisecond).Before(now) {
			s.expiredTasks[record.Task.TaskId] = now
			if err := s.taskStore.Delete(ctx, record.Task.TaskId); err != nil {
				return err
			}
			continue
		}
		entry := &taskEntry{
			task:      record.Task,
			sessionID: record.SessionID,
			toolName:  record.ToolName,
			scope:     record.Scope,
			createdAt: record.CreatedAt,
			done:      make(chan struct{}),
			completed: record.Completed,
		}
		if entry.createdAt.IsZero() {
			entry.createdAt = createdAt
		}
		if !entry.completed || !entry.task.Status.IsTerminal() {
			// An interrupted request is never replayed. This preserves the task
			// handle and makes the restart outcome explicit to the caller.
			entry.task.Status = mcp.TaskStatusFailed
			entry.task.StatusMessage = "server restarted before task completed"
			entry.task.LastUpdatedAt = now.UTC().Format(time.RFC3339)
			entry.completed = true
			entry.resultErr = errors.New(entry.task.StatusMessage)
			record = s.persistedTask(entry)
			if err := s.taskStore.Save(ctx, record); err != nil {
				return err
			}
		} else if record.ResultError != "" {
			entry.resultErr = errors.New(record.ResultError)
		} else if len(record.Result) > 0 {
			switch record.ResultKind {
			case "callToolResult":
				var result mcp.CallToolResult
				if err := json.Unmarshal(record.Result, &result); err != nil {
					return fmt.Errorf("restore task %q result: %w", record.Task.TaskId, err)
				}
				entry.result = &result
			case "createTaskResult":
				var result mcp.CreateTaskResult
				if err := json.Unmarshal(record.Result, &result); err != nil {
					return fmt.Errorf("restore task %q result: %w", record.Task.TaskId, err)
				}
				entry.result = &result
			default:
				return fmt.Errorf("restore task %q: unsupported result kind %q", record.Task.TaskId, record.ResultKind)
			}
		}
		close(entry.done)
		s.tasks[record.Task.TaskId] = entry
		if record.Task.TTL != nil && *record.Task.TTL > 0 {
			remaining := time.Until(createdAt.Add(time.Duration(*record.Task.TTL) * time.Millisecond))
			if remaining > 0 {
				go s.scheduleTaskCleanup(record.Task.TaskId, remaining.Milliseconds())
			}
		}
	}
	return nil
}

func (s *MCPServer) persistedTask(entry *taskEntry) PersistedTask {
	record := PersistedTask{
		Task:      entry.task,
		SessionID: entry.sessionID,
		ToolName:  entry.toolName,
		Scope:     entry.scope,
		CreatedAt: entry.createdAt,
		Completed: entry.completed,
	}
	if entry.resultErr != nil {
		record.ResultError = entry.resultErr.Error()
	}
	switch result := entry.result.(type) {
	case *mcp.CallToolResult:
		record.ResultKind = "callToolResult"
		record.Result, _ = json.Marshal(result)
	case *mcp.CreateTaskResult:
		record.ResultKind = "createTaskResult"
		record.Result, _ = json.Marshal(result)
	}
	return record
}

func (s *MCPServer) saveTask(ctx context.Context, entry *taskEntry) error {
	if s.taskStore == nil {
		return nil
	}
	s.tasksMu.RLock()
	record := s.persistedTask(entry)
	s.tasksMu.RUnlock()
	return s.taskStore.Save(ctx, record)
}

// NewFileTaskStore creates a task store rooted at dir. The directory is
// created lazily by the first Save operation.
func NewFileTaskStore(dir string) *FileTaskStore { return &FileTaskStore{dir: dir} }

func (s *FileTaskStore) Load(ctx context.Context) ([]PersistedTask, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read task store: %w", err)
	}
	result := make([]PersistedTask, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		payload, err := os.ReadFile(filepath.Join(s.dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read task record %q: %w", entry.Name(), err)
		}
		var task PersistedTask
		if err := json.Unmarshal(payload, &task); err != nil {
			return nil, fmt.Errorf("decode task record %q: %w", entry.Name(), err)
		}
		if task.Task.TaskId == "" {
			return nil, fmt.Errorf("decode task record %q: missing task id", entry.Name())
		}
		result = append(result, task)
	}
	return result, nil
}

func (s *FileTaskStore) Save(ctx context.Context, task PersistedTask) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if task.Task.TaskId == "" {
		return fmt.Errorf("save task: missing task id")
	}
	payload, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("encode task %q: %w", task.Task.TaskId, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return fmt.Errorf("create task store: %w", err)
	}
	tmp, err := os.CreateTemp(s.dir, ".task-*.tmp")
	if err != nil {
		return fmt.Errorf("create task record: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return fmt.Errorf("secure task record: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		tmp.Close()
		return fmt.Errorf("write task record: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync task record: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close task record: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(s.dir, task.Task.TaskId+".json")); err != nil {
		return fmt.Errorf("commit task record: %w", err)
	}
	return nil
}

func (s *FileTaskStore) Delete(ctx context.Context, taskID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(filepath.Join(s.dir, taskID+".json"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete task record: %w", err)
	}
	return nil
}
