package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"
)

var ErrSessionLog = errors.New("session logging failed")

// SessionLogMetadata is immutable host metadata, with no native identifiers,
// credentials, environment or callbacks. Model is the configured selection.
type SessionLogMetadata struct {
	ForkLineage
	RunID     string    `json:"runId"`
	AgentID   string    `json:"agentId"`
	Agent     string    `json:"agent"`
	Provider  Provider  `json:"provider"`
	Model     string    `json:"model,omitempty"`
	Directory string    `json:"directory"`
	CreatedAt time.Time `json:"createdAt"`
}

// NativeSessionExporter writes only the provider's session archive. It must
// honor ctx and must not export a database, configuration or credential store.
type NativeSessionExporter func(context.Context, io.Writer) error

type SessionLogRequest struct {
	Metadata       SessionLogMetadata
	NativeExporter NativeSessionExporter
}

// BackendNativeSessionExporter is optional. The returned function may run beside
// Run and must remain usable until CloseAgent begins. Native IDs stay private.
// Providers without reviewed native export support return ErrUnsupportedFeature.
type BackendNativeSessionExporter interface {
	NativeSessionExporter(agentID string, provider Provider) (NativeSessionExporter, error)
}

// SessionLogManager is caller-owned and safe for concurrent orchestrators. SDK
// shutdown closes individual handles, never the borrowed manager.
type SessionLogManager interface {
	Open(context.Context, SessionLogRequest) (SessionLog, error)
}

// SessionLog methods can be called concurrently. Errors are latched until Close;
// implementations implementing report-and-continue return nil after reporting.
// Close is idempotent and flushes before the backend releases execution state.
type SessionLog interface {
	Record(SessionLogRecord) error
	NativeHistoryDirty()
	Sync(context.Context) error
	Err() error
	Close(context.Context) error
}

// SessionLogRecord is the version 1 SDK JSONL envelope. Managers assign Version,
// Sequence and Time. Data is a safe projection, never a raw provider frame.
type SessionLogRecord struct {
	Version  int       `json:"version"`
	Sequence uint64    `json:"sequence"`
	Time     time.Time `json:"time"`
	Correlation
	TaskID string          `json:"taskId,omitempty"`
	Type   string          `json:"type"`
	Data   json.RawMessage `json:"data,omitempty"`
}

// DiscardSessionLogManager has no storage, buffers, timers or native exports.
// Its zero value is ready to use.
type DiscardSessionLogManager struct{}

func (DiscardSessionLogManager) Open(context.Context, SessionLogRequest) (SessionLog, error) {
	return discardSessionLog{}, nil
}

type discardSessionLog struct{}

func (discardSessionLog) Record(SessionLogRecord) error { return nil }
func (discardSessionLog) NativeHistoryDirty()           {}
func (discardSessionLog) Sync(context.Context) error    { return nil }
func (discardSessionLog) Err() error                    { return nil }
func (discardSessionLog) Close(context.Context) error   { return nil }
