package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
)

type sessionLogDirtyKey struct{}
type sessionLogCloseKey struct{}

// Protect SDK outcome propagation even when a custom manager returns an error
// without retaining it itself. The manager still owns policy and all storage.
type sessionRecorder struct {
	log     SessionLog
	mu      sync.Mutex
	failure error
}

func (r *sessionRecorder) latch(err error) error {
	if err != nil {
		r.mu.Lock()
		if r.failure == nil {
			r.failure = errors.Join(ErrSessionLog, err)
		}
		r.mu.Unlock()
	}
	return err
}
func (r *sessionRecorder) err() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	err := r.failure
	r.mu.Unlock()
	return errors.Join(err, r.log.Err())
}
func (r *sessionRecorder) record(task string, correlation Correlation, kind string, data any) {
	if r == nil {
		return
	}
	// Avoid even projecting content in default discard mode.
	if _, ok := r.log.(discardSessionLog); ok {
		return
	}
	if r.err() != nil {
		return
	}
	payload, err := json.Marshal(data)
	if err == nil {
		err = r.log.Record(SessionLogRecord{TaskID: task, Correlation: correlation, Type: kind, Data: payload})
	}
	r.latch(err)
}
func (r *sessionRecorder) close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	return r.latch(r.log.Close(ctx))
}
func (r *sessionRecorder) dirty() {
	if r != nil {
		r.log.NativeHistoryDirty()
	}
}
func (c *controller) openSessionLog(ctx context.Context) error {
	var exporter NativeSessionExporter
	if backend, ok := c.team.backend.(BackendNativeSessionExporter); ok {
		// Capability lookup happens before backend startup. The function itself is
		// invoked only after a dirty notification on the initialized instance.
		exporter, _ = backend.NativeSessionExporter(c.id, c.config.Provider)
	}
	log, err := c.team.logs.Open(ctx, SessionLogRequest{Metadata: SessionLogMetadata{ForkLineage: c.lineage, RunID: c.team.runID, AgentID: c.id, Agent: c.name, Provider: c.config.Provider, Model: c.config.Model, Directory: c.config.Directory, CreatedAt: time.Now().UTC()}, NativeExporter: exporter})
	if err != nil {
		return err
	}
	if log == nil {
		return errors.Join(ErrSessionLog, errors.New("manager returned no session log"))
	}
	c.log = &sessionRecorder{log: log}
	return nil
}
func (r *sessionRecorder) event(event Event) {
	if r == nil {
		return
	}
	if _, ok := r.log.(discardSessionLog); ok {
		return
	}
	var data any
	switch event.Type {
	case EventOutputDelta, EventOutputMessage:
		var output OutputEvent
		if json.Unmarshal(event.Data, &output) != nil {
			return
		}
		data = output
	case EventNativeProgress:
		var progress NativeProgressEvent
		if json.Unmarshal(event.Data, &progress) != nil {
			return
		}
		data = progress
	case "tool.call", "tool.result":
		var tool NativeChildToolEvent
		if json.Unmarshal(event.Data, &tool) != nil {
			return
		}
		tool.Error = "" // Never retain handler errors or interaction payloads.
		data = tool
	case "task.queued", "task.started", "task.completed", "task.failed", "task.cancelled", "task.budget_denied", "task.accounting_failed":
		// Accounting is captured with the authoritative terminal result below.
	default:
		return
	}
	r.record(event.TaskID, event.Correlation, event.Type, data)
	if event.Type == EventOutputDelta || event.Type == EventOutputMessage || event.Type == EventNativeProgress || event.Type == "tool.call" || event.Type == "tool.result" {
		r.dirty()
	}
}

type sessionLogContent struct {
	Type      ContentType `json:"type"`
	Text      string      `json:"text,omitempty"`
	MediaType string      `json:"mediaType,omitempty"`
	URI       string      `json:"uri,omitempty"`
	Name      string      `json:"name,omitempty"`
	Bytes     int         `json:"bytes,omitempty"`
}

func (r *sessionRecorder) accepted(m *message) {
	if r == nil {
		return
	}
	if _, ok := r.log.(discardSessionLog); ok {
		return
	}
	blocks := make([]sessionLogContent, 0, len(m.content)+1)
	if m.prompt != "" {
		blocks = append(blocks, sessionLogContent{Type: ContentText, Text: m.prompt})
	}
	for _, block := range m.content {
		item := sessionLogContent{Type: block.Type, Text: block.Text}
		if image := block.Image; image != nil {
			item.MediaType = image.MediaType
			item.Bytes = len(image.Data)
		}
		if resource := block.Resource; resource != nil {
			item.URI = sessionLogURI(resource.URI)
			item.MediaType = resource.MediaType
			item.Bytes = len(resource.Data)
			if resource.MediaType == "text/plain" {
				item.Text = string(resource.Data)
			}
		}
		if link := block.ResourceLink; link != nil {
			item.URI = sessionLogURI(link.URI)
			item.Name = link.Name
			item.MediaType = link.MediaType
		}
		blocks = append(blocks, item)
	}
	r.record(m.id, m.correlation, "message.accepted", blocks)
}
func (r *sessionRecorder) terminal(m *message, result Result, err error) {
	if r == nil {
		return
	}
	if _, ok := r.log.(discardSessionLog); ok {
		return
	}
	r.record(m.id, m.correlation, "task.result", struct {
		Result Result `json:"result"`
		Error  string `json:"error"`
	}{result, sessionLogErrorCategory(err)})
}

func sessionLogErrorCategory(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, ErrSessionLog) {
		return "session_log"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "cancelled"
	}
	for _, kind := range []ErrorKind{ErrAuthenticationRequired, ErrUnsupportedFeature, ErrConversationLost, ErrProtocolFailure, ErrModelUnavailable, ErrUnavailable, ErrBackpressure, ErrInterrupted, ErrBudgetExhausted, ErrBudgetUnknownCost, ErrOwnershipConflict} {
		if errors.Is(err, kind) {
			return string(kind)
		}
	}
	if errors.Is(err, ErrInvalidStructuredOutput) {
		return "structured_output"
	}
	return "failure"
}

// A data URI is an inline attachment body, not an identifying URI.
func sessionLogURI(uri string) string {
	if len(uri) >= 5 && strings.EqualFold(uri[:5], "data:") {
		return "data:"
	}
	return uri
}
