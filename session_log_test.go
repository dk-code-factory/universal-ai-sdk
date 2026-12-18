package agents

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSessionLogSharedManagerMetadataAndSelection(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var metadata []SessionLogMetadata
	m, _ := testSessionLogManager(t, FileSessionLogOptions{Select: func(meta SessionLogMetadata) (*SessionLogFileOptions, error) {
		mu.Lock()
		metadata = append(metadata, meta)
		mu.Unlock()
		if meta.Agent == "discard" {
			return nil, nil
		}
		return &SessionLogFileOptions{}, nil
	}})
	backend := backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{Text: "ok"}, nil })
	var teams []*Orchestrator
	for i := 0; i < 2; i++ {
		team, err := New(Options{Backend: backend, SessionLogManager: m, Agents: map[string]AgentConfig{"same": {Provider: Codex, Model: "test", Instructions: "not session metadata"}, "discard": {Provider: Codex}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = team.Close() })
		teams = append(teams, team)
	}
	var wg sync.WaitGroup
	for _, team := range teams {
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(team *Orchestrator) {
				defer wg.Done()
				a, err := team.Start(context.Background(), "same")
				if err != nil {
					t.Error(err)
					return
				}
				h, err := a.Message(context.Background(), "hello")
				if err != nil {
					t.Error(err)
				} else if _, err = h.Wait(context.Background()); err != nil {
					t.Error(err)
				}
				if err = a.Close(); err != nil {
					t.Error(err)
				}
			}(team)
		}
	}
	wg.Wait()
	if err := teams[0].Close(); err != nil {
		t.Fatal(err)
	}
	a, err := teams[1].Start(context.Background(), "discard")
	if err != nil {
		t.Fatal("closing first orchestrator closed manager", err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if err = teams[1].Close(); err != nil {
		t.Fatal(err)
	}
	if len(metadata) != 5 {
		t.Fatal("missing metadata", len(metadata))
	}
	ids := map[string]bool{}
	runs := map[string]bool{}
	for _, meta := range metadata {
		if ids[meta.AgentID] || meta.CreatedAt.IsZero() || meta.Directory == "" || meta.ForkLineage != (ForkLineage{}) {
			t.Fatal("bad metadata", meta)
		}
		ids[meta.AgentID] = true
		runs[meta.RunID] = true
		if meta.Agent == "same" && (meta.Model != "test" || meta.Provider != Codex) {
			t.Fatal(meta)
		}
	}
	if len(runs) != 2 {
		t.Fatal("orchestrators share run IDs")
	}
	files := 0
	filepath.Walk(m.options.Root, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		if !info.IsDir() {
			files++
		}
		return nil
	})
	if files != 4 || len(m.sessions) != 0 {
		t.Fatal("selection or handle ownership failed", files, len(m.sessions))
	}
}

func TestSessionLogForkMetadata(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var metas []SessionLogMetadata
	m, _ := testSessionLogManager(t, FileSessionLogOptions{Select: func(meta SessionLogMetadata) (*SessionLogFileOptions, error) {
		mu.Lock()
		metas = append(metas, meta)
		mu.Unlock()
		return nil, nil
	}})
	b := newForkTestBackend()
	o, err := New(Options{Backend: b, SessionLogManager: m, Agents: map[string]AgentConfig{"a": {Provider: Codex, Model: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	source, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	child, receipt, err := o.Fork(ctx, source, allowFork(source))
	if err != nil {
		t.Fatal(err)
	}
	defer child.Close()
	if len(metas) != 2 || metas[1].ForkLineage != receipt.Lineage || metas[1].AgentID != child.c.id || metas[1].RunID != metas[0].RunID {
		t.Fatal("fork metadata missing", metas, receipt)
	}
}

func TestSessionLogContentEventsAndTerminalResult(t *testing.T) {
	t.Parallel()
	m, _ := testSessionLogManager(t, FileSessionLogOptions{})
	backend := contentBackend{backendFunc: func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
		output, _ := json.Marshal(OutputEvent{MessageID: r.TaskID, Text: "streamed text", Phase: "final_answer"})
		emit(Event{Type: EventOutputDelta, Data: output})
		emit(Event{Type: "approval.payload", Data: json.RawMessage(`{"secret":"sensitive-callback-payload"}`)})
		emit(Event{Type: "tool.result", Data: json.RawMessage(`{"callId":"host-call","name":"tool","status":"failed","error":"sensitive-handler-error","arguments":"sensitive-arguments"}`)})
		return Response{Text: "authoritative answer", Structured: json.RawMessage(`{"answer":42}`), Accounting: testAccounting()}, errors.New("sensitive-backend-error")
	}}
	o, err := New(Options{Backend: backend, SessionLogManager: m, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex, Model: "test", OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"answer": map[string]any{"type": "integer"}}, "required": []string{"answer"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	a, err := o.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	image := testContentPNG(t)
	correlation := Correlation{CollaborationID: "collaboration", WorkID: "work", Participant: "p"}
	h, err := a.MessageContentWithOptions(context.Background(), MessageOptions{Correlation: correlation}, ContentBlock{Type: ContentText, Text: "accepted text"}, ContentBlock{Type: ContentImage, Image: &ImageContent{Data: image, MediaType: "image/png"}}, ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:pdf", Data: []byte("%PDF-binary-body"), MediaType: "application/pdf"}}, ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:text", Data: []byte("resource text"), MediaType: "text/plain"}}, ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "data:application/octet-stream;base64,c2VjcmV0LWJvZHk=", Data: []byte("secret-binary-body"), MediaType: "application/octet-stream"}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := h.Wait(context.Background())
	if err == nil || result.Text != "authoritative answer" || result.Cost.EstimatedUSD == nil || string(result.Structured) != `{"answer":42}` {
		t.Fatal("lost terminal response", result, err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(m.options.Root, o.runID, "a", a.c.id+".sdk.jsonl")
	records := readSessionRecords(t, path)
	seen := map[string]bool{}
	for i, record := range records {
		if record.Sequence != uint64(i+1) {
			t.Fatal("sequence not monotonic")
		}
		if record.Type != "session" && (record.TaskID != result.TaskID || record.Correlation != correlation) {
			t.Fatal("task attribution lost", record)
		}
		seen[record.Type] = true
		if record.Type == "task.result" {
			var terminal struct {
				Result Result
				Error  string
			}
			if err = json.Unmarshal(record.Data, &terminal); err != nil {
				t.Fatal(err)
			}
			if terminal.Result.Text != result.Text || terminal.Result.Cost.KnownEstimatedUSD != result.Cost.KnownEstimatedUSD || terminal.Error != "failure" {
				t.Fatal("incorrect terminal record", terminal)
			}
		}
	}
	for _, kind := range []string{"session", "message.accepted", "output.delta", "tool.result", "task.result"} {
		if !seen[kind] {
			t.Fatal("missing record", kind)
		}
	}
	data, _ := os.ReadFile(path)
	for _, secret := range []string{"sensitive-callback-payload", "sensitive-handler-error", "sensitive-arguments", "sensitive-backend-error", "%PDF-binary-body", "c2VjcmV0LWJvZHk=", "secret-binary-body", base64.StdEncoding.EncodeToString(image)} {
		if strings.Contains(string(data), secret) {
			t.Fatal("excluded payload was logged", secret)
		}
	}
	if !strings.Contains(string(data), "accepted text") || !strings.Contains(string(data), "resource text") || !strings.Contains(string(data), "urn:pdf") {
		t.Fatal("accepted content missing")
	}
}

func TestSessionLogOverlappingTaskAttribution(t *testing.T) {
	t.Parallel()
	m, _ := testSessionLogManager(t, FileSessionLogOptions{})
	started, release := make(chan struct{}), make(chan struct{})
	backend := backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		payload, _ := json.Marshal(OutputEvent{MessageID: "host-message", Text: "first answer"})
		emit(Event{Type: EventOutputMessage, Data: payload})
		return Response{Text: "first answer"}, nil
	})
	o, err := New(Options{Backend: backend, SessionLogManager: m, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.MessageWithOptions(ctx, "first", MessageOptions{Correlation: Correlation{"c", "first", "p"}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	queuedCtx, cancelQueued := context.WithCancel(ctx)
	second, err := a.MessageWithOptions(queuedCtx, "second", MessageOptions{Correlation: Correlation{"c", "second", "p"}})
	if err != nil {
		t.Fatal(err)
	}
	cancelQueued()
	// Exercise terminal publication beside a still-active first turn.
	if !a.c.cancelQueued(second) {
		t.Fatal("second turn was not queued")
	}
	secondResult, err := second.Wait(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	firstResult, err := first.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	records := readSessionRecords(t, filepath.Join(m.options.Root, o.runID, "a", a.c.id+".sdk.jsonl"))
	for _, record := range records {
		switch record.TaskID {
		case firstResult.TaskID:
			if record.WorkID != "first" {
				t.Fatal("first task acquired second attribution", record)
			}
		case secondResult.TaskID:
			if record.WorkID != "second" || record.Type == EventOutputMessage {
				t.Fatal("second task acquired first output", record)
			}
		case "":
			if record.Type != "session" {
				t.Fatal(record)
			}
		default:
			t.Fatal("unknown task", record)
		}
	}
}

func TestSessionLogFailuresPreserveOutcomesAndAccounting(t *testing.T) {
	t.Parallel()
	for _, asynchronous := range []bool{false, true} {
		for _, policy := range []SessionLogErrorPolicy{SessionLogReturnError, SessionLogReportAndContinue} {
			t.Run(fmt.Sprintf("async=%t/policy=%d", asynchronous, policy), func(t *testing.T) {
				var calls, reports atomic.Int32
				m, clock := testSessionLogManager(t, FileSessionLogOptions{ErrorPolicy: policy, OnError: func(SessionLogMetadata, error) { reports.Add(1) }})
				var sink *fileSessionLog
				backend := backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
					calls.Add(1)
					if !asynchronous {
						_ = sink.sdk.Close()
						clock.advance(time.Minute)
					}
					return Response{Text: "actual result", Accounting: testAccounting()}, nil
				})
				o, err := New(Options{Backend: backend, Prices: testPrices(), SessionLogManager: m, Agents: map[string]AgentConfig{"a": {Provider: Codex, Model: "test"}}})
				if err != nil {
					t.Fatal(err)
				}
				defer o.Close()
				a, err := o.Start(context.Background(), "a")
				if err != nil {
					t.Fatal(err)
				}
				sink = a.c.log.log.(*fileSessionLog)
				task, err := a.Message(context.Background(), "hello")
				if err != nil {
					t.Fatal(err)
				}
				result, err := task.Wait(context.Background())
				if result.Text != "actual result" || result.Cost.EstimatedUSD == nil || result.Cost.KnownEstimatedUSD <= 0 || (err != nil) != (!asynchronous && policy == SessionLogReturnError) {
					t.Fatal("logging replaced model outcome", result, err)
				}
				if asynchronous {
					_ = sink.sdk.Close()
					clock.advance(time.Minute)
				}
				repeated, repeatErr := task.Wait(context.Background())
				if repeated.Text != result.Text || (repeatErr != nil) != (err != nil) {
					t.Fatal("completed outcome changed")
				}
				next, submitErr := a.Message(context.Background(), "next")
				if policy == SessionLogReturnError {
					if !errors.Is(submitErr, ErrSessionLog) || calls.Load() != 1 {
						t.Fatal("latched failure allowed model replay", submitErr)
					}
				} else {
					if submitErr != nil {
						t.Fatal(submitErr)
					}
					if nextResult, nextErr := next.Wait(context.Background()); nextErr != nil || nextResult.Text != "actual result" {
						t.Fatal(nextResult, nextErr)
					}
				}
				if closeErr := a.Close(); (closeErr != nil) != (policy == SessionLogReturnError) {
					t.Fatal("close policy", closeErr)
				}
				if reports.Load() != 1 {
					t.Fatal("failure reported repeatedly", reports.Load())
				}
				entries := o.Ledger().Entries()
				if len(entries) == 0 || entries[0].KnownEstimatedUSD != result.Cost.KnownEstimatedUSD {
					t.Fatal("accounting changed")
				}
			})
		}
	}
}

type sessionLogStartupBackend struct{ calls atomic.Int32 }

func (b *sessionLogStartupBackend) Start(context.Context, Request) error { b.calls.Add(1); return nil }
func (b *sessionLogStartupBackend) Run(context.Context, Request, func(Event)) (Response, error) {
	b.calls.Add(1)
	return Response{}, nil
}
func TestSessionLogOpenFailureBeforeBackend(t *testing.T) {
	t.Parallel()
	b := &sessionLogStartupBackend{}
	m, _ := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogNative}})
	o, err := New(Options{Backend: b, SessionLogManager: m, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if _, err = o.Start(context.Background(), "a"); !errors.Is(err, ErrUnsupportedFeature) || b.calls.Load() != 0 {
		t.Fatal("backend started before failed log open", err, b.calls.Load())
	}
}

// An explicitly selected discard never evaluates an archive exporter.
type sessionExportTestBackend struct{ exports atomic.Int32 }

func (b *sessionExportTestBackend) Run(context.Context, Request, func(Event)) (Response, error) {
	return Response{Text: "unchanged", Accounting: testAccounting()}, nil
}
func (b *sessionExportTestBackend) NativeSessionExporter(string, Provider) (NativeSessionExporter, error) {
	return func(context.Context, io.Writer) error { b.exports.Add(1); return errors.New("must not export") }, nil
}
func TestSessionLogDefaultDiscardDoesNotExport(t *testing.T) {
	t.Parallel()
	b := &sessionExportTestBackend{}
	o, err := New(Options{Backend: b, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex, Model: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	result, err := o.Run(context.Background(), "a", "hello")
	if err != nil || result.Text != "unchanged" || result.Cost.EstimatedUSD == nil {
		t.Fatal(result, err)
	}
	if err = o.Close(); err != nil || b.exports.Load() != 0 {
		t.Fatal("discard exported", err, b.exports.Load())
	}
}

type recordFailureLog struct{ discardSessionLog }

func (recordFailureLog) Record(record SessionLogRecord) error {
	if record.Type == EventOutputDelta {
		return errors.New("custom record failure")
	}
	return nil
}

type recordFailureLogManager struct{}

func (recordFailureLogManager) Open(context.Context, SessionLogRequest) (SessionLog, error) {
	return recordFailureLog{}, nil
}
func TestSessionLogCustomManagerRecordErrorIsLatched(t *testing.T) {
	t.Parallel()
	backend := backendFunc(func(_ context.Context, _ Request, emit func(Event)) (Response, error) {
		emit(Event{Type: EventOutputDelta, Data: json.RawMessage(`{"text":"partial"}`)})
		return Response{Text: "terminal", Accounting: testAccounting()}, nil
	})
	team, err := New(Options{Backend: backend, SessionLogManager: recordFailureLogManager{}, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex, Model: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	agent, err := team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	task, err := agent.Message(context.Background(), "hello")
	if err != nil {
		t.Fatal(err)
	}
	result, err := task.Wait(context.Background())
	if !errors.Is(err, ErrSessionLog) || result.Text != "terminal" || result.Cost.EstimatedUSD == nil {
		t.Fatal("custom error replaced result", result, err)
	}
	if _, err = agent.Message(context.Background(), "next"); !errors.Is(err, ErrSessionLog) {
		t.Fatal("custom manager error was not retained", err)
	}
	if err = agent.Close(); !errors.Is(err, ErrSessionLog) {
		t.Fatal("custom error absent from close", err)
	}
}
