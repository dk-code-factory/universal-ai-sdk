package data

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type failingWireContract struct {
	numberContract
	fail *atomic.Bool
	err  error
}

func (c failingWireContract) Encode(value customNumber) (json.RawMessage, error) {
	if c.fail.Load() {
		return nil, c.err
	}
	return c.numberContract.Encode(value)
}

func TestSnapshotWireIntegrationsPreserveEmptyOrderAndErrors(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	prompts := make(chan json.RawMessage, 4)
	var calls atomic.Int32
	backend := backendFunc(func(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
		calls.Add(1)
		select {
		case prompts <- json.RawMessage(r.Prompt):
		case <-ctx.Done():
			return agents.Response{}, ctx.Err()
		}
		if r.Agent.OutputSchema["properties"].(map[string]any)["kind"] != nil {
			return agents.Response{Structured: json.RawMessage(`{"kind":"accept"}`)}, nil
		}
		return agents.Response{Structured: json.RawMessage(`{"request_key":"result","changes":[{"kind":"put","record":{"key":"result","title":"Result","context":"Wire test","value":{"text":"1"}}}]}`)}, nil
	})
	catalog, err := New(Options{Store: store, Namespace: "wire-integrations", Agents: agents.Options{Backend: backend}})
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	var fail atomic.Bool
	encodingError := errors.New("encoding deliberately unavailable")
	contract := failingWireContract{fail: &fail, err: encodingError}
	guard := AgentGuard[string, customNumber](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}})
	ingest := AgentIngestor[string, customNumber](AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex}})
	_, err = Define(catalog, PipelineSpec[string, customNumber]{ID: "workers", Revision: "1", Key: StringKey(), Contract: contract, Guard: guard, Inputs: []Input[string, customNumber]{{ID: "input", Revision: "1", Ingest: ingest, Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }}}})
	if err != nil {
		t.Fatal(err)
	}
	pipeline, err := Define(catalog, PipelineSpec[string, customNumber]{ID: "records", Revision: "1", Key: StringKey(), Contract: contract, Guard: GuardFunc[string, customNumber](func(context.Context, ReviewRequest[string, customNumber]) (ReviewDecision, error) {
		return ReviewDecision{Kind: Accept}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	if err = catalog.Start(ctx); err != nil {
		t.Fatal(err)
	}
	instance, err := pipeline.For("key")
	if err != nil {
		t.Fatal(err)
	}
	checkRecords := func(raw json.RawMessage, field string, want []string) {
		t.Helper()
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(raw, &envelope); err != nil {
			t.Fatal(err)
		}
		var records []Record[json.RawMessage]
		if err := json.Unmarshal(envelope[field], &records); err != nil || records == nil {
			t.Fatal("wire array became null", string(raw), err)
		}
		keys := []string{}
		for _, record := range records {
			keys = append(keys, record.Key)
			var value map[string]string
			if err := json.Unmarshal(record.Value, &value); err != nil || value["text"] == "" {
				t.Fatal("custom wire encoding lost", string(record.Value), err)
			}
		}
		if !reflect.DeepEqual(keys, want) {
			t.Fatal("wire record order", keys, want)
		}
	}
	nextPrompt := func() json.RawMessage {
		t.Helper()
		select {
		case prompt := <-prompts:
			return prompt
		case <-ctx.Done():
			t.Fatal("managed prompt not received", ctx.Err())
			return nil
		}
	}
	check := func(want []string) {
		t.Helper()
		view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
		if err != nil {
			t.Fatal(err)
		}
		defer view.Close()
		if _, err = ingest.Ingest(ctx, IngestRequest[string, customNumber]{Key: "key", Current: view}); err != nil {
			t.Fatal(err)
		}
		checkRecords(nextPrompt(), "current", want)
		if _, err = guard.Review(ctx, ReviewRequest[string, customNumber]{Key: "key", Current: view}); err != nil {
			t.Fatal(err)
		}
		checkRecords(nextPrompt(), "current", want)
		source, err := PipelineSource(instance, AcquireOptions{Freshness: CachedOnly}).Capture(ctx, CaptureRequest{})
		if err != nil {
			t.Fatal(err)
		}
		checkRecords(source.Content, "records", want)
	}
	check([]string{})
	proposal := Proposal[customNumber]{RequestKey: "seed", Changes: []Change[customNumber]{{Kind: Put, Record: &Record[customNumber]{Key: "z", Title: "Z", Value: 2}}, {Kind: Put, Record: &Record[customNumber]{Key: "a", Title: "A", Value: 1}}}}
	receipt, err := instance.Submit(ctx, proposal)
	if err != nil {
		t.Fatal(err)
	}
	state, err := instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Published {
		t.Fatal(state, err)
	}
	check([]string{"a", "z"})
	view, err := instance.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	before := calls.Load()
	fail.Store(true)
	if _, err = ingest.Ingest(ctx, IngestRequest[string, customNumber]{Current: view}); !errors.Is(err, encodingError) {
		t.Fatal("ingestion lost encoding error", err)
	}
	if _, err = guard.Review(ctx, ReviewRequest[string, customNumber]{Current: view}); !errors.Is(err, encodingError) {
		t.Fatal("guard lost encoding error", err)
	}
	if source, err := PipelineSource(instance, AcquireOptions{Freshness: CachedOnly}).Capture(ctx, CaptureRequest{}); !errors.Is(err, encodingError) || len(source.Content) != 0 {
		t.Fatal("capture lost encoding error", source, err)
	}
	if calls.Load() != before {
		t.Fatal("encoding failure executed managed work", before, calls.Load())
	}
}
