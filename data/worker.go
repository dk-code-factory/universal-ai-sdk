package data

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

type managedWorker struct {
	mu      sync.Mutex
	spec    AgentSpec
	catalog *Catalog
	profile string
	schema  string
}

func (w *managedWorker) bind(c *Catalog, name string, schema map[string]any) (func(), error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.catalog != nil {
		if w.catalog == c && w.schema == digest(schema) {
			return func() {}, nil
		}
		return nil, ErrInvalidConfig
	}
	config := w.spec.Config
	if config.OutputSchema != nil && digest(config.OutputSchema) != digest(schema) {
		return nil, fmt.Errorf("%w: worker output schema is generated", ErrInvalidConfig)
	}
	if c.options.Agents.Backend == nil {
		return nil, fmt.Errorf("%w: managed worker requires agent backend", ErrInvalidConfig)
	}
	config.OutputSchema = copyJSON(schema)
	previous, existed := c.profiles[name]
	w.catalog = c
	w.profile = name
	w.schema = digest(schema)
	c.profiles[name] = config
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.catalog, w.profile, w.schema = nil, "", ""
		if existed {
			c.profiles[name] = previous
		} else {
			delete(c.profiles, name)
		}
	}, nil
}
func (w *managedWorker) run(ctx context.Context, prompt any) (json.RawMessage, error) {
	w.mu.Lock()
	c, name := w.catalog, w.profile
	w.mu.Unlock()
	if c == nil {
		return nil, ErrInvalidConfig
	}
	c.mu.Lock()
	team := c.team
	c.mu.Unlock()
	if team == nil {
		return nil, ErrInvalidConfig
	}
	b, e := json.Marshal(prompt)
	if e != nil {
		return nil, ErrInvalidRecord
	}
	agent, e := team.Start(ctx, name)
	if e != nil {
		return nil, e
	}
	defer agent.Close()
	handle, e := agent.Message(ctx, string(b))
	if e != nil {
		return nil, e
	}
	result, e := handle.Wait(ctx)
	return result.Structured, e
}

type agentIngestor[K, T any] struct{ managedWorker }

func AgentIngestor[K, T any](spec AgentSpec) Ingestor[K, T] {
	return &agentIngestor[K, T]{managedWorker: managedWorker{spec: spec}}
}
func (w *agentIngestor[K, T]) Ingest(ctx context.Context, r IngestRequest[K, T]) (Proposal[T], error) {
	var proposal Proposal[T]
	records := []Record[json.RawMessage]{}
	if r.Current == nil {
		return proposal, ErrInvalidConfig
	}
	if e := r.Current.Export(ctx, Query{}, func(record Record[T]) error {
		wire, e := encodeRecord(r.Current.contract, record)
		if e != nil {
			return e
		}
		records = append(records, wire)
		return nil
	}); e != nil {
		return proposal, e
	}
	b, e := w.run(ctx, struct {
		Key      K                         `json:"key"`
		Sources  []SourceRevision          `json:"sources"`
		Current  []Record[json.RawMessage] `json:"current"`
		Previous SourceManifest            `json:"previous"`
		Repair   *ReviewDecision           `json:"repair,omitempty"`
	}{r.Key, r.Sources, records, r.Previous, r.Repair})
	if e != nil {
		return proposal, e
	}
	var raw Proposal[json.RawMessage]
	if json.Unmarshal(b, &raw) != nil {
		return proposal, ErrInvalidRecord
	}
	return decodeProposal(r.Current.contract, raw)
}

type agentGuard[K, T any] struct{ managedWorker }

func AgentGuard[K, T any](spec AgentSpec) Guard[K, T] {
	return &agentGuard[K, T]{managedWorker: managedWorker{spec: spec}}
}
func (w *agentGuard[K, T]) Review(ctx context.Context, r ReviewRequest[K, T]) (ReviewDecision, error) {
	var decision ReviewDecision
	records := []Record[json.RawMessage]{}
	if e := r.Current.Export(ctx, Query{}, func(record Record[T]) error {
		wire, e := encodeRecord(r.Current.contract, record)
		if e != nil {
			return e
		}
		records = append(records, wire)
		return nil
	}); e != nil {
		return decision, e
	}
	wireProposal, e := encodeProposal(r.Current.contract, r.Proposal)
	if e != nil {
		return decision, e
	}
	b, e := w.run(ctx, struct {
		Key      K                         `json:"key"`
		Proposal Proposal[json.RawMessage] `json:"proposal"`
		Current  []Record[json.RawMessage] `json:"current"`
		Origin   Origin                    `json:"origin"`
		Grants   []OverrideGrant           `json:"grants"`
	}{r.Key, wireProposal, records, r.Origin, r.Grants})
	if e != nil {
		return decision, e
	}
	if json.Unmarshal(b, &decision) != nil {
		return decision, ErrInvalidRecord
	}
	return decision, nil
}
