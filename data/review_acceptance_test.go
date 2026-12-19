package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/fsnotify/fsnotify"
)

func TestWatchFailureRecapturesContent(t *testing.T) {
	t.Parallel()
	for _, failure := range []error{fsnotify.ErrEventOverflow, errors.New("watch failed")} {
		t.Run(failure.Error(), func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "rules")
			if err := os.WriteFile(file, []byte("first"), 0600); err != nil {
				t.Fatal(err)
			}
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				input := fileInput(file, nil)
				input.Triggers.WatchFiles = true
				spec.Inputs = []Input[string, testValue]{input}
			})
			run, err := instance.Refresh(context.Background(), RefreshOptions{})
			if err != nil {
				t.Fatal(err)
			}
			waitRun(t, run)
			if err = os.WriteFile(file, []byte("second"), 0600); err != nil {
				t.Fatal(err)
			}
			if err = instance.watchFailure(context.Background(), nil, failure); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for get(t, instance, "rule").Value.Text != "second" {
				if time.Now().After(deadline) {
					t.Fatal("watch failure did not rescan source")
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}

func TestHTTPAbsentCapture(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusNotFound, http.StatusGone} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
			defer server.Close()
			source, err := HTTPSource(HTTPSourceOptions{URL: server.URL, Client: server.Client()}).Capture(context.Background(), CaptureRequest{})
			if err != nil || !source.Absent || len(source.Content) != 0 || source.ID == "" {
				t.Fatal(source, err)
			}
		})
	}
}

func TestResolverConfiguredConflictAuthority(t *testing.T) {
	t.Parallel()
	for _, kind := range []ResolutionKind{KeepExisting, UseProposed} {
		t.Run(string(kind), func(t *testing.T) {
			_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Guard = GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
					return ReviewDecision{Kind: ReportConflict, Conflicts: []Conflict{{ID: "semantic", ChangeIndex: 0}}}, nil
				})
				spec.Resolver = ResolverFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue], []Conflict) (Resolution[testValue], error) {
					return Resolution[testValue]{Kind: kind, Reason: "configured authority"}, nil
				})
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			receipt, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "conflict", Changes: []Change[testValue]{put("a", "a", 0)}})
			if err != nil {
				t.Fatal(err)
			}
			state, err := instance.WaitProposal(ctx, receipt.ID)
			if err != nil {
				t.Fatal(err)
			}
			expected := Rejected
			if kind == UseProposed {
				expected = Published
			}
			if state.Status != expected {
				t.Fatal(state)
			}
		})
	}
}

func TestApprovalExpiryAndNewConflicts(t *testing.T) {
	t.Parallel()
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Guard = GuardFunc[string, testValue](func(_ context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
			conflicts := []Conflict{{ID: "original", ChangeIndex: 0}}
			if len(r.Grants) > 0 {
				conflicts = append(conflicts, Conflict{ID: "new", ChangeIndex: 0})
			}
			return ReviewDecision{Kind: ReportConflict, Conflicts: conflicts}, nil
		})
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	receipt, err := instance.Submit(ctx, Proposal[testValue]{RequestKey: "conflicts", Changes: []Change[testValue]{put("a", "a", 0)}})
	if err != nil {
		t.Fatal(err)
	}
	state, err := instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Conflicted {
		t.Fatal(state, err)
	}
	approval := Approval{RequestKey: "expired", ProposalID: receipt.ID, ProposalRevision: 1, Actor: "host", Reason: "reviewed", ExpiresAt: time.Now().Add(-time.Second), Conflicts: []ConflictRef{{ID: "original"}}}
	if _, err = instance.Approve(ctx, approval); !errors.Is(err, ErrInvalidConfig) {
		t.Fatal("expired approval accepted", err)
	}
	approval.RequestKey = "valid"
	approval.ExpiresAt = time.Now().Add(time.Hour)
	if _, err = instance.Approve(ctx, approval); err != nil {
		t.Fatal(err)
	}
	state, err = instance.WaitProposal(ctx, receipt.ID)
	if err != nil || state.Status != Conflicted || len(state.Decision.Conflicts) != 2 {
		t.Fatal("new conflict bypassed", state, err)
	}
	var raw storedProposal
	if err = instance.pipeline.catalog.options.Store.read(ctx, func(st *storeState) error { raw = copyJSON(*st.Proposals[receipt.ID]); return nil }); err != nil {
		t.Fatal(err)
	}
	raw.Grants[0].ExpiresAt = time.Now().Add(-time.Second)
	if len(validGrants(&raw, &storedSnapshot{})) != 0 {
		t.Fatal("expired grant remained valid")
	}
}

func TestSelectedToolsPublishToTheirDataset(t *testing.T) {
	t.Parallel()
	c, instance := fixture(t, nil)
	first := publish(t, instance, "a", put("branch", "a", 0))
	second := publish(t, instance, "b", put("branch", "b", 1))
	selection := SourceSelection{"branch": {Ref: "a"}}
	if err := c.options.Store.update(context.Background(), func(st *storeState) error {
		st.Instances[addressKey(instance.address)].Heads[selectionKey(selection)] = first.PublishedSnapshot
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	access, err := instance.OpenAccess(context.Background(), AccessOptions{Role: "editor", Sources: selection, Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer access.Close()
	tool, _ := access.Tool(OpPropose)
	result, err := tool.Execute(context.Background(), json.RawMessage(`{"request_key":"on-a","changes":[{"kind":"put","record":{"key":"own","title":"own","context":"","value":{"text":"a-only"}}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state, err := instance.WaitProposal(ctx, result.(Submission).ID)
	if err != nil || state.Status != Published {
		t.Fatal(state, err)
	}
	view, err := instance.OpenSnapshot(ctx, state.PublishedSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	record, err := view.Get(ctx, "branch")
	if err != nil || record.Value.Text != "a" {
		t.Fatal("tool rebased onto another selected dataset", record, err)
	}
	other, err := instance.OpenSnapshot(ctx, second.PublishedSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err = other.Get(ctx, "own"); !errors.Is(err, ErrNotFound) {
		t.Fatal("other snapshot changed", err)
	}
}

func TestDeniedTriggerDoesNotSupersedeAdmittedBuild(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	_, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Triggers: TriggerPolicy[string]{Condition: func(context.Context, TriggerContext[string]) (bool, error) { return false, nil }}, Ingest: IngestorFunc[string, testValue](func(ctx context.Context, _ IngestRequest[string, testValue]) (Proposal[testValue], error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return Proposal[testValue]{}, ctx.Err()
			}
			return Proposal[testValue]{Changes: []Change[testValue]{put("build", "admitted", 0)}}, nil
		})}}
	})
	run, err := instance.Refresh(context.Background(), RefreshOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, entered)
	if err = instance.Notify(context.Background(), TriggerEvent{ID: "denied", Kind: HostSignal}); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitRun(t, run)
	if get(t, instance, "build").Value.Text != "admitted" {
		t.Fatal("denied event superseded existing work")
	}
}

func TestManagedWorkerRejectsNonJSONSchemaWithoutPanic(t *testing.T) {
	t.Parallel()
	cyclic := map[string]any{}
	cyclic["cycle"] = cyclic
	for name, schema := range map[string]map[string]any{"generated": nil, "compatible": nil, "unsupported": {"bad": func() {}}, "cyclic": cyclic} {
		for _, role := range []string{"guard", "ingest"} {
			t.Run(name+"/"+role, func(t *testing.T) {
				store, err := NewMemoryStore(StoreOptions{})
				if err != nil {
					t.Fatal(err)
				}
				defer store.Close()
				backend := backendFunc(func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error) {
					t.Error("pipeline definition performed model work")
					return agents.Response{}, errors.New("unexpected model work")
				})
				catalog, err := New(Options{Store: store, Namespace: "invalid-worker", Agents: agents.Options{Backend: backend}})
				if err != nil {
					t.Fatal(err)
				}
				defer catalog.Close()
				spec := PipelineSpec[string, testValue]{ID: "invalid", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard()}
				outputSchema := schema
				if name == "compatible" {
					outputSchema = reviewSchema()
					if role == "ingest" {
						outputSchema = proposalSchema(spec.Contract.Schema(), true)
					}
				}
				agent := AgentSpec{Config: agents.AgentConfig{Provider: agents.Codex, OutputSchema: outputSchema}}
				if role == "guard" {
					spec.Guard = AgentGuard[string, testValue](agent)
				} else {
					spec.Inputs = []Input[string, testValue]{{ID: "input", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) { return nil, nil }, Ingest: AgentIngestor[string, testValue](agent)}}
				}
				pipeline, err := Define(catalog, spec)
				if name == "generated" || name == "compatible" {
					if err != nil || pipeline == nil {
						t.Fatal("valid managed worker definition rejected", err)
					}
				} else if !errors.Is(err, ErrInvalidConfig) {
					t.Fatal("invalid worker schema did not return configuration error", err)
				}
			})
		}
	}
}
