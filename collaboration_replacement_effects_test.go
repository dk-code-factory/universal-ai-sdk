package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReplacementScopedEffectRetainsRealCallbackAndNoReplay(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			f := &assignedFixture{input: make(chan AssignedWork, 4), control: make(chan CollaborationControl, 4), sessions: make(chan collaborationToolSession, 8), cancel: cancel}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var effects atomic.Int32
			op, err := ScopedCollaborationOperation(CollaborationOperation{Name: "write", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: func(ctx context.Context, _ CollaborationInvocation, _ json.RawMessage) (any, error) {
				return RunCollaborationEffect(ctx, "stable-resource-key", func(context.Context) (string, error) {
					effects.Add(1)
					close(entered)
					<-release
					return "unresolved", errors.New("uncertain external reply")
				})
			}}, HostAccessScope{Resource: "document:one", Action: "write"})
			if err != nil {
				t.Fatal(err)
			}
			clock := manualClockForTest(t, time.Now())
			opts := CollaborationOptions{AssignedWork: &AssignedWorkOptions{Work: f.input, StatusPolicy: rejectWorkPolicy}, Control: f.control, EventCapacity: 512, WorkTimeout: 8 * time.Second, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{Clock: clock, ValidateGrants: func(context.Context, CoordinatorRequest, CoordinatorDecision) error { return nil }}, Participants: &ParticipantOptions{}, Limits: &CollaborationLimits{Clock: clock}}
			ownershipOptions(&opts)
			f.h, err = NewCollaboration(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				cancel()
				done := make(chan struct{})
				go func() {
					_ = f.h.Close()
					if f.team != nil {
						_ = f.team.Close()
					}
					close(done)
				}()
				waitOwnershipSignal(t, done)
			})
			t.Cleanup(func() { once.Do(func() { close(release) }) })
			catalog := []CollaborationOperation{CollaborationWorkOperation(), CollaborationPeerOperation(), CollaborationCoordinatorOperation(), op}
			bridge := mustBridge(t, catalog...)
			configs := map[string]AgentConfig{}
			for _, alias := range []string{"a", "b"} {
				tools := []Tool{bridge.Tool()}
				if prebound {
					tools, err = f.h.Tools(alias, catalog...)
					if err != nil {
						t.Fatal(err)
					}
				}
				configs[alias] = AgentConfig{Provider: Codex, Tools: tools}
			}
			backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				s := collaborationToolSession{ctx, r, make(chan struct{})}
				f.sessions <- s
				select {
				case <-s.finish:
				case <-ctx.Done():
				}
				if r.Participant == "a" {
					return Response{Text: "retained partial", Accounting: nil}, ctx.Err()
				}
				return Response{Text: "fresh", Accounting: testAccounting()}, ctx.Err()
			})
			f.team, err = New(Options{Backend: backend, Agents: configs, Concurrency: 2, Prices: testPrices()})
			if err != nil {
				t.Fatal(err)
			}
			for _, alias := range []string{"a", "b"} {
				agent, e := f.team.Start(ctx, alias)
				if e != nil {
					t.Fatal(e)
				}
				f.agents = append(f.agents, agent)
				if !prebound {
					if e := bridge.Bind(f.h, alias, agent); e != nil {
						t.Fatal(e)
					}
				}
				if e := f.h.Attach(alias, agent); e != nil {
					t.Fatal(e)
				}
			}
			candidate := replacementCandidate(t, f, "a", prebound)
			if e := f.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return candidate, nil }, Validate: func(context.Context, ReplacementCandidate) error { return nil }}); e != nil {
				t.Fatal(e)
			}
			admitOwnershipWork(t, f, ownershipWork("effect", "a"))
			old := collabReceive(t, f.sessions)
			// A real C3 host authorization grants only this canonical operation/resource.
			_, err = assignedTool(t, old, "coordinate", map[string]any{"action": "state", "key": "scope", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "a", Values: map[string]string{"request": "write"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "scope-approved", "update")
			d.Effects = CoordinatorEffects{Access: []HostAccessRequest{{Participant: "a", Operation: "write", Resource: "document:one", Actions: []string{"write"}, ExpiresAt: clock.Now().Add(time.Second)}}}
			f.h.coordinatorDecision(d)
			if r := collabReceive(t, f.h.CoordinatorResults()); !r.Applied {
				t.Fatal(r)
			}
			toolResult := make(chan error, 1)
			go func() { _, e := assignedTool(t, old, "write", map[string]any{}); toolResult <- e }()
			waitOwnershipSignal(t, entered)
			w := findOwnershipWork(t, f.h, "effect")
			request := replacementRequest(t, f.h, "effect-replacement")
			record, e := f.h.RequestReplacement(context.Background(), request)
			if e != nil {
				t.Fatal(e)
			}
			replacementApprove(t, f.h, record)
			replacement := replacementAwait(t, f.h, "effect-replacement", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !replacement.Applied {
				t.Fatal(replacement)
			}
			snapshot := f.h.Snapshot()
			if len(snapshot.WorkOwnership.Effects) != 1 || snapshot.WorkOwnership.Effects[0].Settled || len(snapshot.WorkOwnership.Fences[0].EffectIDs) != 1 {
				t.Fatal(snapshot.WorkOwnership)
			}
			if _, e := assignedTool(t, old, "write", map[string]any{}); !errors.Is(e, ErrCollaborationTools) {
				t.Fatal(e)
			}
			finishPeerSession(old)
			collabEventually(t, func() bool { w = findOwnershipWork(t, f.h, "effect"); return w.History[0].Outcome != nil })
			if f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled {
				t.Fatal("invented callback settlement")
			}
			w = findOwnershipWork(t, f.h, w.WorkID)
			fence := f.h.Snapshot().WorkOwnership.Fences[0]
			_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "exact-host-fence", Revision: f.h.Snapshot().WorkOwnership.Revision, Reconciliations: []WorkReconciliation{{WorkID: w.WorkID, FenceID: fence.ID, Revision: w.Revision, FenceRevision: fence.Revision, Outcome: "completed", Reason: "host fenced the external resource transaction"}}})
			if err != nil {
				t.Fatal(err)
			}
			w = findOwnershipWork(t, f.h, w.WorkID)
			_, err = f.h.ApplyWorkTransaction(context.Background(), WorkTransaction{ID: "callback-still-running", Revision: f.h.Snapshot().WorkOwnership.Revision, Ownership: []WorkOwnershipChange{ownershipChange(w, "continue", "a")}})
			if !errors.Is(err, ErrWorkUnresolved) {
				t.Fatal(err)
			}
			once.Do(func() { close(release) })
			if e := collabReceive(t, toolResult); e == nil {
				t.Fatal("lost uncertain callback error")
			}
			collabEventually(t, func() bool { return f.h.Snapshot().WorkOwnership.Fences[0].PhysicalSettled })
			assertNoOwnershipSession(t, f)
			w = findOwnershipWork(t, f.h, w.WorkID)
			applyOwnership(t, f.h, "explicit-new-content", ownershipChange(w, "continue", "a"))
			next := collabReceive(t, f.sessions)
			if effects.Load() != 1 || next.request.Participant != "a" {
				t.Fatal("effect replay", effects.Load(), next.request)
			}
			f.control <- CollaborationControl{CancelWorkID: w.WorkID}
			out := collabReceive(t, f.h.AssignedOutcomes())
			if !out.Work.Settled || len(out.Work.History) != 1 || out.Work.History[0].Outcome.Result.Text != "retained partial" {
				t.Fatal(out)
			}
			entries := f.team.Ledger().Entries()
			if len(entries) != 1 || len(candidate.Results()) != 1 {
				t.Fatal(entries)
			}
			for _, entry := range entries {
				if entry.TaskID == old.request.TaskID && entry.EstimatedUSD != nil {
					t.Fatal(entry)
				}
			}
			if _, err := RunCollaborationEffect(context.Background(), "forged", func(context.Context) (string, error) { t.Fatal("forged callback ran"); return "completed", nil }); !errors.Is(err, ErrHostAccess) {
				t.Fatal(err)
			}
		})
	}
}
