package agents

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func connectionQueuedSupervisor(t *testing.T, adjust func(*CollaborationOptions), extra func(*supervisorFixture, *Options, *SupervisorOptions)) (*supervisorFixture, func(), chan struct{}) {
	t.Helper()
	gate, queued := make(chan struct{}), make(chan struct{}, 4)
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	f := newSupervisorFixture(t, 3, SupervisorOptions{AllowStatusSuggestions: true}, func(o *CollaborationOptions) {
		o.Work = nil
		o.AssignedWork = &AssignedWorkOptions{StatusPolicy: rejectWorkPolicy}
		ownershipOptions(o)
		o.Connection = &CollaborationConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &ReviewReviseOptions{Author: "a", Reviewer: "b"}}
		if adjust != nil {
			adjust(o)
		}
	}, func(f *supervisorFixture, o *Options, s *SupervisorOptions) {
		o.OnEvent = func(e Event) {
			if e.Type == "task.queued" && e.Participant == "coordinator" {
				queued <- struct{}{}
				select {
				case <-gate:
				case <-f.h.context.Done():
				}
			}
		}
		if extra != nil {
			extra(f, o, s)
		}
	})
	t.Cleanup(release)
	return f, release, queued
}
func queueConnectionArtifact(t *testing.T, f *supervisorFixture, queued <-chan struct{}) CoordinatorRequest {
	t.Helper()
	f.assigned <- assignedInput("view", false)
	if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
		t.Fatal(a)
	}
	ss := map[string]collaborationToolSession{}
	for i := 0; i < 2; i++ {
		s := collabReceive(t, f.sessions)
		ss[s.request.Participant] = s
	}
	if _, err := recipeCall(t, ss["a"], "artifact", "artifact", "original immutable content", "", ""); err != nil {
		t.Fatal(err)
	}
	collabReceive(t, queued)
	original := f.h.Snapshot().Coordinator.Records[0].Request
	for _, s := range ss {
		close(s.finish)
	}
	collabEventually(t, func() bool {
		w := f.h.Snapshot().AssignedWork[0]
		return w.Assignments[0].Outcome != nil && w.Assignments[1].Outcome != nil
	})
	return original
}
func TestConnectionSupervisorFrozenViewRejectsChangesDuringEvaluation(t *testing.T) {
	t.Parallel()

	for _, schema := range []bool{false, true} {
		t.Run(map[bool]string{false: "model", true: "schema-retry"}[schema], func(t *testing.T) {
			t.Parallel()

			f, release, queued := connectionQueuedSupervisor(t, nil, nil)
			original := queueConnectionArtifact(t, f, queued)
			release()
			call := collabReceive(t, f.calls)
			if call.request.Request.Revision == original.Revision || call.request.Request.Proposal.TaskID != original.Proposal.TaskID || call.request.Request.ID != original.ID || !call.request.Request.Deadline.Equal(original.Deadline) {
				t.Fatal(call.request)
			}
			row := f.h.Snapshot().AssignedWork[0]
			f.h.hostWorkProposal(WorkStatusProposal{WorkID: row.WorkID, Revision: row.Revision, Key: "changed-during-model", Kind: "progress", Content: "new explicit evidence"})
			collabReceive(t, f.h.WorkStatusResults())
			if schema {
				call.reply <- supervisorTestReply{response: Response{Structured: json.RawMessage(`{"invalid":true}`), Accounting: testAccounting()}}
			} else {
				supervisorSend(call, supervisorReplyFor(call, "accept"))
			}
			result := collabReceive(t, f.h.SupervisorResults())
			if result.Err == nil || result.Decision != nil && result.Decision.Applied {
				t.Fatal(result)
			}
			if schema && (len(result.Turns) != 2 || result.Turns[1].PreparedRequest != nil) {
				t.Fatal("stale schema retry was evaluated", result)
			}
			if len(result.Turns) == 0 || result.Turns[0].PreparedRequest == nil || string(mustCoordinatorJSON(result.Turns[0].PreparedRequest)) != call.native.Prompt {
				t.Fatal("actual execution audit differs", result)
			}
			result.Turns[0].PreparedRequest.Request.Proposal.Content = "mutated"
			if !reflect.DeepEqual(original, f.h.Snapshot().Coordinator.Records[0].Request) {
				t.Fatal("source request overwritten")
			}
			if f.h.Snapshot().Supervisor.Records[0].Turns[0].PreparedRequest.Request.Proposal.Content == "mutated" {
				t.Fatal("execution copy aliases")
			}
			select {
			case unexpected := <-f.calls:
				t.Fatal("stale view reran", unexpected.request)
			default:
			}
			if s := f.h.Snapshot().AssignedWork[0]; s.Status != WorkPending || s.ReviewRevise.Revisions != 0 {
				t.Fatal(s)
			}
		})
	}
}

func TestConnectionSupervisorExecutionPromptGrowthBounds(t *testing.T) {
	t.Parallel()

	for _, bound := range []string{"prompt", "intent", "exact"} {
		t.Run(bound, func(t *testing.T) {
			t.Parallel()

			f, release, queued := connectionQueuedSupervisor(t, nil, func(_ *supervisorFixture, o *Options, _ *SupervisorOptions) {
				inner := o.Backend
				o.Backend = backendFunc(func(ctx context.Context, r Request, e func(Event)) (Response, error) {
					out, err := inner.Run(ctx, r, e)
					if r.Participant != "coordinator" {
						out.Text = strings.Repeat("large source result ", 1000)
					}
					return out, err
				})
			})
			original := queueConnectionArtifact(t, f, queued)
			// Build the exact execution view while the native task is accepted but held
			// before any permit/model evaluation. Its only expected transition is own
			// nativeActive settlement, as in the SDK preparation helper.
			f.h.mu.Lock()
			r := f.h.supervisor.byRequest[original.ID]
			expected := *copySupervisorRequest(&r.request)
			expected.Request.Work = f.h.coordinatorWorkProjectionLocked(r.source.route.work, original.Proposal)
			expected.Request = f.h.projectCoordinatorRequestLocked(expected.Request, participantAudience{coordinator: true})
			for i := range expected.Request.Work.Assignments {
				expected.Request.Work.Assignments[i].Outcome.Err = nil
			}
			expected.Request.Revision = f.h.coordinatorRevisionLocked()
			if expected.Status != nil {
				w := r.source.route.work.assigned.row
				expected.Status = &SupervisorWorkView{WorkID: w.WorkID, Status: w.Status, Revision: w.Revision}
			}
			// Hash size is fixed. The exact digest value depends on the private active turn.
			data, _ := json.Marshal(expected)
			initialBytes := f.h.intentBytes
			if bound == "prompt" {
				f.h.supervisor.options.MaxPromptBytes = len(data) - 1
			}
			if bound == "intent" {
				f.h.options.Delivery.MaxIntentBytes = len(data) - 1
			}
			if bound == "exact" {
				f.h.supervisor.options.MaxPromptBytes = len(data)
				f.h.options.Delivery.MaxIntentBytes = len(data)
			}
			f.h.mu.Unlock()
			if initialBytes >= len(data) {
				t.Fatal("fixture did not grow", initialBytes, len(data))
			}
			release()
			if bound == "exact" {
				call := collabReceive(t, f.calls)
				if len(call.native.Prompt) != len(data) {
					t.Fatal("exact prompt size", len(call.native.Prompt), len(data))
				}
				f.h.mu.Lock()
				actualBytes := f.h.intentBytes
				f.h.mu.Unlock()
				if actualBytes != len(call.native.Prompt) {
					t.Fatal("dynamic byte reservation", actualBytes, len(call.native.Prompt))
				}
				supervisorSend(call, supervisorReplyFor(call, "reject"))
				if result := collabReceive(t, f.h.SupervisorResults()); result.Err != nil {
					t.Fatal(result)
				}
			} else {
				result := collabReceive(t, f.h.SupervisorResults())
				if !errors.Is(result.Err, ErrCollaborationOverflow) || len(result.Turns) != 1 || result.Turns[0].PreparedRequest != nil {
					t.Fatal(result)
				}
				select {
				case c := <-f.calls:
					t.Fatal("oversized view invoked model", c.request)
				default:
				}
			}
			collabEventually(t, func() bool { return f.h.Snapshot().Delivery.IntentBytes == 0 && f.h.Snapshot().Limits.InFlight == 0 })
			if !reflect.DeepEqual(original, f.h.Snapshot().Coordinator.Records[0].Request) {
				t.Fatal("growth altered source")
			}
		})
	}
}

func TestConnectionSupervisorStatusRetainsPhysicalPolicyAndExactReadSet(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"accept", "refuse", "stale", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			entered := make(chan struct{}, 1)
			policyGate := make(chan struct{})
			var once sync.Once
			releasePolicy := func() { once.Do(func() { close(policyGate) }) }
			f, release, queued := connectionQueuedSupervisor(t, func(o *CollaborationOptions) {
				o.AssignedWork.StatusPolicy = func(_ context.Context, _ WorkReport, s AssignedWorkSnapshot) (WorkStatusDecision, error) {
					entered <- struct{}{}
					<-policyGate
					if mode == "refuse" {
						return WorkStatusDecision{Revision: s.Revision}, nil
					}
					return WorkStatusDecision{Revision: s.Revision, Status: WorkCompleted}, nil
				}
			}, nil)
			t.Cleanup(releasePolicy)
			queueConnectionArtifact(t, f, queued)
			release()
			call := collabReceive(t, f.calls)
			reply := supervisorReplyFor(call, "reject")
			reply.Status = &SupervisorStatusSuggestion{Revision: call.request.Status.Revision, Key: "suggestion", Kind: "completion", Content: "host decides"}
			supervisorSend(call, reply)
			collabReceive(t, entered)
			processing := collabReceive(t, f.h.SupervisorResults())
			if processing.Status == nil || processing.Status.State != "pending" || processing.StatusResult != nil {
				t.Fatal(processing)
			}
			f.h.mu.Lock()
			retained := f.h.byID["view"].supervisorActive
			f.h.mu.Unlock()
			if retained != 1 {
				t.Fatal("policy lost its physical obligation", retained)
			}
			if f.h.Snapshot().Limits.InFlight != 0 {
				t.Fatal("policy retained native permit")
			}
			if mode == "stale" {
				f.assigned <- assignedInput("unrelated", false)
				if a := collabReceive(t, f.h.AssignedAdmissions()); !a.Admitted {
					t.Fatal(a)
				}
				// Both real peers remain eligible while the coordinator policy is held.
				for i := 0; i < 2; i++ {
					s := collabReceive(t, f.sessions)
					if s.request.WorkID != "unrelated" {
						t.Fatal(s.request)
					}
					if s.request.Participant == "a" {
						if _, err := recipeCall(t, s, "artifact", "next-supervisor", "independent current work", "", ""); err != nil {
							t.Fatal(err)
						}
					}
					close(s.finish)
				}
				next := collabReceive(t, f.calls)
				if next.native.WorkID != "unrelated" {
					t.Fatal("held policy blocked next C4 request", next.native)
				}
				supervisorSend(next, supervisorReplyFor(next, "reject"))
				collabReceive(t, f.h.SupervisorResults())
			}
			if mode == "cancel" {
				_ = f.h.Stop()
				select {
				case <-f.h.Done():
					t.Fatal("stop faked policy settlement")
				default:
				}
			}
			releasePolicy()
			collabReceive(t, f.h.WorkStatusResults())
			collabEventually(t, func() bool { return f.h.Snapshot().Supervisor.Records[0].StatusResult != nil })
			result := f.h.Snapshot().Supervisor.Records[0]
			if result.StatusResult == nil {
				t.Fatal(result)
			}
			w := f.h.Snapshot().AssignedWork[0]
			switch mode {
			case "accept":
				if result.StatusResult.Err != nil || w.Status != WorkCompleted {
					t.Fatal(result, w)
				}
			case "refuse":
				if result.StatusResult.Err != nil || w.Status != WorkPending {
					t.Fatal(result, w)
				}
			case "stale":
				if !errors.Is(result.StatusResult.Err, ErrWorkStatusStale) || w.Status != WorkPending {
					t.Fatal(result, w)
				}
			case "cancel":
				if result.StatusResult.Err == nil || w.Status != WorkCancelled {
					t.Fatal(result, w)
				}
			}
		})
	}
}

func TestConnectionSupervisorConfiguredGrowthDeniesBeforeModel(t *testing.T) {
	t.Parallel()

	for _, bound := range []string{"prompt", "aggregate-intent"} {
		t.Run(bound, func(t *testing.T) {
			t.Parallel()

			f, release, queued := connectionQueuedSupervisor(t, func(o *CollaborationOptions) {
				if bound == "aggregate-intent" {
					o.Delivery = &WorkDeliveryOptions{MaxIntentBytes: 8192}
				}
			}, func(_ *supervisorFixture, o *Options, s *SupervisorOptions) {
				if bound == "prompt" {
					s.MaxPromptBytes = 8192
				}
				inner := o.Backend
				o.Backend = backendFunc(func(ctx context.Context, r Request, e func(Event)) (Response, error) {
					out, err := inner.Run(ctx, r, e)
					if r.Participant != "coordinator" {
						out.Text = strings.Repeat("constructor configured growth ", 1000)
					}
					return out, err
				})
			})
			original := queueConnectionArtifact(t, f, queued)
			release()
			result := collabReceive(t, f.h.SupervisorResults())
			if !errors.Is(result.Err, ErrCollaborationOverflow) || len(result.Turns) != 1 || result.Turns[0].PreparedRequest != nil || result.Turns[0].Outcome.Result.TaskID == "" {
				t.Fatal(result)
			}
			select {
			case c := <-f.calls:
				t.Fatal("configured growth invoked Backend", c.request)
			default:
			}
			collabEventually(t, func() bool { return f.h.Snapshot().Delivery.IntentBytes == 0 && f.h.Snapshot().Limits.InFlight == 0 })
			rows := f.team.Ledger().Entries()
			task := result.Turns[0].Outcome.Result.TaskID
			if len(rows) != 3 || f.h.Snapshot().Limits.Accepted != 3 {
				t.Fatal("accepted no-model task lost", rows)
			}
			found := false
			for _, row := range rows {
				if row.TaskID == task {
					found = true
					if row.WorkID != "view" || row.Participant != "coordinator" || row.ReportedUSD != nil || row.EstimatedUSD != nil || len(row.Models) != 0 {
						t.Fatal("no-model task invented usage/cost", row)
					}
				}
			}
			if !found || !reflect.DeepEqual(original, f.h.Snapshot().Coordinator.Records[0].Request) {
				t.Fatal("original source or actual accounting lost")
			}
		})
	}
}
