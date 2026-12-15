package collab_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
)

// Two independent actual root slots exercise the common pair/overlap assertions.
// Graph scenarios replace this declaration explicitly; intake stays PipelineWork.
func conformancePipelineRoots(schema map[string]any) agents.PipelineGraph {
	text := agents.PipelineValueContract{Kind: agents.PipelineText, MaxBytes: 4096}
	output := text
	if schema != nil {
		output = agents.PipelineValueContract{Kind: agents.PipelineStructured, MaxBytes: 4096, Schema: schema}
	}
	g := agents.PipelineGraph{Input: text}
	for _, a := range []string{"a", "b"} {
		g.Stages = append(g.Stages, agents.PipelineStage{ID: a, Participant: a, Responsibility: "verify evidence", Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity, IncludeRoot: true, Output: text}, Output: output, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal}})
	}
	return g
}
func conformancePipelineFactory(bounded, prebound bool) conformanceFactory {
	name := "pipeline/persistent/"
	if bounded {
		name = "pipeline/bounded/"
	}
	if prebound {
		name += "prebound"
	} else {
		name += "generic"
	}
	pair := [2]string{"a", "b"}
	return conformanceFactory{Name: name, Bounded: bounded, Prebound: prebound, Pipeline: true, Pair: &pair, Operations: agents.RoomOperations, Work: func(id, focus string) agents.AssignedWork {
		return conformanceWork(id, focus, map[string]string{"a": "b", "b": "a"}[focus])
	}, New: func(ctx context.Context, s conformanceSettings) (conformancePattern, conformanceInput, error) {
		declaration := conformancePipelineRoots(s.ParticipantSchema)
		if s.PipelineGraph != nil {
			declaration = *s.PipelineGraph
		}
		graph, e := agents.CompilePipelineGraph(declaration)
		if e != nil {
			return nil, conformanceInput{}, e
		}
		work := make(chan agents.PipelineWork, 32)
		if s.NilWork {
			work = nil
		}
		control := make(chan collab.Control, 32)
		var once sync.Once
		input := conformanceInput{SendPipeline: func(ctx context.Context, p agents.PipelineWork) error {
			select {
			case work <- p:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, Seal: func() { once.Do(func() { close(work) }) }, Buffered: func() int { return len(work) }, Control: control}
		// Shared valid-work scenarios describe only fields in PipelineWork. Refuse
		// unsupported descriptors locally; malformed AssignedWork is never normalized
		// into a successful typed root or presented as an SDK rejection.
		input.Send = func(ctx context.Context, w agents.AssignedWork) error {
			if len(w.Dependencies) != 0 || len(w.Assignments) != 2 {
				return errors.New("test requires explicit typed PipelineWork, not AssignedWork topology")
			}
			aliases := map[string]bool{}
			for _, a := range w.Assignments {
				if a.Claimable || a.Supervisor || len(a.Candidates) != 0 || a.Responsibility != "verify evidence" || a.Participant != "a" && a.Participant != "b" || aliases[a.Participant] {
					return errors.New("test attempted to discard AssignedWork topology")
				}
				aliases[a.Participant] = true
			}
			return input.SendPipeline(ctx, agents.PipelineWork{ID: w.ID, Goal: w.Goal, Context: w.Context, Limits: w.Limits, Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "root value"}})
		}
		o := collab.PipelineOptions{Graph: graph, Work: work, Control: control, Collaboration: s.Common, StatusPolicy: s.PipelinePolicy}
		var p *collab.Pipeline
		if bounded {
			p, e = collab.RunPipeline(ctx, collab.RunPipelineOptions{PipelineOptions: o, MaxAdmittedWork: s.MaxAdmittedWork, MaxElapsed: s.MaxElapsed})
		} else {
			p, e = collab.NewPipeline(ctx, o)
		}
		if p == nil {
			return nil, input, e
		}
		return p, input, e
	}}
}
func conformancePipelineSubmit(t *testing.T, f *conformanceFixture, p agents.PipelineWork) agents.AssignedWorkAdmission {
	t.Helper()
	if e := f.input.SendPipeline(f.ctx, p); e != nil {
		t.Fatal(e)
	}
	return conformanceReceive(t, f.ctx, f.pattern.Admissions())
}
func conformancePipelineAdmit(t *testing.T, f *conformanceFixture, id string) {
	t.Helper()
	a := conformancePipelineSubmit(t, f, agents.PipelineWork{ID: id, Goal: "typed graph evidence", Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "root value"}})
	if !a.Admitted || a.WorkID != id || a.CollaborationID != f.pattern.ID() {
		t.Fatal(a)
	}
}
func conformancePipelineRun(t *testing.T, factory conformanceFactory) {
	cases := []struct {
		name string
		run  func(*testing.T, conformanceFactory)
	}{
		{"S02_readiness", conformanceReadiness}, {"S02_typed_graph", conformancePipelineInput},
		{"S03_identity_leases", conformanceIdentity}, {"S04_host_authority", conformanceHostAuthority},
		{"S05_delivery", conformanceDelivery}, {"S06_concurrency_one", conformanceConcurrencyOne},
		{"S07_stale_authority", conformanceStale}, {"S08_ownership_end", conformanceOwnershipEnd},
		{"S09_input_output", conformancePipelinePorts}, {"S10_finite_resources", conformancePipelineLimits},
		{"S11_partial_accounting", conformancePartial}, {"S12_terminal_races", conformanceRaces},
		{"S13_visibility_stream", conformanceVisibility}, {"S14_liveness", conformanceLiveness},
		{"S15_scoped_effect", conformanceScopedEffect},
		{"S16_replacement", conformanceReplacement},
		{"S15_W3_C4_physical", func(t *testing.T, f conformanceFactory) {
			for _, mode := range []string{"accept", "refuse", "stale", "cancel"} {
				t.Run(mode, func(t *testing.T) {
					t.Parallel()
					conformanceConnectionSupervisorPolicy(t, f, mode)
				})
			}
		}},
		{"S07_boundaries_authority", conformanceBoundaryAuthority}, {"S13_boundaries_visibility", conformanceBoundaryVisibility},
		{"S11_boundaries_supervisor", conformanceBoundarySupervisor}, {"S10_boundaries_supervisor", conformanceBoundarySupervisorBounds},
		{"S10_boundaries_lifetime", conformanceBoundaryLifetime}, {"S12_boundaries_terminal", conformanceBoundaryTerminal},
		{"S14_boundaries_liveness", conformanceBoundaryLiveness}, {"S15_boundaries_validator", conformanceBoundaryOwnership},
		{"S11_boundaries_finance", conformanceBoundaryFinance}, {"S11_boundaries_named_finance", conformanceBoundaryNamedFinance},
		{"S09_boundaries_ports", conformanceBoundaryPorts}, {"S10_boundaries_history", conformanceBoundaryHistory}, {"S13_boundaries_projections", conformanceBoundaryProjections},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.run(t, factory)
		})
	}
}
func conformancePipelineInput(t *testing.T, factory conformanceFactory) {
	for _, mode := range []string{"zero_members", "schema_mismatch"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			g := conformancePipelineRoots(nil)
			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				if mode == "schema_mismatch" {
					s.PipelineGraph = &g
					s.ParticipantSchema = map[string]any{"type": "object"}
				}
			})
			if mode == "zero_members" {
				for _, alias := range []string{"a", "b"} {
					if e := f.pattern.Detach(alias); e != nil {
						t.Fatal(e)
					}
				}
			}
			a := conformancePipelineSubmit(t, f, agents.PipelineWork{ID: "unready-typed", Goal: "verify typed readiness", Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "root"}})
			want := agents.ErrCollaborationTools
			if mode == "schema_mismatch" {
				want = agents.ErrRoomNotReady
				missing := false
				room := f.pattern.Snapshot().Room
				for _, r := range room.Missing {
					if r.Requirement == "pipeline" && r.Reason == "schema_or_shape" {
						missing = true
					}
				}
				if room.Ready || !missing {
					t.Fatal("missing exact public schema readiness diagnostic", room)
				}
			}
			if a.Admitted || !errors.Is(a.Err, want) || len(f.backend.Calls()) != 0 || len(f.teams[0].Ledger().Entries()) != 0 || len(f.pattern.Snapshot().AssignedWork) != 0 {
				t.Fatal("missing members/schema bypassed readiness", a)
			}
		})
	}
	f := conformanceNew(t, factory, nil)
	for _, v := range []agents.PipelineValue{{}, {Kind: agents.PipelineStructured, Structured: []byte(`{"text":"wrong kind"}`)}, {Kind: agents.PipelineText, Text: ""}} {
		a := conformancePipelineSubmit(t, f, agents.PipelineWork{ID: "invalid", Goal: "reject only the invalid typed root value", Input: v})
		// The public API retains this value-validation error, whose sentinel is
		// intentionally private. A missing Goal or another admission error must
		// not make a wrong-kind/empty-value negative pass.
		if a.Admitted || a.Err == nil || a.Err.Error() != "invalid pipeline value" || a.WorkID != "invalid" || a.CollaborationID != f.pattern.ID() {
			t.Fatal("wrong typed root value validation", a)
		}
	}
	if len(f.backend.Calls()) != 0 || len(f.teams[0].Ledger().Entries()) != 0 || len(f.pattern.Snapshot().AssignedWork) != 0 {
		t.Fatal("invalid root has task/status/charge")
	}
	raw := conformancePipelineRoots(nil)
	raw.Stages[0].Dependencies = []string{"cycle"}
	raw.Stages[0].Input = agents.PipelineInputTransform{Mode: agents.PipelineIdentity, Sources: []agents.PipelineTransformSource{{EdgeID: "cycle", Kind: agents.PipelineText}}, Output: raw.Input}
	raw.Stages[0].Join = conformancePipelineJoin(agents.PipelineAllSuccessful)
	raw.Stages[0].Branch.Mode = agents.PipelineBranchAll
	raw.Edges = []agents.PipelineEdge{{ID: "cycle", From: "a", To: "a", Kind: agents.PipelineText, Condition: agents.PipelineEdgeSuccess}}
	if _, e := agents.CompilePipelineGraph(raw); !errors.Is(e, agents.ErrPipelineGraph) {
		t.Fatal("cycle compiled", e)
	}
	conformancePipelineAdmit(t, f, "valid")
	turns := conformanceTurns(t, f, "valid", "a", "b")
	conformanceBoundaryComplete(t, f, "valid", turns, 2)
}
func conformancePipelinePorts(t *testing.T, factory conformanceFactory) {
	conformanceInputOutput(t, factory)
	t.Run("closed_input", func(t *testing.T) {
		t.Parallel()

		f := conformanceNew(t, factory, nil)
		f.input.Seal()
		conformanceWait(t, f.ctx, f.pattern.Done())
		if len(f.backend.Calls()) != 0 {
			t.Fatal("closed intake started native")
		}
		conformanceDrainClosed(t, "closed pipeline admissions", f.pattern.Admissions())
		conformanceDrainClosed(t, "closed pipeline outcomes", f.pattern.Outcomes())
		conformanceDrainClosed(t, "closed pipeline events", f.pattern.Events())
	})
}
func conformancePipelineLimits(t *testing.T, factory conformanceFactory) {
	conformanceConfigurationBounds(t, factory)
	for _, mode := range []string{"native_attempts", "work_deadline", "rejected_only"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			f := conformanceNew(t, factory, func(s *conformanceSettings, _ *agents.Options) {
				s.Common.WorkTimeout = time.Second
				s.Common.Limits.MaxNativeAttempts = 2
				if mode == "rejected_only" {
					s.MaxElapsed = time.Second
				}
			})
			if mode == "rejected_only" {
				a := conformancePipelineSubmit(t, f, agents.PipelineWork{ID: "invalid"})
				if a.Admitted || a.Err == nil {
					t.Fatal(a)
				}
				if factory.Bounded {
					if e := f.clock.Advance(time.Second); e != nil {
						t.Fatal(e)
					}
				} else {
					_ = f.pattern.Stop()
				}
				conformanceWait(t, f.ctx, f.pattern.Done())
				if len(f.backend.Calls()) != 0 || f.pattern.Snapshot().Limits.Accepted != 0 {
					t.Fatal("rejected root charged")
				}
				return
			}
			conformancePipelineAdmit(t, f, "limited")
			turns := conformanceTurns(t, f, "limited", "a", "b")
			if mode == "native_attempts" {
				_, e := conformancePropose(t, f, turns["a"], "more", "review")
				if e != nil {
					t.Fatal(e)
				}
				request := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorRequests())
				f.decisions <- conformanceDecision(request, "approve", "accept")
				r := conformanceDecisionResult(t, f, "approve")
				if !r.Applied || r.Err != nil {
					t.Fatal(r)
				}
				for _, a := range []string{"a", "b"} {
					conformanceNative(t, f, turns[a])
				}
			} else {
				if e := f.clock.Advance(time.Second); e != nil {
					t.Fatal(e)
				}
			}
			out := conformanceTerminal(t, f, "limited", agents.WorkCancelled)
			var limit *agents.CollaborationLimitError
			if !errors.As(out.Work.Err, &limit) || limit.WorkID != "limited" || limit.CollaborationID != f.pattern.ID() {
				t.Fatal("untyped exhaustion", out)
			}
			want := agents.CollaborationNativeAttempts
			if mode == "work_deadline" {
				want = agents.CollaborationWorkLifetime
			}
			if limit.Kind != want {
				t.Fatal(limit)
			}
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, 2)
		})
	}
}

// Pipeline's companion API rejects an absent mandatory policy at construction,
// before any handle, borrowed Agent, native admission or ledger can exist.
func conformancePipelineMissingPolicy(t *testing.T, factory conformanceFactory) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	s := conformanceSettings{Members: []string{"a", "b"}, MaxAdmittedWork: 1, MaxElapsed: time.Hour,
		Common: agents.CollaborationOptions{Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)}, AssignedWork: &agents.AssignedWorkOptions{}}}
	handle, _, err := factory.New(ctx, s)
	// Preserve any actual partial handle before assertions and always cancel
	// first. Cleanup joins with its own finite context after constructor failure.
	t.Cleanup(func() {
		cancel()
		if handle != nil {
			closed := make(chan struct{})
			go func() { _ = handle.Close(); close(closed) }()
			conformanceWait(t, conformanceCleanupContext(t), closed)
		}
	})
	conformanceError(t, err, agents.ErrWorkStatusPolicy)
	if handle != nil {
		t.Fatal("missing policy acquired a native-admitting handle")
	}
}

// These constructor-only negative/lease fixtures admit no work. Supplying a
// mandatory policy explicitly prevents its absence from masking another error.
func conformancePipelineNoStatus(_ context.Context, _ agents.PipelineWorkReport, w agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
	return agents.PipelineStatusDecision{Revision: w.Revision}, nil
}

// Stage decisions remain explicit and separate from final root status.
func conformancePipelineAcceptStage(_ context.Context, r agents.PipelineWorkReport, w agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
	d := agents.PipelineStatusDecision{Revision: w.Revision}
	if r.Stage != nil {
		state := agents.PipelineSucceeded
		if r.Stage.Outcome.Err != nil {
			state = agents.PipelineFailed
		}
		d.Stage = &agents.PipelineStageDecision{StageID: r.Stage.StageID, AssignmentID: r.Stage.AssignmentID, OutputID: r.Stage.OutputID, Epoch: r.Stage.Epoch, Accept: true, State: state}
	} else if r.Host && r.Proposal.Key == "accept" {
		d.Status = agents.WorkCompleted
	}
	return d, nil
}
func conformancePipelineJoin(mode agents.PipelineJoinMode) *agents.PipelineJoinPolicy {
	partial := agents.PipelinePartialDataInclude
	if mode == agents.PipelineAllSuccessful {
		partial = agents.PipelinePartialDataOmit
	}
	return &agents.PipelineJoinPolicy{Mode: mode, Unselected: agents.PipelineUnselectedExclude, Failure: agents.PipelineFailureWait, PartialData: partial, Empty: agents.PipelineEmptyReject, Unsatisfied: agents.PipelineCancelWork}
}

// Return the exact admission-ordered SDK companion projection for this WorkID.
// No graph/status/accounting data is synthesized from the legacy snapshot.
func conformancePipelineState(f *conformanceFixture, id string) agents.PipelineWorkSnapshot {
	for _, row := range f.pattern.Core().PipelineSnapshot() {
		if row.WorkID == id {
			return row
		}
	}
	return agents.PipelineWorkSnapshot{}
}
func conformancePipelineRecord(w agents.PipelineWorkSnapshot, stage, kind string) agents.PipelineRecord {
	for _, r := range w.Pipeline {
		if r.StageID == stage && r.Kind == kind {
			return r
		}
	}
	return agents.PipelineRecord{}
}
func conformancePipelineSealed(t *testing.T, f *conformanceFixture, id, stage string) agents.PipelineRecord {
	t.Helper()
	conformanceObserve(t, f, func(agents.CollaborationSnapshot) bool {
		return conformancePipelineRecord(conformancePipelineState(f, id), stage, "seal").ID != ""
	})
	return conformancePipelineRecord(conformancePipelineState(f, id), stage, "seal")
}

var errConformanceStageRefused = errors.New("explicit common-scenario host refusal of stage acceptance")

// This is a foreground consumer, invoked exactly where a scenario reads a policy
// result. Every automatic stage refusal is checked against the immutable report.
func conformanceStatusResult(t *testing.T, f *conformanceFixture) agents.WorkStatusResult {
	t.Helper()
	for {
		result := conformanceReceive(t, f.ctx, f.pattern.Core().WorkStatusResults())
		if !f.factory.Pipeline {
			return result
		}
		stage := false
		for _, r := range conformancePipelineState(f, result.WorkID).StageReports {
			if r.ID == result.ReportID && r.Stage != nil {
				stage = true
			}
		}
		if !stage {
			return result
		}
		if result.State != "rejected" || !errors.Is(result.Err, errConformanceStageRefused) {
			t.Fatal("automatic stage refusal lost", result)
		}
	}
}

// Ordinary assignee/supervisor/host reports retain their original assertions;
// automatic typed stage reports are additionally retained in the raw snapshot.
func conformanceOrdinaryReports(f *conformanceFixture, w agents.AssignedWorkSnapshot) []agents.WorkReport {
	stageReports := map[string]bool{}
	if f.factory.Pipeline {
		for _, r := range conformancePipelineState(f, w.WorkID).StageReports {
			stageReports[r.ID] = true
		}
	}
	var out []agents.WorkReport
	for _, r := range w.Reports {
		if !stageReports[r.ID] {
			out = append(out, r)
		}
	}
	return out
}

// Preserve the original Connection artifact path; Pipeline common cases use its
// genuine ordinary directed peer proposal with the same physical C4/W3 owners.
func conformanceSupervisorProposal(t *testing.T, f *conformanceFixture, turn conformanceTurn, key string) (any, error) {
	if f.factory.Pipeline {
		return conformancePropose(t, f, turn, key, "review exact public pipeline evidence")
	}
	content := "artifact"
	if key == "other" {
		content = "unrelated artifact"
	}
	return conformanceConnectionCall(t, f, turn, "artifact", key, content, "", "")
}

// With one native slot, the second initial stage's output policy can run while
// the supervisor is queued. A public task.queued acknowledgement holds that
// task until those actual stage reports settle; its execution view is then
// frozen before a distinct host progress update deliberately stales only Status.
func conformancePipelineSupervisorOne(t *testing.T, factory conformanceFactory) {
	f, queued, release := conformanceConnectionSupervisorSetup(t, factory, func(s *conformanceSettings, _ *agents.Options) { s.Common.WorkOwnership = nil })
	conformancePipelineAdmit(t, f, "suggestion")
	for i := 0; i < 2; i++ {
		turn := conformanceReceive(t, f.ctx, f.turns)
		if turn.call.Participant == "a" {
			v, e := conformancePropose(t, f, turn, "request", "review actual graph evidence")
			if e != nil || v.(agents.PeerToolResult).Receipt == nil {
				t.Fatal(v, e)
			}
		}
		conformanceNative(t, f, turn)
	}
	conformanceNativeSettled(t, f, "suggestion", "a", "b")
	call := conformanceConnectionSupervisorTurn(t, f, queued, release, "suggestion")
	current := conformanceState(t, f, "suggestion")
	f.proposals <- agents.WorkStatusProposal{WorkID: "suggestion", Key: "host-progress", Kind: "progress", Content: "new exact host evidence", Revision: current.Revision}
	if r := conformanceStatusResult(t, f); r.Err != nil || r.State != "unchanged" {
		t.Fatal("host progress result", r)
	}
	conformanceConnectionSupervisorReply(t, f, call, "stop", nil, "", true)
	result := conformanceReceive(t, f.ctx, f.pattern.Core().SupervisorResults())
	conformanceConnectionPrepared(t, call, result)
	if result.Status == nil || !errors.Is(result.Status.Err, agents.ErrWorkStatusStale) {
		t.Fatal("old supervisor status revision admitted", result)
	}
	if conformanceState(t, f, "suggestion").Status != agents.WorkPending {
		t.Fatal("discussion stop acquired status authority")
	}
	conformanceAccept(t, f, "suggestion")
	conformanceTerminal(t, f, "suggestion", agents.WorkCompleted)
	f.input.Seal()
	conformanceWait(t, f.ctx, f.pattern.Done())
	conformanceLedger(t, f, 3)
	summary := f.teams[0].Ledger().SummaryFor(agents.SpendingFilter{RunID: f.teams[0].RunID(), Agent: "supervisor"})
	if summary.Tasks != 1 || summary.ReportedUSD == nil || *summary.ReportedUSD != .5 {
		t.Fatal("separate actual supervisor accounting", summary)
	}
}
