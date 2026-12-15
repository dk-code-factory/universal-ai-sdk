package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPipelineRuntimeCallbackClockActualReturnAndOnce(t *testing.T) {
	t.Parallel()

	graph := pipelineLinearFixture(false)
	entered, observedCancel, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var calls atomic.Int32
	graph.Stages[0].Input.Mode = PipelineTransform
	graph.Stages[0].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		calls.Add(1)
		close(entered)
		<-ctx.Done()
		close(observedCancel)
		<-release
		return *in.Root, nil
	}
	graph.Limits.CallbackTimeout = time.Second
	clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
	f, input := pipelineFixture(t, graph, true, pipelinePolicy, func(o *collaborationOptions) {
		o.Limits = &CollaborationLimits{Clock: clock}
		o.Pipeline.MaxAdmittedWork = 1
		o.Pipeline.MaxElapsed = 4 * time.Second
	})
	pipelineSubmit(t, f, input, "callback")
	collabDone(t, entered)
	before := f.h.Snapshot()
	if err := f.h.Detach("a"); !errors.Is(err, ErrAgentBusy) {
		t.Fatal("callback lost borrowed lease", err)
	}
	if len(f.h.Snapshot().Participants) != len(before.Participants) {
		t.Fatal("busy detach mutated membership")
	}
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	collabDone(t, observedCancel)
	select {
	case <-f.h.Done():
		t.Fatal("timed out callback reservation released before actual return")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	o := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if o.Work.Status != WorkCancelled || calls.Load() != 1 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("callback replay/native escape", o, calls.Load())
	}
	for _, r := range pipelineRecords(t, f, o.Work.WorkID) {
		if r.Kind == "transform" && (r.State != "rejected" || !errors.Is(r.Err, context.DeadlineExceeded)) {
			t.Fatal(r)
		}
	}
}
func TestPipelineRuntimeCallbackStaleGrantAndCopy(t *testing.T) {
	t.Parallel()

	graph := pipelineLinearFixture(false)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	graph.Stages[1].Input.Mode = PipelineTransform
	graph.Stages[1].Input.Apply = func(ctx context.Context, in PipelineTransformInput) (PipelineValue, error) {
		// Mutating the callback snapshot cannot alter immutable source history.
		in.Dependencies[0].Outcome.Result.Text = "callback local mutation"
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return PipelineValue{}, ctx.Err()
		}
		return PipelineValue{Kind: PipelineText, Text: "candidate"}, nil
	}
	f, input := pipelineFixture(t, graph, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "stale")
	close(input)
	source := collabReceive(t, f.sessions)
	close(source.finish)
	collabDone(t, entered)
	if err := f.h.SetToolGrants("a", "work"); err != nil {
		t.Fatal(err)
	}
	once.Do(func() { close(release) })
	o := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if o.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 {
		t.Fatal(o)
	}
	for _, r := range pipelineRecords(t, f, o.Work.WorkID) {
		if r.Kind == "seal" && r.Dependency.Outcome.Result.Text != "completed" {
			t.Fatal("callback rewrote source", r)
		}
		if r.StageID == "target" && r.Kind == "transform" && r.State != "rejected" {
			t.Fatal("stale graph approved", r)
		}
	}
}
func TestPipelineRuntimeTransformBoundaryFailures(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"kind", "empty", "bytes", "utf8", "error", "prompt"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			graph := pipelineLinearFixture(false)
			graph.Stages[1].Input.Mode = PipelineTransform
			graph.Stages[1].Input.Apply = func(context.Context, PipelineTransformInput) (PipelineValue, error) {
				switch mode {
				case "kind":
					return PipelineValue{Kind: PipelineStructured, Structured: json.RawMessage(`{}`)}, nil
				case "empty":
					return PipelineValue{Kind: PipelineText}, nil
				case "bytes":
					return PipelineValue{Kind: PipelineText, Text: strings.Repeat("x", 257)}, nil
				case "utf8":
					return PipelineValue{Kind: PipelineText, Text: string([]byte{255})}, nil
				case "error":
					return PipelineValue{}, errors.New("transform refused")
				default:
					return PipelineValue{Kind: PipelineText, Text: strings.Repeat("<", 200)}, nil
				}
			}
			f, input := pipelineFixture(t, graph, true, pipelinePolicy, func(o *collaborationOptions) {
				if mode == "prompt" {
					o.Delivery = &WorkDeliveryOptions{MaxIntentBytes: 700}
				}
			})
			pipelineSubmit(t, f, input, "bad-transform")
			close(input)
			source := collabReceive(t, f.sessions)
			close(source.finish)
			o := collabReceive(t, f.h.AssignedOutcomes())
			collabDone(t, f.h.Done())
			if o.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 {
				t.Fatal("bad transform authorized target", o)
			}
		})
	}
}
func TestPipelineRuntimeNilRejectedAbsoluteClock(t *testing.T) {
	t.Parallel()

	for _, rejected := range []bool{false, true} {
		t.Run(strings.Repeat("rejected", map[bool]int{true: 1, false: 0}[rejected]), func(t *testing.T) {
			t.Parallel()

			clock, _ := NewManualCollaborationClock(time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC))
			f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, func(o *collaborationOptions) {
				o.Limits = &CollaborationLimits{Clock: clock}
				o.Pipeline.MaxAdmittedWork = 1
				o.Pipeline.MaxElapsed = time.Second
				if !rejected {
					o.Pipeline.Work = nil
				}
			})
			if rejected {
				input <- PipelineWork{ID: "rejected", Input: PipelineValue{Kind: PipelineText}}
				if r := collabReceive(t, f.h.AssignedAdmissions()); r.Admitted {
					t.Fatal(r)
				}
			}
			original := f.h.Snapshot().Room.Deadline
			if err := clock.Advance(time.Second); err != nil {
				t.Fatal(err)
			}
			collabDone(t, f.h.Done())
			if !errors.Is(f.h.Err(), context.DeadlineExceeded) || !f.h.Snapshot().Room.Deadline.Equal(original) || f.h.Snapshot().Room.AcceptedWork != 0 || len(f.team.Ledger().Entries()) != 0 {
				t.Fatal(f.h.Snapshot())
			}
		})
	}
}
func TestPipelineRuntimeW5AttemptsAndExplicitPolicyRevision(t *testing.T) {
	t.Parallel()

	t.Run("attempts", func(t *testing.T) {
		t.Parallel()

		f, input := pipelineFixture(t, pipelineLinearFixture(false), true, pipelinePolicy, func(o *collaborationOptions) { o.Limits = &CollaborationLimits{MaxNativeAttempts: 1} })
		pipelineSubmit(t, f, input, "attempts")
		close(input)
		a := collabReceive(t, f.sessions)
		close(a.finish)
		o := collabReceive(t, f.h.AssignedOutcomes())
		collabDone(t, f.h.Done())
		if o.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 || !errors.Is(o.Work.Err, ErrCollaborationLimit) {
			t.Fatal(o)
		}
	})
	t.Run("policy_revision", func(t *testing.T) {
		t.Parallel()

		var accept atomic.Bool
		policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
			if !accept.Load() {
				return PipelineStatusDecision{Revision: s.Revision}, nil
			}
			return pipelinePolicy(ctx, r, s)
		}
		f, input := pipelineFixture(t, pipelineLinearFixture(false), true, policy, nil)
		pipelineSubmit(t, f, input, "revision")
		close(input)
		a := collabReceive(t, f.sessions)
		close(a.finish)
		collabReceive(t, f.h.WorkStatusResults())
		s := pipelineWorkSnapshot(t, f)
		var output string
		for _, r := range s.Pipeline {
			if r.Kind == "output" {
				output = r.ID
			}
		}
		accept.Store(true)
		if _, err := f.h.ProposePipelineStage(PipelineStageProposal{WorkID: s.WorkID, OutputID: output, Revision: s.Revision, Key: "host-retry"}); err != nil {
			t.Fatal(err)
		}
		b := collabReceive(t, f.sessions)
		close(b.finish)
		collabReceive(t, f.h.AssignedOutcomes())
		collabDone(t, f.h.Done())
		if len(f.team.Ledger().Entries()) != 2 {
			t.Fatal("policy revision replayed native task")
		}
	})
}

func TestPipelineRuntimeBranchSelectionOnceAndUnusedHistory(t *testing.T) {
	t.Parallel()

	graph := pipelineLinearFixture(false)
	unused := graph.Stages[1]
	unused.ID = "unused"
	unused.Participant = "supervisor"
	unused.Dependencies = []string{"unused"}
	unused.Input.Sources = []PipelineTransformSource{{EdgeID: "unused", Kind: PipelineText}}
	join := *unused.Join
	join.Unsatisfied = PipelineCancelStage
	unused.Join = &join
	graph.Stages = append(graph.Stages, unused)
	graph.Edges = append(graph.Edges, PipelineEdge{ID: "unused", From: "source", To: "unused", Kind: PipelineText, Condition: PipelineEdgeSuccess})
	var calls atomic.Int32
	graph.Stages[0].Branch = PipelineBranchPolicy{Mode: PipelineBranchSelect, MaxSelected: 1, Empty: PipelineEmptyReject, OnError: PipelineCancelWork, Select: func(_ context.Context, in PipelineBranchInput) ([]string, error) {
		calls.Add(1)
		in.Source.Outcome.Result.Text = "local change"
		return []string{"data"}, nil
	}}
	f, input := pipelineFixture(t, graph, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "selected")
	close(input)
	a := collabReceive(t, f.sessions)
	close(a.finish)
	b := collabReceive(t, f.sessions)
	if b.request.Participant != "b" {
		t.Fatal("wrong selected stage", b.request)
	}
	close(b.finish)
	o := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if calls.Load() != 1 || len(f.team.Ledger().Entries()) != 2 {
		t.Fatal("selection replayed or unused stage ran")
	}
	found := false
	for _, r := range pipelineRecords(t, f, o.Work.WorkID) {
		if r.StageID == "unused" && r.Kind == "skipped" {
			found = true
			if r.Dependency.TaskID != "" || r.Dependency.Outcome != nil {
				t.Fatal("fabricated skipped native task", r)
			}
		}
		if r.StageID == "source" && r.Kind == "seal" && r.Dependency.Outcome.Result.Text != "completed" {
			t.Fatal("selector mutated history", r)
		}
	}
	if !found {
		t.Fatal("missing unused branch recovery")
	}
}
func TestPipelineRuntimeExactSameAliasInboxFallback(t *testing.T) {
	t.Parallel()

	graph := pipelineLinearFixture(true)
	graph.Edges = nil
	first := graph.Stages[0]
	first.Branch = PipelineBranchPolicy{Mode: PipelineBranchTerminal}
	second := first
	second.ID = "second"
	second.Responsibility = "distinct second slot"
	graph.Stages = []PipelineStage{first, second}
	f, input := pipelineFixture(t, graph, true, pipelinePolicy, nil)
	pipelineSubmit(t, f, input, "slots")
	close(input)
	acceptReport := func(result WorkStatusResult, key string) {
		t.Helper()
		if errors.Is(result.Err, ErrWorkStatusStale) {
			// Starting the queued same-Agent turn can invalidate W1's full
			// policy readset. The host explicitly revises that exact output;
			// the SDK must not silently replay policy or native execution.
			snapshot := pipelineWorkSnapshot(t, f)
			var outputID string
			for _, report := range snapshot.StageReports {
				if report.ID == result.ReportID && report.Stage != nil {
					outputID = report.Stage.OutputID
				}
			}
			if outputID == "" {
				t.Fatal("stale policy did not retain exact output", result)
			}
			if _, err := f.h.ProposePipelineStage(PipelineStageProposal{WorkID: snapshot.WorkID, OutputID: outputID, Revision: snapshot.Revision, Key: key}); err != nil {
				t.Fatal(err)
			}
			result = collabReceive(t, f.h.WorkStatusResults())
		}
		if result.Err != nil || result.State != "committed" || result.Stage == nil {
			t.Fatal("exact stage policy was not accepted", result)
		}
	}
	a := collabReceive(t, f.sessions)
	_, err := assignedTool(t, a, "peer", map[string]any{"action": "propose", "key": "ambiguous", "content": "x", "recipients": []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	ambiguous := collabReceive(t, f.h.CoordinatorRequests())
	d := coordinatorDecisionFor(ambiguous, "ambiguous", "accept")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	f.h.coordinatorDecision(d)
	if r := coordinatorResultFor(t, f.h, "ambiguous"); r.Applied {
		t.Fatal("same alias inferred a slot")
	}
	d = coordinatorDecisionFor(ambiguous, "reject-ambiguous", "reject")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	f.h.coordinatorDecision(d)
	coordinatorResultFor(t, f.h, "reject-ambiguous")
	_, err = assignedTool(t, a, "peer", map[string]any{"action": "propose", "key": "target", "content": "exact second slot", "recipients": []string{"a"}, "targetStage": "second"})
	if err != nil {
		t.Fatal(err)
	}
	request := collabReceive(t, f.h.CoordinatorRequests())
	projection := pipelineWorkSnapshot(t, f)
	if len(projection.RouteTargets) != 2 || projection.RouteTargets[0].ProposalID != ambiguous.Proposal.ProposalID || projection.RouteTargets[0].StageID != "" || projection.RouteTargets[1].ProposalID != request.Proposal.ProposalID || projection.RouteTargets[1].StageID != "second" {
		t.Fatal("exact repeated-alias target projection lost", projection.RouteTargets)
	}
	projection.RouteTargets[1].StageID = "source"
	if pipelineWorkSnapshot(t, f).RouteTargets[1].StageID != "second" {
		t.Fatal("target projection aliases route authority")
	}
	d = coordinatorDecisionFor(request, "target", "accept")
	d.Revision = f.h.Snapshot().Coordinator.Revision
	f.h.coordinatorDecision(d)
	if r := coordinatorResultFor(t, f.h, "target"); !r.Applied {
		t.Fatal(r)
	}
	// The current source task shares WorkID and alias with the queued target, but
	// must not become that target's physical tool-delivery boundary.
	collabEventually(t, func() bool {
		for _, r := range f.h.Snapshot().Peers.Routes {
			for _, delivery := range r.Deliveries {
				if delivery.Content == "exact second slot" {
					return delivery.State == "dispatching"
				}
			}
		}
		return false
	})
	inbox, err := assignedTool(t, a, "peer", map[string]any{"action": "receive"})
	if err != nil || len(inbox.(PeerToolResult).Deliveries) != 0 {
		t.Fatal("cross-slot inbox theft", inbox, err)
	}
	close(a.finish)
	b := collabReceive(t, f.sessions)
	acceptReport(collabReceive(t, f.h.WorkStatusResults()), "first-slot-revision")
	close(b.finish)
	fallback := collabReceive(t, f.sessions)
	var payload PeerDelivery
	if err := json.Unmarshal([]byte(fallback.request.Prompt), &payload); err != nil || payload.AssignmentID == "" || payload.AssignmentID == pipelineWorkSnapshot(t, f).Assignments[0].AssignmentID {
		t.Fatal(payload, err)
	}
	acceptReport(collabReceive(t, f.h.WorkStatusResults()), "second-slot-revision")
	close(fallback.finish)
	o := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if o.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 3 {
		t.Fatal("wrong physical claim count", o)
	}
}

func TestPipelineRuntimeAllSettledLabeledPartialAndUnknownCost(t *testing.T) {
	t.Parallel()

	for _, state := range []PipelineDependencyState{PipelineFailed, PipelineCancelled} {
		for _, omit := range []bool{false, true} {
			t.Run(string(state)+"/"+map[bool]string{false: "include", true: "omit"}[omit], func(t *testing.T) {
				t.Parallel()

				graph := pipelineFanInFixture(PipelineAllSettled)
				if omit {
					graph.Stages[0].Join.PartialData = PipelinePartialDataOmit
				}
				received := make(chan PipelineTransformInput, 1)
				graph.Stages[0].Input.Apply = func(_ context.Context, in PipelineTransformInput) (PipelineValue, error) {
					received <- in
					return PipelineValue{Kind: PipelineText, Text: "handled labeled errors"}, nil
				}
				sessions := make(chan collaborationToolSession, 8)
				base := toolSessionBackend(sessions)
				rawErr := error(errors.New("native failed after partial data"))
				if state == PipelineCancelled {
					rawErr = context.Canceled
				}
				backend := backendFunc(func(ctx context.Context, r Request, e func(Event)) (Response, error) {
					response, err := base.Run(ctx, r, e)
					if r.Participant == "b" {
						response.Text = "partial genuine text"
						response.Accounting = nil
						return response, rawErr
					}
					return response, err
				})
				nativeOutcome := make(chan Outcome, 1)
				policy := func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
					d, e := pipelinePolicy(ctx, r, s)
					if r.Stage != nil && r.Stage.Outcome.Err != nil {
						d.Stage.State = state
						if r.Stage.StageID == "right" {
							nativeOutcome <- r.Stage.Outcome
						}
					}
					return d, e
				}
				f, input := pipelineFixture(t, graph, true, policy, nil, backend)
				pipelineSubmit(t, f, input, "settled-failure")
				close(input)
				roots := map[string]collaborationToolSession{}
				for range 2 {
					s := collabReceive(t, sessions)
					roots[s.request.Participant] = s
				}
				if state == PipelineCancelled {
					// Cancel the exact real source execution child, keeping the root
					// and its host policy alive to accept a labelled cancellation.
					f.h.mu.Lock()
					w := f.h.byID["settled-failure"]
					w.assigned.assignments[f.h.pipelineStageIndex("right")].pipelineCancel()
					f.h.mu.Unlock()
					collabDone(t, roots["b"].ctx.Done())
				} else {
					close(roots["b"].finish)
				}
				pipelineWaitAccepted(t, f, "right")
				actual := collabReceive(t, nativeOutcome)
				if !errors.Is(actual.Err, rawErr) || actual.Result.Text != "partial genuine text" {
					t.Fatal("actual native cancellation/partial result missing", actual)
				}
				close(roots["a"].finish)
				pipelineWaitAccepted(t, f, "left")
				deps := collabReceive(t, received).Dependencies
				if len(deps) != 2 || deps[0].StageID != "right" || deps[0].State != state || !deps[0].HostAccepted || !deps[0].PhysicallySettled || deps[1].StageID != "left" || deps[1].State != PipelineSucceeded || !deps[1].HostAccepted || !deps[1].PhysicallySettled {
					t.Fatal(deps)
				}
				if omit {
					if deps[0].Outcome != nil {
						t.Fatal("partial data omission ignored")
					}
				} else if deps[0].Outcome == nil || deps[0].Outcome.Err != actual.Err || deps[0].Outcome.Result.Text != "partial genuine text" {
					t.Fatal(deps[0])
				}
				join := collabReceive(t, sessions)
				close(join.finish)
				o := collabReceive(t, f.h.AssignedOutcomes())
				collabDone(t, f.h.Done())
				if o.Work.Status != WorkCompleted || len(f.team.Ledger().Entries()) != 3 {
					t.Fatal(o)
				}
				// The workload ledger keeps the unknown failed native row; the graph adds no
				// synthetic successful valuation or charge for callback/evidence records.
				retained := false
				for _, record := range pipelineRecords(t, f, o.Work.WorkID) {
					if record.StageID == "right" && record.Kind == "seal" {
						retained = record.Dependency != nil && record.Dependency.State == state && record.Dependency.HostAccepted && record.Dependency.PhysicallySettled && record.Dependency.Outcome != nil && record.Dependency.Outcome.Err == actual.Err && record.Dependency.Outcome.Result.Text == "partial genuine text"
					}
				}
				if !retained {
					t.Fatal("genuine labelled partial outcome not retained", pipelineRecords(t, f, o.Work.WorkID))
				}
				found := false
				for _, cost := range f.team.Ledger().Entries() {
					if cost.TaskID == roots["b"].request.TaskID {
						found = true
						if cost.ReportedUSD != nil || cost.EstimatedUSD != nil {
							t.Fatal("unknown accounting became known", cost)
						}
					}
				}
				if !found {
					t.Fatal("missing actual failed native cost row")
				}
			})
		}
	}
}

func TestPipelineRuntimeGoalIncludedAndTargetPromptOverflow(t *testing.T) {
	t.Parallel()

	g := pipelineLinearFixture(false)
	g.Stages[1].Responsibility = strings.Repeat("r", 500)
	f, input := pipelineFixture(t, g, true, pipelinePolicy, func(o *collaborationOptions) { o.Delivery = &WorkDeliveryOptions{MaxIntentBytes: 1024} })
	goal := strings.Repeat("<", 100)
	input <- PipelineWork{ID: "goal-bounds", Goal: goal, Input: PipelineValue{Kind: PipelineText, Text: "root"}}
	if receipt := collabReceive(t, f.h.AssignedAdmissions()); !receipt.Admitted {
		t.Fatal(receipt)
	}
	close(input)
	source := collabReceive(t, f.sessions)
	var prompt struct{ Goal string }
	if err := json.Unmarshal([]byte(source.request.Prompt), &prompt); err != nil || prompt.Goal != goal || len(source.request.Prompt) > 1024 {
		t.Fatal(prompt, err)
	}
	close(source.finish)
	out := collabReceive(t, f.h.AssignedOutcomes())
	collabDone(t, f.h.Done())
	if out.Work.Status != WorkCancelled || len(f.team.Ledger().Entries()) != 1 || out.Work.Assignments[1].TaskID != "" {
		t.Fatal("goal bound submitted target", out)
	}
	for _, row := range f.h.Snapshot().Delivery.Work[0].Announcements {
		if row.AssignmentID == out.Work.Assignments[1].AssignmentID {
			t.Fatal("oversized target intent created", row)
		}
	}
}
