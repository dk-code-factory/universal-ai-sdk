// Package recipe demonstrates explicit recovery using only public SDK APIs.
package recipe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

// Evidence contains observations of actual SDK execution, never synthetic rows.
type Evidence struct {
	OldCalls, FreshCalls, OldLedger, FreshLedger int
	BorrowedOpen, ContentIncluded, Confirmed     bool
}

type backend func(context.Context, agents.Request, func(agents.Event)) (agents.Response, error)

func (b backend) Run(ctx context.Context, r agents.Request, emit func(agents.Event)) (agents.Response, error) {
	return b(ctx, r, emit)
}

// Run captures an uncertain old turn, excludes its runtime, and admits one new
// instruction. Content controls persistence only; it never supplies execution.
// The caller still owns its Agents, input channels and any checkpoint store.
func Run(parent context.Context, generic, content bool) (e Evidence, err error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	policies := []agents.CheckpointPolicyRequirement{{Kind: "ownership_validator", HostID: "example.ownership", Version: "v1"}}
	var oldID string
	// This host permits only its chosen work and explicit recovery transactions.
	validate := func(ctx context.Context, tx agents.WorkTransaction, _ agents.WorkOwnershipSnapshot) error {
		if tx.Continuation != nil && tx.Continuation.WorkID == "original" && tx.Continuation.Content == "Inspect the resource again under a new instruction" {
			return ctx.Err()
		}
		if len(tx.Dispositions) == 1 && (tx.Dispositions[0].Target.WorkID == "original" || tx.Dispositions[0].Target.AgentID == oldID) && tx.Dispositions[0].Outcome == "settled" {
			return ctx.Err()
		}
		return agents.ErrWorkOwnership
	}
	input := make(chan agents.Work, 1)
	options := agents.CheckpointCollaborationOptions{CollaborationOptions: agents.CollaborationOptions{
		Work: input, WorkOwnership: &agents.WorkOwnershipOptions{Validate: validate},
	}, Journal: &agents.CheckpointJournalOptions{PolicyRequirements: policies}}
	if content {
		options.Journal.Content.Policy.Categories = []string{"work_messages"}
	}
	old, err := agents.NewCheckpointCollaboration(ctx, options)
	if err != nil {
		return e, err
	}
	defer func() { err = errors.Join(err, closeWithin(old)) }()
	entered := make(chan struct{}, 1)
	var oldCalls, freshCalls atomic.Int32
	oldTeam, oldAgent, _, err := start(ctx, old, generic, backend(func(ctx context.Context, _ agents.Request, _ func(agents.Event)) (agents.Response, error) {
		oldCalls.Add(1)
		entered <- struct{}{}
		<-ctx.Done() // Cooperative fake: actual return is required before fencing.
		return agents.Response{}, ctx.Err()
	}))
	if err != nil {
		return e, err
	}
	defer func() { err = errors.Join(err, closeWithin(oldTeam)) }()
	if err = old.Attach("worker", oldAgent); err != nil {
		return e, err
	}
	input <- agents.Work{ID: "original", Assignee: "worker", Goal: "Original private instruction"}
	admission, err := next(ctx, old.Admissions())
	if err != nil || !admission.Admitted {
		return e, errors.Join(err, admission.Err)
	}
	if _, err = next(ctx, entered); err != nil {
		return e, err
	}
	source, err := old.CaptureCheckpoint(ctx)
	if err != nil {
		return e, err
	}
	e.ContentIncluded = bytes.Contains(source.Payload(), []byte("Original private instruction"))
	oldID = old.Snapshot().Participants[0].AgentID // SDK identity, no native conversation ID.
	current := agents.CheckpointCollaborationOptions{CollaborationOptions: agents.CollaborationOptions{
		WorkOwnership: &agents.WorkOwnershipOptions{Validate: validate},
	}}
	configuration := agents.NewCheckpointRecoveryConfiguration(current, agents.SupervisorOptions{})
	var team *agents.Orchestrator
	var agent *agents.Agent
	var bind func(*agents.Collaboration) error
	fresh := backend(func(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
		freshCalls.Add(1)
		return agents.Response{Text: r.Prompt}, ctx.Err()
	})
	if generic {
		// Agent first: the bridge catalog is installed before Start, before the
		// recovery core even exists. Binding later does not install new tools.
		team, agent, bind, err = start(ctx, nil, true, fresh)
		if err != nil {
			return e, err
		}
		defer func() { err = errors.Join(err, closeWithin(team)) }()
	}
	var preparation agents.CheckpointPreparation
	// The in-memory cut has no durability receipt. A real store's exact confirmed
	// receipt may be supplied instead; this explicit choice claims no persistence.
	h, prepared, err := preparation.PrepareRecovery(ctx, agents.CheckpointPreparationRequest{
		ID: "prepare", Source: source, AllowUnconfirmed: true, Policies: policies,
	}, configuration)
	if err != nil {
		return e, err
	}
	defer func() { err = errors.Join(err, closeWithin(h)) }()
	if generic {
		err = bind(h)
	} else {
		team, agent, _, err = start(ctx, h, false, fresh)
		if err == nil {
			defer func() { err = errors.Join(err, closeWithin(team)) }()
		}
	}
	if err != nil {
		return e, err
	}
	bindings := []agents.CheckpointBinding{{Participant: "worker", SourceAgentID: oldID, Agent: agent}}
	// Host validation approves this exact cohort and its installed policy/catalog.
	approve := func(ctx context.Context, view agents.CheckpointReservationView) error {
		if len(view.Candidates) != 1 || view.Candidates[0].Agent != agent || view.Candidates[0].SourceAgentID != oldID {
			return agents.ErrWorkOwnership
		}
		return ctx.Err()
	}
	reservation, err := preparation.ReserveCandidates(ctx, agents.CheckpointReservationRequest{
		ID: "cohort", Preparation: prepared, Bindings: bindings,
		ValidateRecovery: approve, ValidateGrants: approve, ValidateProfile: approve,
	})
	if err != nil {
		return e, err
	}
	defer func() { err = errors.Join(err, reservation.Close()) }()
	if err = reservation.Wait(ctx); err != nil {
		return e, err
	}
	authority := agents.NewCheckpointRecoveryAuthority(func(context.Context, agents.CheckpointReservationView) (agents.CheckpointRecoveryExclusion, error) {
		// This process owns the only old runtime. Close cancels and joins its real
		// work. Distributed hosts need their own durable exclusion/fencing service.
		if err := closeWithin(old); err != nil {
			return agents.CheckpointRecoveryExclusion{}, err
		}
		return agents.CheckpointRecoveryExclusion{Context: ctx, Release: func() {}}, nil
	})
	request := agents.CheckpointResumeRequest{ID: "resume", Preparation: prepared, Bindings: bindings, Policies: policies, Configuration: configuration, Authority: authority}
	resumed, err := reservation.Resume(ctx, request)
	if err != nil {
		return e, err
	}
	if retry, retryErr := reservation.Resume(ctx, request); retryErr != nil || retry.RequestDigest() != resumed.RequestDigest() || freshCalls.Load() != 0 {
		return e, errors.New("resume retry changed identity or replayed work")
	}
	// The host knows old.Close joined the sole cooperative worker. Record that
	// knowledge for EACH exact fence; this does not rewrite the cut's evidence.
	for i := range h.Snapshot().WorkOwnership.Fences {
		fence := h.Snapshot().WorkOwnership.Fences[i]
		if fence.Recovery == nil {
			return e, errors.New("missing historical target")
		}
		s := h.Snapshot()
		_, err = h.ApplyWorkTransaction(ctx, agents.WorkTransaction{ID: fmt.Sprintf("dispose-%d", i), Revision: s.WorkOwnership.Revision,
			Dispositions: []agents.CheckpointDisposition{{Target: *fence.Recovery, Outcome: "settled"}},
		})
		if err != nil {
			return e, fmt.Errorf("disposition: %w", err)
		}
	}
	s := h.Snapshot()
	var slot agents.WorkOwnershipSlot
	for _, owner := range s.WorkOwnership.Owners {
		if !owner.Retired && owner.WorkID == "original" {
			slot = owner
		}
	}
	tx := agents.WorkTransaction{ID: "fresh-inspection", Revision: s.WorkOwnership.Revision, Continuation: &agents.CheckpointContinuation{
		Incarnation: s.Recovery.Incarnation, WorkID: slot.WorkID, AssignmentID: slot.AssignmentID, Participant: slot.Participant,
		Epoch: slot.Epoch, Revision: slot.Revision, Content: "Inspect the resource again under a new instruction",
	}}
	if _, err = h.ApplyWorkTransaction(ctx, tx); err != nil {
		return e, fmt.Errorf("continuation: %w", err)
	}
	if _, err = h.ApplyWorkTransaction(ctx, tx); err != nil {
		return e, fmt.Errorf("fresh retry: %w", err)
	}
	outcome, err := next(ctx, h.Outcomes())
	if err != nil || outcome.Outcome.Err != nil || outcome.Outcome.Result.TaskID == "" || !bytes.Contains([]byte(outcome.Outcome.Result.Text), []byte(tx.Continuation.Content)) || bytes.Contains([]byte(outcome.Outcome.Result.Text), []byte("Original private instruction")) {
		return e, errors.Join(err, outcome.Outcome.Err, errors.New("missing actual fresh outcome"))
	}
	if err = closeWithin(h); err != nil {
		return e, err
	}
	e.OldCalls, e.FreshCalls = int(oldCalls.Load()), int(freshCalls.Load())
	e.OldLedger, e.FreshLedger = len(oldTeam.Ledger().Entries()), len(team.Ledger().Entries())
	e.BorrowedOpen = !agent.Status().Closed && !oldAgent.Status().Closed
	e.Confirmed = prepared.Confirmed()
	return e, nil
}

func start(ctx context.Context, h *agents.Collaboration, generic bool, b agents.Backend) (*agents.Orchestrator, *agents.Agent, func(*agents.Collaboration) error, error) {
	operations := []agents.CollaborationOperation{agents.CollaborationParticipantOperation()}
	var bridge *agents.CollaborationBridge
	var tools []agents.Tool
	var err error
	if generic {
		bridge, err = agents.NewCollaborationBridge(operations...)
		if err == nil {
			tools = []agents.Tool{bridge.Tool()}
		}
	} else {
		tools, err = h.Tools("worker", operations...)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	team, err := agents.New(agents.Options{Backend: b, Agents: map[string]agents.AgentConfig{"worker": {Provider: agents.Codex, Tools: tools}}})
	if err != nil {
		return nil, nil, nil, err
	}
	a, err := team.Start(ctx, "worker") // Caller starts; no recovery factory.
	if err == nil && generic && h != nil {
		err = bridge.Bind(h, "worker", a) // Only the preinstalled bridge is bound.
	}
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeWithin(team))
	}
	return team, a, func(core *agents.Collaboration) error { return bridge.Bind(core, "worker", a) }, nil
}

func next[T any](ctx context.Context, ch <-chan T) (T, error) {
	select {
	case v, ok := <-ch:
		if !ok {
			return v, errors.New("output closed before expected observation")
		}
		return v, nil
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// Bound this executable's joins even if an implementation regresses. The SDK
// retains the actual worker; a timeout reports failure and grants no exclusion.
func closeWithin(owner interface{ Close() error }) error {
	finished := make(chan error, 1)
	go func() { finished <- owner.Close() }()
	select {
	case err := <-finished:
		return err
	case <-time.After(3 * time.Second):
		return errors.New("owner Close timed out")
	}
}
