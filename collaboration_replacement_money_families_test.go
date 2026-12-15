package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// These run the complete retained spending-family assertions. Their added H1
// checkpoint changes an idle participant in the exact same configured-name/run
// owner while the family's accepted tasks remain with their original instances.
// Task-specific transfer phases are additionally covered by the live H1 tests.
func TestReplacementSpendingFamilies(t *testing.T) {
	t.Parallel()

	for _, family := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"ConcurrentRunAndNamedReservations", TestSpendingConcurrentRunAndNamedReservations},
		{"JointScopeRollbackAndStableName", TestSpendingJointScopeRollbackAndStableName},
		{"SettlesBeforeReleasedPermitsAndSlowRecord", TestSpendingSettlesBeforeReleasedPermitsAndSlowRecord},
		{"UnknownPoliciesPreservePartialValues", TestSpendingUnknownPoliciesPreservePartialValues},
		{"EstimatedAndReportedValuesAreIndependent", TestSpendingEstimatedAndReportedValuesAreIndependent},
		{"CancellationBeforeAndAfterModelWork", TestSpendingCancellationBeforeAndAfterModelWork},
		{"BackendAndSchemaFailuresStillSettle", TestSpendingBackendAndSchemaFailuresStillSettle},
		{"PersistenceFailureAndRunFiltering", TestSpendingPersistenceFailureAndRunFiltering},
		{"BoundaryPrecisionOvershootAndConfiguration", TestSpendingBoundaryPrecisionOvershootAndConfiguration},
		{"AdmissionCancelCloseAndGrantRace", TestSpendingAdmissionCancelCloseAndGrantRace},
		{"ContentRejectionQueueAndAcceptedDenial", TestSpendingContentRejectionQueueAndAcceptedDenial},
		{"CumulativeOwnershipAndNoCallBaseline", TestSpendingCumulativeOwnershipAndNoCallBaseline},
		{"NoLimitsPreservesUnknownAccountingAndQueryIsPure", TestSpendingNoLimitsPreservesUnknownAccountingAndQueryIsPure},
		{"EligibilityInCallbackAndSlowTerminalPublication", TestSpendingEligibilityInCallbackAndSlowTerminalPublication},
		{"ReportedCumulativeResetRemainsUnknown", TestSpendingReportedCumulativeResetRemainsUnknown},
		{"LargeActualSumsCannotOverflowAdmission", TestSpendingLargeActualSumsCannotOverflowAdmission},
	} {
		t.Run(family.name, func(t *testing.T) {
			// The family test calls Parallel after registering its spending overlay.
			replacementMoneyRunFamily(t, family.run)
		})
	}
}

type replacementMoneyOwner struct {
	bridge            *CollaborationBridge
	h                 *Collaboration
	ctx               context.Context
	name              string
	mu                sync.Mutex
	done              bool
	applied           bool
	err               error
	validationError   error
	source, candidate *Agent
}

var replacementMoneyOwners sync.Map

type replacementMoneyCoverage struct {
	mu     sync.Mutex
	owners []*replacementMoneyOwner
}

var replacementMoneyFamilies sync.Map
var errReplacementMoneyOwner = errors.New("replacement money checkpoint missing registered owner")

// Register the actual family invocation, so wrapper names and nested scenarios
// cannot silently switch off the overlay. Cleanup proves every adopted owner ran H1.
func replacementMoneyRunFamily(t *testing.T, run func(*testing.T)) {
	coverage := &replacementMoneyCoverage{}
	replacementMoneyFamilies.Store(t.Name(), coverage)
	t.Cleanup(func() {
		replacementMoneyFamilies.Delete(t.Name())
		coverage.mu.Lock()
		defer coverage.mu.Unlock()
		if t.Failed() {
			return
		}
		if len(coverage.owners) == 0 {
			t.Error("replacement family adopted no financial owner")
			return
		}
		for _, owner := range coverage.owners {
			owner.mu.Lock()
			applied, err := owner.applied, owner.err
			owner.mu.Unlock()
			if !applied || err != nil {
				t.Errorf("financial owner did not complete H1: applied=%v err=%v", applied, err)
			}
		}
		t.Logf("actual H1 financial-owner checkpoints: %d", len(coverage.owners))
	})
	run(t)
}
func replacementMoneyCoverageFor(t *testing.T) *replacementMoneyCoverage {
	for name := t.Name(); ; {
		if entry, ok := replacementMoneyFamilies.Load(name); ok {
			return entry.(*replacementMoneyCoverage)
		}
		at := strings.LastIndexByte(name, '/')
		if at < 0 {
			return nil
		}
		name = name[:at]
	}
}
func replacementMoneyTrack(t *testing.T, owner *replacementMoneyOwner) {
	if coverage := replacementMoneyCoverageFor(t); coverage != nil {
		coverage.mu.Lock()
		coverage.owners = append(coverage.owners, owner)
		coverage.mu.Unlock()
	}
}
func spendingFamilyTeam(t *testing.T, options Options) (*Orchestrator, context.Context) {
	t.Helper()
	if replacementMoneyCoverageFor(t) == nil {
		return workloadTeam(t, options)
	}
	h, err := NewCollaboration(context.Background(), CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	tools, err := h.Tools("budget", RoomOperations()...)
	if err != nil {
		t.Fatal(err)
	}
	configs := map[string]AgentConfig{}
	var names []string
	for name, config := range options.Agents {
		config.Tools = append(append([]Tool(nil), config.Tools...), tools...)
		configs[name] = config
		names = append(names, name)
	}
	sort.Strings(names)
	options.Agents = configs
	team, ctx := workloadTeam(t, options)
	owner := &replacementMoneyOwner{h: h, ctx: ctx, name: names[0]}
	replacementMoneyOwners.Store(team, owner)
	replacementMoneyTrack(t, owner)
	t.Cleanup(func() { _ = h.Close(); replacementMoneyOwners.Delete(team) })
	return team, ctx
}
func replacementMoneyCheckpoint(t *testing.T, team *Orchestrator) {
	t.Helper()
	if err := replacementMoneyCheckpointResult(t, team); err != nil {
		t.Fatal(err)
	}
}

// Errors return to the owning test goroutine; this helper never calls FailNow.
func replacementMoneyCheckpointResult(t *testing.T, team *Orchestrator) (err error) {
	entry, ok := replacementMoneyOwners.Load(team)
	if !ok {
		if replacementMoneyCoverageFor(t) != nil {
			return errReplacementMoneyOwner
		}
		return nil // Ordinary spending tests deliberately have no H1 overlay.
	}
	owner := entry.(*replacementMoneyOwner)
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.done {
		return owner.err
	}
	owner.done = true
	defer func() { owner.err = err }()
	before, err := team.SpendingEligibility(owner.name)
	if err != nil {
		return err
	}
	owner.source, err = team.Start(owner.ctx, owner.name)
	if err != nil {
		return err
	}
	owner.candidate, err = team.Start(owner.ctx, owner.name)
	if err != nil {
		return err
	}
	if owner.bridge != nil {
		if err = owner.bridge.Bind(owner.h, "budget", owner.source); err != nil {
			return err
		}
		if err = owner.bridge.Bind(owner.h, "budget", owner.candidate); err != nil {
			return err
		}
	}
	if err = owner.h.Attach("budget", owner.source); err != nil {
		return err
	}
	if err = owner.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return owner.candidate, nil }, Validate: func(_ context.Context, c ReplacementCandidate) error {
		_ = team.Status()
		_ = owner.h.Snapshot()
		if c.Agent != owner.candidate {
			return ErrReplacement
		}
		return owner.validationError
	}}); err != nil {
		return err
	}
	req, err := owner.h.ReplacementView("budget")
	if err != nil {
		return err
	}
	req.ID, req.Profile, req.Reason = "money-owner", "same-configured-name", "retain original shared financial owner"
	rec, err := owner.h.RequestReplacement(context.Background(), req)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var q CoordinatorRequest
	select {
	case q = <-owner.h.CoordinatorRequests():
	case <-ctx.Done():
		return fmt.Errorf("money owner approval: %w", ctx.Err())
	}
	if q.Replacement == nil || q.Replacement.Digest != rec.Preparation.Digest {
		return fmt.Errorf("money owner approval differs: %+v", q)
	}
	owner.h.coordinatorDecision(CoordinatorDecision{ID: "decision-" + q.Proposal.ProposalID, RequestID: q.ID, ProposalID: q.Proposal.ProposalID, Kind: "replace", Revision: q.Revision})
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		for _, done := range owner.h.ReplacementSnapshot() {
			if done.Preparation.Request.ID != req.ID || (!done.Applied && done.Err == nil) {
				continue
			}
			if !done.Applied {
				return fmt.Errorf("money owner replacement rejected: %w", done.Err)
			}
			after, err := team.SpendingEligibility(owner.name)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(before, after) {
				return fmt.Errorf("H1 changed shared financial authority: before=%+v after=%+v", before, after)
			}
			if len(owner.source.Results()) != 0 || len(owner.candidate.Results()) != 0 || owner.source.c.team != team || owner.candidate.c.team != team || owner.source.c.name != owner.candidate.c.name {
				return errors.New("replacement invented native charge or financial domain")
			}
			owner.applied = true
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("money owner replacement: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestReplacementSupervisorSpendingFamilies(t *testing.T) {
	t.Parallel()

	for _, family := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"ConcurrentParticipantsAndSupervisor", TestCollaborationSpendingConcurrentParticipantsAndSupervisor},
		{"SupervisorValuationsAndUnknowns", TestCollaborationSpendingSupervisorValuationsAndUnknowns},
		{"SupervisorLedgerRecoveryAndFailure", TestCollaborationSpendingSupervisorLedgerRecoveryAndFailure},
		{"SupervisorCancelledAfterReservation", TestCollaborationSpendingSupervisorCancelledAfterReservation},
		{"UnlimitedQueryLifecycle", TestCollaborationSpendingUnlimitedQueryLifecycle},
	} {
		t.Run(family.name, func(t *testing.T) {
			// The family test calls Parallel after registering its spending overlay.
			replacementMoneyRunFamily(t, family.run)
		})
	}
}
func replacementAdoptMoneyDomain(t *testing.T, team *Orchestrator, ctx context.Context, name string, bridge *CollaborationBridge) *replacementMoneyOwner {
	t.Helper()
	h, err := NewCollaboration(context.Background(), CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	owner := &replacementMoneyOwner{h: h, ctx: ctx, name: name, bridge: bridge}
	replacementMoneyOwners.Store(team, owner)
	replacementMoneyTrack(t, owner)
	t.Cleanup(func() { _ = h.Close(); replacementMoneyOwners.Delete(team) })
	return owner
}
func spendingSupervisorFixture(t *testing.T, concurrency int, options SupervisorOptions, adjust func(*CollaborationOptions), extras ...func(*supervisorFixture, *Options, *SupervisorOptions)) *supervisorFixture {
	t.Helper()
	f := newSupervisorFixture(t, concurrency, options, adjust, extras...)
	if replacementMoneyCoverageFor(t) != nil {
		bridge := &CollaborationBridge{catalog: f.supervisor.c.collaborationTools.catalog}
		replacementAdoptMoneyDomain(t, f.team, f.supervisor.c.ctx, "supervisor", bridge)
	}
	return f
}
func spendingExecutionFixture(t *testing.T, backend Backend, adjust func(*CollaborationOptions, *Options), prebound bool) *executionLimitFixture {
	t.Helper()
	f := newExecutionLimitFixture(t, backend, adjust, prebound)
	if replacementMoneyCoverageFor(t) != nil {
		replacementAdoptMoneyDomain(t, f.team, f.agent.c.ctx, "worker", f.bridge)
	}
	return f
}
