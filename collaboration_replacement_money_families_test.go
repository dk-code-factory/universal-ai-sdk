package agents

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
)

// These run the complete retained spending-family assertions. Their added H1
// checkpoint changes an idle participant in the exact same configured-name/run
// owner while the family's accepted tasks remain with their original instances.
// Task-specific transfer phases are additionally covered by the live H1 tests.
func TestReplacementSpendingFamilies(t *testing.T) {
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
		t.Run(family.name, family.run)
	}
}

type replacementMoneyOwner struct {
	bridge            *CollaborationBridge
	h                 *Collaboration
	ctx               context.Context
	name              string
	mu                sync.Mutex
	done              bool
	source, candidate *Agent
}

var replacementMoneyOwners sync.Map

func replacementMoneyVariant(t *testing.T) bool {
	return strings.HasPrefix(t.Name(), "TestReplacementSpendingFamilies/")
}
func spendingFamilyTeam(t *testing.T, options Options) (*Orchestrator, context.Context) {
	t.Helper()
	if !replacementMoneyVariant(t) {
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
	t.Cleanup(func() { _ = h.Close(); replacementMoneyOwners.Delete(team) })
	return team, ctx
}
func replacementMoneyCheckpoint(t *testing.T, team *Orchestrator) {
	t.Helper()
	entry, ok := replacementMoneyOwners.Load(team)
	if !ok {
		return
	}
	owner := entry.(*replacementMoneyOwner)
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.done {
		return
	}
	owner.done = true
	before, err := team.SpendingEligibility(owner.name)
	if err != nil {
		t.Fatal(err)
	}
	owner.source, err = team.Start(owner.ctx, owner.name)
	if err != nil {
		t.Fatal(err)
	}
	owner.candidate, err = team.Start(owner.ctx, owner.name)
	if err != nil {
		t.Fatal(err)
	}
	if owner.bridge != nil {
		if err = owner.bridge.Bind(owner.h, "budget", owner.source); err != nil {
			t.Fatal(err)
		}
		if err = owner.bridge.Bind(owner.h, "budget", owner.candidate); err != nil {
			t.Fatal(err)
		}
	}
	if err = owner.h.Attach("budget", owner.source); err != nil {
		t.Fatal(err)
	}
	if err = owner.h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return owner.candidate, nil }, Validate: func(_ context.Context, c ReplacementCandidate) error {
		_ = team.Status()
		_ = owner.h.Snapshot()
		if c.Agent != owner.candidate {
			return ErrReplacement
		}
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	req, err := owner.h.ReplacementView("budget")
	if err != nil {
		t.Fatal(err)
	}
	req.ID = "money-owner"
	req.Profile = "same-configured-name"
	req.Reason = "retain original shared financial owner"
	rec, err := owner.h.RequestReplacement(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	replacementApprove(t, owner.h, rec)
	done := replacementAwait(t, owner.h, "money-owner", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !done.Applied {
		t.Fatal(done)
	}
	after, err := team.SpendingEligibility(owner.name)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("H1 changed shared financial authority", before, after, err)
	}
	if len(owner.source.Results()) != 0 || len(owner.candidate.Results()) != 0 || owner.source.c.team != team || owner.candidate.c.team != team || owner.source.c.name != owner.candidate.c.name {
		t.Fatal("replacement invented native charge or financial domain")
	}
}

func TestReplacementSupervisorSpendingFamilies(t *testing.T) {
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
		t.Run(family.name, family.run)
	}
}
func replacementAdoptMoneyDomain(t *testing.T, team *Orchestrator, ctx context.Context, name string, bridge *CollaborationBridge) {
	t.Helper()
	h, err := NewCollaboration(context.Background(), CollaborationOptions{Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
	if err != nil {
		t.Fatal(err)
	}
	owner := &replacementMoneyOwner{h: h, ctx: ctx, name: name, bridge: bridge}
	replacementMoneyOwners.Store(team, owner)
	t.Cleanup(func() { _ = h.Close(); replacementMoneyOwners.Delete(team) })
}
func spendingSupervisorFixture(t *testing.T, concurrency int, options SupervisorOptions, adjust func(*CollaborationOptions), extras ...func(*supervisorFixture, *Options, *SupervisorOptions)) *supervisorFixture {
	t.Helper()
	f := newSupervisorFixture(t, concurrency, options, adjust, extras...)
	if strings.HasPrefix(t.Name(), "TestReplacementSupervisorSpendingFamilies/") {
		bridge := &CollaborationBridge{catalog: f.supervisor.c.collaborationTools.catalog}
		replacementAdoptMoneyDomain(t, f.team, f.supervisor.c.ctx, "supervisor", bridge)
	}
	return f
}
func spendingExecutionFixture(t *testing.T, backend Backend, adjust func(*CollaborationOptions, *Options), prebound bool) *executionLimitFixture {
	t.Helper()
	f := newExecutionLimitFixture(t, backend, adjust, prebound)
	if strings.HasPrefix(t.Name(), "TestReplacementSupervisorSpendingFamilies/") {
		replacementAdoptMoneyDomain(t, f.team, f.agent.c.ctx, "worker", f.bridge)
	}
	return f
}
