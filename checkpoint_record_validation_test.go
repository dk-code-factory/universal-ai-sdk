package agents

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func checkpointValidationFixtures() []checkpointStateRecord {
	w, r, e := checkpointContentValue{Category: "work_messages", State: "absent"}, checkpointContentValue{Category: "reports", State: "absent"}, checkpointSafeError{Category: "none"}
	return []checkpointStateRecord{
		{Kind: "participant", Participant: &checkpointParticipantRecord{Participant: "alice", AgentID: "agent-a", Current: true}},
		{Kind: "work", Work: &checkpointWorkRecord{WorkID: "work-a", Mode: "assigned", State: "pending", AdmissionSequence: 1, AdmissionRevision: 1, Publication: "not_ready", Goal: w, Error: e}},
		{Kind: "assignment", Assignment: &checkpointAssignmentRecord{WorkID: "work-a", AssignmentID: "slot-a", Participant: "alice", AgentID: "agent-a", Epoch: 1, Responsibility: w, Content: w}},
		{Kind: "proposal", Proposal: &checkpointProposalRecord{ProposalID: "proposal-a", WorkID: "work-a", Participant: "alice", AgentID: "agent-a", TaskID: "task-a", Content: w, RetryContent: "omitted_requires_reconciliation"}},
		{Kind: "decision", Decision: &checkpointDecisionRecord{RequestID: "request-a", RootID: "root-a", WorkID: "work-a", Owner: "coordinator", Kind: "request", State: "pending", Content: w, Reason: w, Guidance: w, RetryContent: "omitted_requires_reconciliation", Error: e}},
		{Kind: "delivery", Delivery: &checkpointDeliveryRecord{WorkID: "work-a", DecisionID: "decision-a", Sender: checkpointRecipient{Participant: "alice", AgentID: "agent-a"}, Recipient: checkpointRecipient{Participant: "bob", AgentID: "agent-b"}, State: "approved", Content: w}},
		{Kind: "metadata", Metadata: &checkpointMetadataRecord{Participant: "alice", Values: checkpointContentValue{Category: "metadata", State: "absent"}}},
		{Kind: "group", Group: &checkpointGroupRecord{Name: "team", Participants: []string{"alice", "bob"}}},
		{Kind: "grant", Grant: &checkpointGrantRecord{RequestID: "request-a", Participant: "alice", AgentID: "agent-a", WorkID: "work-a", Kind: "host_access", State: "active", Operation: "read_repo", Resource: "repo", Actions: []string{"read"}, ExpiresAt: checkpointTimestamp{Present: true, Seconds: 1}, NeedsRebind: true}},
		{Kind: "report", Report: &checkpointReportRecord{WorkID: "work-a", Revision: 1, Host: true, Kind: "completion", Content: r}},
		{Kind: "status", Status: &checkpointStatusRecord{WorkID: "work-a", ReportID: "report-a", State: "pending", Reason: w, Error: e}},
		{Kind: "physical", Physical: &checkpointPhysicalRecord{Owner: "controller", Kind: "native", Phase: "returned", Returned: true, Acceptance: "unknown", Effects: "unknown", Accounting: "unknown", Error: e}},
		{Kind: "fence", Fence: &checkpointFenceRecord{WorkID: "work-a", AssignmentID: "slot-a", Participant: "alice", AgentID: "agent-a", Epoch: 1, Reason: w}},
		{Kind: "effect", Effect: &checkpointEffectRecord{WorkID: "work-a", AssignmentID: "slot-a", Participant: "alice", AgentID: "agent-a", TaskID: "task-a", Epoch: 1, Operation: "write", Resource: "repo", Action: "edit", State: "started"}},
		{Kind: "dependency", Dependency: &checkpointDependencyRecord{Dependent: "work-a", Prerequisite: "work-b", Condition: uint64(WorkDependencyCompleted)}},
		{Kind: "timer", Timer: &checkpointTimerRecord{WorkID: "work-a", Participant: "alice", AgentID: "agent-a", Generation: 1, Error: e}},
		{Kind: "limit", Limit: &checkpointLimitRecord{Scope: "collaboration", Kind: "native_attempts", Limit: 3, Used: 1}},
		{Kind: "money", Money: &checkpointMoneyRecord{TaskID: "task-a", RunID: "run-a", AgentID: "agent-a", Agent: "configured-a", Provider: string(Codex), Billing: string(Subscription), Phase: "observed", Status: "completed", Coverage: "unknown", LedgerPersistence: "memory_only"}},
		{Kind: "allowance", Allowance: &checkpointAllowanceRecord{RunID: "run-a", Scope: "run", Valuation: string(EstimatedValuation), UnknownCost: string(DenyUnknownCost), LimitUSD: 10, ReservationUSD: 1, SpentUSD: USD(0), AvailableUSD: 10}},
		{Kind: "policy", Policy: &checkpointPolicyRecord{Kind: "status_policy", State: "required", NeedsRebind: true}},
		{Kind: "profile", Profile: &checkpointProfileRecord{Kind: "room", Phase: "declared", Value: r, Error: e}},
		{Kind: "lifecycle", Lifecycle: &checkpointLifecycleRecord{Intake: "open", Error: e}},
		{Kind: "genesis", Genesis: &checkpointGenesisRecord{OriginID: "origin-a", CollaborationID: "collaboration-a", MaxPending: 1, MaxWork: 4, MaxParticipants: 2, WorkTimeoutNanoseconds: 1}},
		{Kind: "replacement", Replacement: &checkpointReplacementRecord{RequestID: "request-a", OriginalRequestID: "original-a", Participant: "alice", SourceAgentID: "agent-a", State: "pending", Reason: w, Material: checkpointContentValue{Category: "handoff", State: "absent"}, Error: e, FactoryError: e}},
	}
}
func checkpointFixture(kind string) checkpointStateRecord {
	for _, r := range checkpointValidationFixtures() {
		if r.Kind == kind {
			r.ID, r.Version = "record-a", 1
			return r
		}
	}
	panic(kind)
}
func checkpointFixtureOwner(r *checkpointStateRecord) reflect.Value {
	return reflect.ValueOf(r).Elem().FieldByName(strings.ToUpper(r.Kind[:1]) + r.Kind[1:]).Elem()
}
func checkpointCheck(t *testing.T, r checkpointStateRecord, want bool) {
	t.Helper()
	err := checkpointValidateStateRecord(r, checkpointContentConfiguration{}, checkpointReadLimits{})
	if (err == nil) != want {
		t.Fatalf("%s valid=%v, want=%v: %v", r.Kind, err == nil, want, err)
	}
}
func TestCheckpointValidationEveryVariant(t *testing.T) {
	t.Parallel()
	rows := checkpointValidationFixtures()
	if len(rows) != 24 {
		t.Fatal("variant coverage")
	}
	for _, row := range rows {
		t.Run(row.Kind, func(t *testing.T) {
			r := checkpointFixture(row.Kind)
			checkpointCheck(t, r, true)
			// Every variant must validate owner fields, beyond its closed-union shape.
			fields := checkpointFixtureOwner(&r)
			for j := 0; j < fields.NumField(); j++ {
				if fields.Field(j).Kind() == reflect.String {
					fields.Field(j).SetString("\x00bad-owner")
					break
				}
			}
			checkpointCheck(t, r, false)
			for _, id := range []string{"", "\x00collision", string([]byte{255}), strings.Repeat("a", 257)} {
				bad := row
				bad.ID, bad.Version = id, 1
				checkpointCheck(t, bad, false)
			}
		})
	}
}
func TestCheckpointValidationOwnerEnums(t *testing.T) {
	t.Parallel()
	for _, status := range []WorkStatus{WorkPending, WorkInProgress, WorkCompleted, WorkFailed, WorkCancelled} {
		r := checkpointFixture("work")
		r.Work.State = string(status)
		if status.terminal() {
			r.Work.TerminalID, r.Work.TerminalRevision = "terminal-a", 1
		}
		checkpointCheck(t, r, true)
		s := checkpointFixture("status")
		s.Status.Status = string(status)
		checkpointCheck(t, s, status != WorkPending)
	}
	for _, mode := range []WorkDeliveryMode{WorkDeliveryFIFO, WorkDeliveryOverlap} {
		r := checkpointFixture("genesis")
		r.Genesis.DeliveryConfigured = true
		r.Genesis.DeliveryMode = string(mode)
		r.Genesis.MaxActive, r.Genesis.MaxIntents, r.Genesis.MaxIntentBytes = 1, 1, 100
		checkpointCheck(t, r, true)
	}
	for _, provider := range []Provider{Claude, Codex, Antigravity, OpenCode} {
		for _, billing := range []BillingMode{API, Subscription, UnknownBilling} {
			r := checkpointFixture("money")
			r.Money.Provider = string(provider)
			r.Money.Billing = string(billing)
			checkpointCheck(t, r, true)
		}
	}
	for _, kind := range []CollaborationLimitKind{CollaborationNativeAttempts, CollaborationClaimRecords, CollaborationRepairAttempts, CollaborationWorkLifetime} {
		r := checkpointFixture("limit")
		r.Limit.Kind = string(kind)
		checkpointCheck(t, r, true)
	}
	for condition := uint64(1); condition <= 7; condition++ {
		r := checkpointFixture("dependency")
		r.Dependency.Condition = condition
		checkpointCheck(t, r, true)
	}
	for _, state := range []PipelineDependencyState{PipelineSucceeded, PipelineFailed, PipelineCancelled, PipelineSkipped} {
		d := checkpointPipelineDependency{WorkID: "w", StageID: "s", EdgeID: "e", AssignmentID: "a", EvidenceID: "v", Epoch: 1, GraphRevision: 1, EvidenceRevision: 1, State: string(state)}
		if !checkpointPipelineDependencyValid(d) {
			t.Fatal(state)
		}
		d.HostAccepted = true
		if checkpointPipelineDependencyValid(d) != (state != PipelineSkipped) {
			t.Fatal("acceptance state")
		}
	}
	for _, bad := range []string{"status", "done", ""} {
		r := checkpointFixture("report")
		r.Report.Kind = bad
		checkpointCheck(t, r, false)
	}
}
func TestCheckpointValidationMoneyEvidence(t *testing.T) {
	t.Parallel()
	source := Spending{AgentID: "agent-a", TaskID: "task-a", RunID: "run-a", Agent: "configured-a", Provider: Claude, Billing: API, Status: "failed", KnownEstimatedUSD: 7, Models: []ModelUsage{{Input: USD(12), Output: nil}}}
	partial, err := checkpointProjectSpending(source, "observed", "partial", "failed")
	if err != nil || partial.EstimatedUSD != nil || partial.KnownEstimatedUSD != 7 || partial.Models[0].Output != nil {
		t.Fatal(partial, err)
	}
	*source.Models[0].Input = 99
	if *partial.Models[0].Input != 12 {
		t.Fatal("aliased source counter")
	}
	for _, mutate := range []func(*checkpointMoneyRecord){
		func(v *checkpointMoneyRecord) { v.EstimatedUSD = USD(7) },
		func(v *checkpointMoneyRecord) { v.KnownEstimatedUSD = 0 },
		func(v *checkpointMoneyRecord) { v.Coverage = "unknown" },
		func(v *checkpointMoneyRecord) { v.KnownEstimatedUSD = math.NaN() },
		func(v *checkpointMoneyRecord) { v.ReportedUSD = USD(math.Inf(1)) },
		func(v *checkpointMoneyRecord) { v.ChargedUSD = USD(-1) },
		func(v *checkpointMoneyRecord) { v.Models[0].Input = USD(1.5) },
		func(v *checkpointMoneyRecord) { v.Models[0].Output = USD(1 << 53) },
		func(v *checkpointMoneyRecord) { v.Models = append(v.Models, v.Models[0]) },
		func(v *checkpointMoneyRecord) { v.Models[0].Model = strings.Repeat("m", 257) },
	} {
		v := partial
		v.Models = append([]checkpointModelUsage(nil), partial.Models...)
		mutate(&v)
		if checkpointValidateMoney(v, 10) {
			t.Fatal("bad money accepted")
		}
	}
	for _, coverage := range []string{"unknown", "no_model", "complete"} {
		v := *checkpointFixture("money").Money
		v.Coverage = coverage
		if coverage != "unknown" {
			v.EstimatedUSD = USD(0)
		}
		if coverage != "no_model" {
			v.Models = []checkpointModelUsage{{Input: USD(1)}}
		}
		if !checkpointValidateMoney(v, 10) {
			t.Fatal(coverage)
		}
		if coverage == "no_model" {
			v.Models = []checkpointModelUsage{{Model: "m", Input: USD(1)}}
			if checkpointValidateMoney(v, 10) {
				t.Fatal("model usage in no-model record")
			}
		}
	}
	p := checkpointFixture("physical")
	checkpointCheck(t, p, true) // returned with unknown accounting is legitimate
	p.Physical.Settled, p.Physical.Phase = true, "settled"
	checkpointCheck(t, p, false)
	p.Physical.Accounting = "observed"
	checkpointCheck(t, p, true)
	p.Physical.Acceptance = "accepted"
	checkpointCheck(t, p, false)
	for _, n := range []*float64{nil, USD(0), USD(1<<53 - 1)} {
		if !checkpointCounterValid(n) {
			t.Fatal("valid counter")
		}
	}
	for _, n := range []float64{-1, math.NaN(), math.Inf(-1), .5, 1 << 53} {
		if checkpointCounterValid(&n) {
			t.Fatal("bad counter")
		}
	}
}
func TestCheckpointValidationBoundsAndContent(t *testing.T) {
	t.Parallel()
	for _, limits := range []checkpointReadLimits{{MaxBytes: 1, MaxStringBytes: 1}, {MaxBytes: 1024, MaxStringBytes: 2}, {MaxDepth: 1}, {MaxValues: 1, MaxRecords: 1}, {MaxBytes: -1}} {
		if checkpointValidateStateRecord(checkpointFixture("group"), checkpointContentConfiguration{}, limits) == nil {
			t.Fatal("bound accepted", limits)
		}
	}
	for _, count := range []uint64{uint64(^uint(0) >> 1), uint64(^uint(0)>>1) + 1, math.MaxUint64} {
		r := checkpointFixture("decision")
		r.Decision.Attempt = count
		checkpointCheck(t, r, count <= uint64(^uint(0)>>1))
		r = checkpointFixture("grant")
		r.Grant.Kind, r.Grant.Remaining = "self_update", count
		checkpointCheck(t, r, count <= uint64(^uint(0)>>1))
	}
	for _, field := range []string{"Operation", "Resource", "Actions", "ExpiresAt"} {
		r := checkpointFixture("grant")
		checkpointFixtureOwner(&r).FieldByName(field).SetZero()
		checkpointCheck(t, r, false)
	}
	for _, remaining := range []uint64{0, 1} {
		r := checkpointFixture("grant")
		r.Grant.Kind, r.Grant.Remaining = "self_update", remaining
		for _, state := range []string{"active", "exhausted"} {
			r.Grant.State = state
			checkpointCheck(t, r, (state == "active") == (remaining > 0))
		}
	}
	r := checkpointFixture("group")
	r.Group.Participants = []string{"same", "same"}
	checkpointCheck(t, r, false)
	r = checkpointFixture("limit")
	r.Limit.Used = 4
	checkpointCheck(t, r, false)
	r = checkpointFixture("limit")
	r.Limit.Reserved = math.MaxUint64
	checkpointCheck(t, r, false)
	r = checkpointFixture("timer")
	r.Timer.PingsIssued = math.MaxUint64
	checkpointCheck(t, r, false)
	c, _ := (checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"metadata", "reports"}, MetadataKeys: []string{"allowed"}}}).normalized()
	r = checkpointFixture("metadata")
	r.Metadata.Values = checkpointContentValue{Category: "metadata", State: "included", Metadata: []checkpointMetadataValue{{"secret", "hidden"}}}
	if checkpointValidateStateRecord(r, c, checkpointReadLimits{}) == nil {
		t.Fatal("unapproved metadata")
	}
	r.Metadata.Values.Metadata[0].Key = "allowed"
	if err := checkpointValidateStateRecord(r, c, checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	r = checkpointFixture("report")
	text := "retained"
	r.Report.Content = checkpointContentValue{Category: "reports", State: "omitted", Text: &text}
	checkpointCheck(t, r, false)
	r.Report.Content.State = "included"
	checkpointCheck(t, r, false)
	r.Report.Content.Structured = json.RawMessage(`{"x":1,"x":2}`)
	if checkpointValidateStateRecord(r, c, checkpointReadLimits{}) == nil {
		t.Fatal("duplicate structured content")
	}
	r.Report.Content.Structured = json.RawMessage(`{"x":1}`)
	if err := checkpointValidateStateRecord(r, c, checkpointReadLimits{}); err != nil {
		t.Fatal(err)
	}
	r.Report.Content.Text = new(string)
	*r.Report.Content.Text = string([]byte{255})
	if checkpointValidateStateRecord(r, c, checkpointReadLimits{}) == nil {
		t.Fatal("invalid UTF8 content")
	}
	r = checkpointFixture("work")
	r.Work.Deadline = checkpointTimestamp{Present: true, Nanoseconds: 1000000000}
	checkpointCheck(t, r, false)
	r = checkpointFixture("policy")
	r.Policy.Kind = "owner_configuration"
	r.Policy.Configuration = &checkpointOwnerConfiguration{Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "known", HostID: "\x00private", Version: "v1", NeedsRebind: true}}}
	checkpointCheck(t, r, false)
}
func TestCheckpointValidationOwnerProjections(t *testing.T) {
	t.Parallel()
	c, _ := (checkpointContentConfiguration{}).normalized()
	a := WorkAssignmentSnapshot{PipelineStageID: "stage-b", Unowned: true, ContinuationBlocked: true, Retired: true, AssignmentID: "slot-a", Epoch: 3, WorkAssignment: WorkAssignment{Candidates: []string{"alice"}, Responsibility: string([]byte{255})}}
	projected, err := checkpointProjectAssignment(c, "work-a", a, string([]byte{255}))
	if err != nil || projected.Epoch != 3 || projected.PipelineStageID != "stage-b" || !projected.Unowned || !projected.Retired || !projected.ContinuationBlocked || projected.Content.State != "omitted" || projected.Responsibility.Text != nil {
		t.Fatal(projected, err)
	}
	a.Candidates[0] = "changed"
	if projected.Candidates[0] != "alice" {
		t.Fatal("aliased candidates")
	}
	report := WorkReport{ID: "report-a", Host: true, AssignmentID: "slot-a", AgentID: "agent-a", TaskID: "task-a", Epoch: 2, Proposal: WorkStatusProposal{WorkID: "work-a", Revision: 8, Kind: "completion", Content: "private"}}
	rp, err := checkpointProjectReport(c, report)
	if err != nil || rp.Revision != 8 || !rp.Host || rp.Kind != "completion" || rp.Content.State != "omitted" {
		t.Fatal(rp, err)
	}
	checkpointCheck(t, checkpointStateRecord{Kind: "report", ID: "report-a", Version: 1, Report: &rp}, true)
	fence := WorkExecutionFence{Revision: 5, WorkID: "work-a", AssignmentID: "slot-a", Epoch: 3, TaskIDs: []string{"task-a"}, EffectIDs: []string{"effect-a"}, PhysicalSettled: false, Reconciled: true, Outcome: "abandoned"}
	fp, err := checkpointProjectFence(c, fence)
	if err != nil || fp.OwnerRevision != 5 || fp.PhysicalSettled || !fp.Reconciled || fp.Outcome != "abandoned" {
		t.Fatal(fp, err)
	}
	fence.TaskIDs[0] = "changed"
	if fp.TaskIDs[0] != "task-a" {
		t.Fatal("aliased fence")
	}
	sr := WorkStatusResult{WorkID: "work-a", ReportID: "report-a", State: "committed", Decision: WorkStatusDecision{Revision: 5}, Stage: &PipelineStageDecision{StageID: "stage-b", AssignmentID: "slot-a", OutputID: "output-a", Epoch: 3, Accept: true, State: PipelineSucceeded}}
	sp, err := checkpointProjectStatus(c, sr, checkpointSafeError{Category: "external_error"})
	if err != nil || sp.StageID != "stage-b" || sp.Epoch != 3 || !sp.Accept || sp.Status != "" || sp.DependencyState != string(PipelineSucceeded) || sp.Error.Category != "external_error" {
		t.Fatal(sp, err)
	}
	delivery := PeerDelivery{Correlation: Correlation{WorkID: "work-a", Participant: "bob"}, AgentID: "agent-b", Sender: "alice", SenderAgentID: "agent-a", SenderAssignmentID: "slot-a", SenderEpoch: 3, AssignmentID: "slot-b", Epoch: 4, Mode: "turn", Purpose: "repair", State: "dispatching"}
	dp, err := checkpointProjectDelivery(c, delivery, "decision-a", "request-a", "physical-a", true, false)
	if err != nil || dp.Sender.Epoch != 3 || dp.Recipient.Epoch != 4 || !dp.Claimed || dp.Settled || dp.Mode != "turn" || dp.ObligationID != "physical-a" {
		t.Fatal(dp, err)
	}
	req := CoordinatorRequest{RootID: "root-a", ParentID: "parent-a", Attempt: 2, Deadline: time.Unix(12, 0), RootDeadline: time.Unix(15, 0)}
	result := CoordinatorResult{RequestID: "request-a", State: "update", Applied: true, Decision: CoordinatorDecision{ID: "decision-a", WorkID: "work-a", Kind: "update", Revision: CoordinatorRevision{State: 9}}}
	cp, err := checkpointProjectCoordinatorResult(c, req, result, checkpointSafeError{Category: "none"})
	if err != nil || cp.Attempt != 2 || cp.RootID != "root-a" || cp.ParentID != "parent-a" || cp.Expected.State != 9 || cp.Deadline.Seconds != 12 || cp.RootDeadline.Seconds != 15 || !cp.Applied {
		t.Fatal(cp, err)
	}
	req.Attempt = -1
	if _, err = checkpointProjectCoordinatorResult(c, req, result, checkpointSafeError{}); err == nil {
		t.Fatal("negative attempt")
	}
	ep := checkpointProjectEffect(WorkEffectRecord{WorkID: "w", AssignmentID: "a", Participant: "p", AgentID: "g", TaskID: "t", Epoch: 4, Operation: "op", Resource: "repo", Action: "edit", State: "unresolved", Settled: true})
	if ep.Epoch != 4 || ep.Action != "edit" || ep.State != "unresolved" || !ep.Settled {
		t.Fatal(ep)
	}
	gp, err := checkpointProjectGrant(HostAccessGrant{RequestID: "r", Actions: []string{"read"}, ExpiresAt: time.Unix(16, 0), State: "active"})
	if err != nil || !gp.NeedsRebind || gp.ExpiresAt.Seconds != 16 || gp.Actions[0] != "read" {
		t.Fatal(gp, err)
	}
	allowance := SpendingAllowance{SpendingLimit: SpendingLimit{LimitUSD: 10, ReservationUSD: 2, Valuation: EstimatedValuation, UnknownCost: ReserveUnknownCost}, KnownSpentUSD: 7, RetainedUSD: 2, AvailableUSD: 1, UnknownTasks: 1}
	ap, err := checkpointProjectAllowance("original-run", "configured-a", "configured_name", allowance)
	if err != nil || ap.RunID != "original-run" || ap.Agent != "configured-a" || ap.SpentUSD != nil || ap.KnownSpentUSD != 7 || ap.RetainedUSD != 2 {
		t.Fatal(ap, err)
	}
	allowance.UnknownTasks = -1
	if _, err = checkpointProjectAllowance("run", "", "run", allowance); err == nil {
		t.Fatal("negative unknown tasks")
	}
}
func TestCheckpointValidationReplacementProjection(t *testing.T) {
	t.Parallel()
	c, _ := (checkpointContentConfiguration{}).normalized()
	row := ReplacementRecord{Preparation: ReplacementPreparation{RequestID: "request-a", Digest: "PRIVATE-DIGEST", Request: ReplacementRequest{ID: "original-a", Participant: "alice", AgentID: "old-agent", Profile: "profile-a", Reason: "reason-a", Assignments: []ReplacementAssignment{{"work-a", "slot-a", 3, 2}}, Material: HandoffMaterial{Summary: "summary", Artifacts: []HandoffArtifact{{ID: "artifact-a", Reference: "file:///does-not-exist"}}}}}, CandidateAgentID: "new-agent", DecisionID: "decision-a", State: "committed", Applied: true, FactoryReturned: true, Validated: true, Catalog: []ReplacementOperation{{Name: "op-a", Description: "SECRET-DESCRIPTION", InputSchema: map[string]any{"private": make(chan int)}}}}
	projected, err := checkpointProjectReplacement(c, row, checkpointSafeError{Category: "none"}, checkpointSafeError{Category: "none"})
	if err != nil || projected.Assignments[0].Epoch != 2 || projected.CandidateAgentID != "new-agent" || projected.Operations[0] != "op-a" || projected.Material.State != "omitted" {
		t.Fatal(projected, err)
	}
	row.Preparation.Request.Assignments[0].Epoch = 99
	if projected.Assignments[0].Epoch != 2 {
		t.Fatal("aliased handoff")
	}
	c, _ = (checkpointContentConfiguration{Policy: checkpointContentPolicy{Categories: []string{"handoff"}}}).normalized()
	projected, err = checkpointProjectReplacement(c, row, checkpointSafeError{Category: "none"}, checkpointSafeError{Category: "none"})
	if err != nil || projected.Material.Text == nil || *projected.Material.Text != "summary" || !strings.Contains(string(projected.Material.Structured), "file:///does-not-exist") {
		t.Fatal(projected, err)
	}
	raw, _ := json.Marshal(projected)
	for _, excluded := range []string{"PRIVATE-DIGEST", "SECRET-DESCRIPTION", "private"} {
		if strings.Contains(string(raw), excluded) {
			t.Fatal("excluded native evidence retained")
		}
	}
	c.Handoff.MaxBytes = 1
	if _, err = checkpointProjectReplacement(c, row, checkpointSafeError{}, checkpointSafeError{}); err == nil {
		t.Fatal("handoff bound")
	}
}
func TestCheckpointValidationRecordEnums(t *testing.T) {
	t.Parallel()
	// These spellings are taken from the producing owner contracts, independently
	// of the validator's choice of implementation and closed-union declarations.
	for kind, fields := range map[string]map[string][]string{
		"lifecycle":   {"Intake": {"open", "sealed", "closed"}},
		"participant": {"Ancestry": {"", "recorded", "external"}},
		"work":        {"Mode": {"legacy", "assigned", "pipeline"}, "Publication": {"pending", "published", "overflow", "not_ready"}},
		"proposal":    {"RetryContent": {"omitted_requires_reconciliation", "retained_requires_rebind"}},
		"delivery":    {"Purpose": {"", "repair"}},
		"grant":       {"Kind": {"operation", "host_access", "self_update"}, "State": {"requested", "approved", "denied", "active", "revoked", "expired", "consumed", "exhausted"}},
		"status":      {"State": {"pending", "committed", "unchanged", "rejected"}},
		"physical":    {"Kind": {"native", "delivery", "policy", "validator", "callback", "wrapped_effect", "ping", "handler", "accounting"}, "Owner": {"delivery", "ownership", "peer", "coordinator", "work", "liveness", "supervisor", "participant_policy", "controller", "accounting", "pipeline"}, "Phase": {"reserved", "pending", "accepted", "running", "returned", "finalizing", "settled", "rejected", "invalidated"}, "Accounting": {"not_applicable", "unknown", "pending", "observed"}, "Effects": {"not_started", "unknown", "unresolved", "settled"}, "Acceptance": {"not_accepted", "unknown", "accepted"}},
		"replacement": {"State": {"pending", "preparing", "rejected", "expired", "cancelled"}},
		"profile":     {"Kind": {"room", "connection", "review_revise", "pipeline_input", "pipeline_output", "pipeline_acceptance", "pipeline_branch", "pipeline_join", "pipeline_seal", "pipeline_skipped", "pipeline_dispatch"}, "Phase": {"declared", "pending", "committed", "rejected", "sealed", "complete", "cancelled", "failed"}},
		"money":       {"Status": {"pending", "completed", "failed", "cancelled", "budget_denied"}, "Phase": {"accepted", "running", "finalizing", "observed"}, "LedgerPersistence": {"unknown", "memory_only", "confirmed", "failed"}},
		"report":      {"Kind": {"progress", "change", "completion"}},
	} {
		for field, values := range fields {
			for _, value := range append(values, "invented-value") {
				r := checkpointFixture(kind)
				if kind == "physical" && field == "Acceptance" && value == "accepted" {
					r.Physical.Accepted, r.Physical.TaskID = true, "task-a"
				}
				if kind == "grant" && value == "exhausted" {
					r.Grant.Kind = "self_update"
				}
				checkpointFixtureOwner(&r).FieldByName(field).SetString(value)
				if kind == "grant" && value == "self_update" {
					r.Grant.Remaining = 1
				}
				checkpointCheck(t, r, value != "invented-value")
			}
		}
	}
	for _, owner := range []string{"peer", "coordinator", "ownership"} {
		r := checkpointFixture("decision")
		r.Decision.Owner = owner
		r.Decision.Kind = "transaction"
		checkpointCheck(t, r, owner == "ownership")
	}
}

func TestCheckpointValidationAllowanceOwners(t *testing.T) {
	t.Parallel()
	for _, available := range []float64{3, 10} {
		r := checkpointFixture("allowance")
		r.Allowance.KnownSpentUSD, r.Allowance.SpentUSD, r.Allowance.AvailableUSD = 7, USD(7), available
		checkpointCheck(t, r, available == 3)
	}
	for _, limit := range []float64{0, .3, 1e12, math.MaxFloat64} {
		for _, cost := range []float64{limit / 3, math.MaxFloat64} {
			scope := spendingScope{config: SpendingLimit{LimitUSD: limit, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: ReserveUnknownCost}, limit: spendingAmount(limit)}
			scope.known.Add(spendingAmount(cost), spendingAmount(cost))
			scope.reserved.Set(spendingAmount(limit / 7))
			scope.retained.Set(spendingAmount(limit / 11))
			for _, unknown := range []int{0, 1} {
				scope.unknown = unknown
				if _, err := checkpointProjectAllowance("run", "", "run", *scope.snapshot()); err != nil {
					t.Fatal(limit, cost, unknown, err)
				}
			}
		}
	}
}
