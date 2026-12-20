package agents

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

type graphRows = []checkpointStateRecord

func TestCheckpointValidatedCutNeverTrustsChangedRows(t *testing.T) {
	t.Parallel()
	rows := checkpointGraphFixture()
	journalError(t, checkpointValidateRecordCut(rows, checkpointContentConfiguration{}, checkpointReadLimits{}), nil)
	trusted := checkpointValidatedCut{map[checkpointReference]checkpointStateRecord{}, map[checkpointReference]uint64{}}
	for _, r := range rows {
		copy, err := checkpointCopyData(r, 1<<20)
		journalError(t, err, nil)
		key := checkpointReference{r.Kind, r.ID, r.Version}
		trusted.rows[key] = copy
		trusted.bytes[key], err = checkpointGraphRecordBytes(copy)
		journalError(t, err, nil)
	}
	x, err := checkpointBuildIdentityIndex(rows, checkpointContentConfiguration{}, checkpointReadLimits{}, trusted)
	journalError(t, err, nil)
	_, err = checkpointBuildIdentityIndex(rows, checkpointContentConfiguration{}, checkpointReadLimits{MaxBytes: int64(x.validationBytes - 1), MaxStringBytes: 256}, trusted)
	journalError(t, err, ErrCheckpointLimit)
	// An existing version cannot borrow cached validity or byte counts after
	// its nested contents change, even when its kind and ID are untouched.
	checkpointGraphRow(rows, "participant").Participant.Participant = ""
	_, err = checkpointBuildIdentityIndex(rows, checkpointContentConfiguration{}, checkpointReadLimits{}, trusted)
	journalError(t, err, ErrCheckpointInvalid)
}

func checkpointGraphFixtureRecord(kind, id string) checkpointStateRecord {
	r := checkpointFixture(kind)
	r.ID = id
	return r
}
func checkpointGraphFixture() graphRows {
	rows := graphRows{}
	add := func(kind, id string) *checkpointStateRecord {
		r := checkpointGraphFixtureRecord(kind, id)
		rows = append(rows, r)
		return &rows[len(rows)-1]
	}
	add("participant", "pa")
	p := add("participant", "pb").Participant
	p.Participant, p.AgentID = "bob", "agent-b"
	add("work", "wa")
	add("work", "lineage-work").Work.WorkID = "work-b"
	a := add("assignment", "aa").Assignment
	a.TaskID = "task-a"
	b := add("assignment", "ab").Assignment
	b.AssignmentID, b.Participant, b.AgentID, b.TaskID = "slot-b", "bob", "agent-b", "task-b"
	add("group", "group-a")
	proposal := add("proposal", "proposal-a").Proposal
	proposal.AssignmentID, proposal.Epoch, proposal.Group = "slot-a", 1, "team"
	proposal.Candidates = []checkpointRecipient{{"bob", "agent-b", "slot-b", 1}}
	d := add("decision", "decision-record").Decision
	d.RootID, d.DecisionID, d.ProposalID, d.Kind, d.State, d.Applied = "request-a", "decision-a", "proposal-a", "accept", "applied", true
	d.Recipients = []checkpointRecipient{{"bob", "agent-b", "slot-b", 1}}
	root := add("decision", "other-root").Decision
	root.WorkID, root.RequestID, root.RootID = "work-b", "root-b", "root-b"
	delivery := add("delivery", "delivery-a").Delivery
	delivery.ProposalID, delivery.RequestID, delivery.SenderTaskID = "proposal-a", "request-a", "task-a"
	delivery.Sender = checkpointRecipient{"alice", "agent-a", "slot-a", 1}
	delivery.Recipient = checkpointRecipient{"bob", "agent-b", "slot-b", 1}
	report := add("report", "report-a").Report
	report.Host, report.Participant, report.AgentID, report.AssignmentID, report.TaskID, report.Epoch = false, "alice", "agent-a", "slot-a", "task-a", 1
	fence := add("fence", "fence-a").Fence
	fence.TaskIDs, fence.EffectIDs = []string{"task-a"}, []string{"effect-a"}
	money := add("money", "money-a").Money
	money.WorkID, money.AssignmentID, money.Participant, money.Epoch = "work-a", "slot-a", "alice", 1
	for _, kind := range []string{"metadata", "grant", "status", "effect", "timer", "limit", "allowance", "policy", "profile", "genesis", "lifecycle", "replacement"} {
		add(kind, kind+"-a")
	}
	return rows
}
func checkpointGraphRow(rows graphRows, key string) *checkpointStateRecord {
	for i := range rows {
		if rows[i].Kind == key || rows[i].ID == key {
			return &rows[i]
		}
	}
	panic(key)
}
func checkpointGraphCheck(t *testing.T, rows graphRows, want bool) {
	t.Helper()
	for _, r := range rows {
		if err := checkpointValidateStateRecord(r, checkpointContentConfiguration{}, checkpointReadLimits{}); err != nil {
			t.Fatalf("fixture %s invalid individually: %v", r.Kind, err)
		}
	}
	if err := checkpointValidateRecordCut(rows, checkpointContentConfiguration{}, checkpointReadLimits{}); (err == nil) != want {
		t.Fatalf("cut valid=%v want=%v: %v", err == nil, want, err)
	}
}
func checkpointGraphMutations(t *testing.T, fixture func() graphRows, tests map[string]func(graphRows)) {
	t.Helper()
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			rows := fixture()
			mutate(rows)
			checkpointGraphCheck(t, rows, false)
		})
	}
}
func TestCheckpointGraphCompleteCutLineageAndCopy(t *testing.T) {
	t.Parallel()
	rows := checkpointGraphFixture()
	checkpointGraphCheck(t, rows, true)
	d, root := checkpointGraphRow(rows, "decision-record").Decision, checkpointGraphRow(rows, "other-root").Decision
	root.WorkID, d.RootID, d.ParentID, d.Attempt = "work-a", "root-b", "root-b", 1
	checkpointGraphCheck(t, rows, true)
	// Host-created guidance uses the root repair count, not parent.Attempt+1.
	guidance := checkpointGraphFixtureRecord("decision", "guidance")
	guidance.Decision.WorkID, guidance.Decision.RequestID, guidance.Decision.RootID, guidance.Decision.ParentID = "work-a", "guidance", "root-b", "root-b"
	rows = append(rows, guidance)
	child := checkpointGraphFixtureRecord("decision", "descendant")
	child.Decision.WorkID, child.Decision.RequestID, child.Decision.RootID, child.Decision.ParentID = "work-a", "descendant", "root-b", "guidance"
	rows = append(rows, child)
	checkpointGraphCheck(t, rows, true)
	guidance.Decision.ParentID = "descendant"
	checkpointGraphCheck(t, rows, false)
	guidance.Decision.ParentID = "root-b"
	checkpointGraphCheck(t, rows, true)
	before, err := checkpointCopyData(checkpointStateDocument{Records: rows}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	x, err := checkpointBuildIdentityIndex(rows, checkpointContentConfiguration{}, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before.Records, rows) {
		t.Fatal("validation mutated input")
	}
	checkpointGraphRow(rows, "group").Group.Participants[0] = "changed"
	checkpointGraphRow(rows, "assignment").Assignment.AgentID = "changed"
	checkpointGraphRow(rows, "decision-record").Decision.Recipients[0].Epoch = 99
	if x.groups["team"].Participants[0] != "alice" || x.assignments[checkpointAssignmentKey{"work-a", "slot-a", 1}].AgentID != "agent-a" || x.decisions["decision-a"].Recipients[0].Epoch != 1 {
		t.Fatal("index retains caller-owned mutable data")
	}
}
func TestCheckpointGraphInvalidReferences(t *testing.T) {
	t.Parallel()
	row := checkpointGraphRow
	checkpointGraphMutations(t, checkpointGraphFixture, map[string]func(graphRows){
		"assignment_work":          func(r graphRows) { row(r, "assignment").Assignment.WorkID = "absent" },
		"assignment_agent":         func(r graphRows) { row(r, "assignment").Assignment.AgentID = "absent" },
		"candidate_alias":          func(r graphRows) { row(r, "assignment").Assignment.Candidates = []string{"absent"} },
		"proposal_sender_epoch":    func(r graphRows) { row(r, "proposal").Proposal.Epoch = 2 },
		"proposal_task":            func(r graphRows) { row(r, "proposal").Proposal.TaskID = "task-b" },
		"proposal_group":           func(r graphRows) { row(r, "proposal").Proposal.Group = "absent" },
		"proposal_group_member":    func(r graphRows) { row(r, "group").Group.Participants = []string{"alice"} },
		"proposal_candidate_epoch": func(r graphRows) { row(r, "proposal").Proposal.Candidates[0].Epoch = 2 },
		"proposal_duplicate_recipient": func(r graphRows) {
			row(r, "proposal").Proposal.Candidates = append(row(r, "proposal").Proposal.Candidates, row(r, "proposal").Proposal.Candidates[0])
		},
		"decision_root_work": func(r graphRows) { row(r, "decision-record").Decision.RootID = "root-b" },
		"decision_parent_work": func(r graphRows) {
			row(r, "decision-record").Decision.ParentID, row(r, "decision-record").Decision.Attempt = "root-b", 1
		},
		"decision_parent_lineage": func(r graphRows) {
			row(r, "other-root").Decision.WorkID = "work-a"
			row(r, "decision-record").Decision.ParentID, row(r, "decision-record").Decision.Attempt = "root-b", 1
		},
		"decision_request_identity": func(r graphRows) {
			d := row(r, "other-root").Decision
			d.RequestID, d.RootID, d.DecisionID = "request-a", "request-a", "another-decision"
		},
		"decision_root":      func(r graphRows) { row(r, "decision-record").Decision.RootID = "absent" },
		"decision_parent":    func(r graphRows) { row(r, "decision-record").Decision.ParentID = "absent" },
		"decision_proposal":  func(r graphRows) { row(r, "decision-record").Decision.ProposalID = "absent" },
		"decision_recipient": func(r graphRows) { row(r, "decision-record").Decision.Recipients[0].AgentID = "absent" },
		"decision_effect_version": func(r graphRows) {
			row(r, "decision-record").Decision.EffectIDs = []checkpointReference{{"effect", "effect-a", 2}}
		},
		"delivery_decision": func(r graphRows) { row(r, "delivery").Delivery.DecisionID = "absent" },
		"delivery_request":  func(r graphRows) { row(r, "delivery").Delivery.RequestID = "absent" },
		"delivery_sender": func(r graphRows) {
			d := row(r, "delivery").Delivery
			d.Sender, d.SenderTaskID = d.Recipient, "task-b"
		},
		"delivery_route": func(r graphRows) { row(r, "delivery").Delivery.Recipient = row(r, "delivery").Delivery.Sender },
		"metadata_alias": func(r graphRows) { row(r, "metadata").Metadata.Participant = "absent" },
		"group_member": func(r graphRows) {
			row(r, "group").Group.Participants = append(row(r, "group").Group.Participants, "absent")
		},
		"grant_instance":    func(r graphRows) { row(r, "grant").Grant.AgentID = "agent-b" },
		"report_assignment": func(r graphRows) { row(r, "report").Report.AssignmentID = "absent" },
		"report_task":       func(r graphRows) { row(r, "report").Report.TaskID = "task-b" },
		"status_report":     func(r graphRows) { row(r, "status").Status.ReportID = "absent" },
		"effect_task":       func(r graphRows) { row(r, "effect").Effect.TaskID = "absent" },
		"fence_task":        func(r graphRows) { row(r, "fence").Fence.TaskIDs = []string{"task-b"} },
		"fence_effect":      func(r graphRows) { row(r, "fence").Fence.EffectIDs = []string{"absent"} },
		"fence_obligation":  func(r graphRows) { row(r, "fence").Fence.ObligationIDs = []string{"absent"} },
		"timer_instance":    func(r graphRows) { row(r, "timer").Timer.AgentID = "agent-b" },
		"timer_ping":        func(r graphRows) { row(r, "timer").Timer.PingIDs = []string{"absent"} },
		"limit_claim":       func(r graphRows) { row(r, "limit").Limit.ClaimIDs = []string{"absent"} },
		"money_task":        func(r graphRows) { row(r, "money").Money.TaskID = "absent" },
		"policy_alias":      func(r graphRows) { row(r, "policy").Policy.Aliases = []string{"absent"} },
		"policy_group":      func(r graphRows) { row(r, "policy").Policy.Groups = []string{"absent"} },
		"profile_source":    func(r graphRows) { row(r, "profile").Profile.SourceIDs = []checkpointReference{{"work", "wa", 2}} },
		"genesis_policy": func(r graphRows) {
			row(r, "genesis").Genesis.RequiredPolicies = []checkpointReference{{"policy", "absent", 1}}
		},
		"replacement_source": func(r graphRows) { row(r, "replacement").Replacement.SourceAgentID = "absent" },
	})
}
func TestCheckpointGraphCompoundIdentityAndDuplicates(t *testing.T) {
	t.Parallel()
	rows := graphRows{}
	for i, pair := range [][2]string{{"work:a", "b"}, {"work", "a:b"}} {
		w := checkpointGraphFixtureRecord("work", fmt.Sprintf("w%d", i))
		w.Work.WorkID = pair[0]
		a := checkpointGraphFixtureRecord("assignment", fmt.Sprintf("a%d", i))
		a.Assignment.WorkID, a.Assignment.AssignmentID = pair[0], pair[1]
		a.Assignment.Unowned, a.Assignment.Participant, a.Assignment.AgentID = true, "", ""
		rows = append(rows, w, a)
	}
	checkpointGraphCheck(t, rows, true)
	for _, kind := range []string{"participant", "work", "assignment", "proposal", "decision", "metadata", "group", "grant", "timer", "limit", "money", "allowance", "replacement", "genesis", "lifecycle"} {
		t.Run(kind, func(t *testing.T) {
			r := checkpointGraphFixture()
			duplicate := *checkpointGraphRow(r, kind)
			duplicate.ID += "-duplicate"
			checkpointGraphCheck(t, append(r, duplicate), false)
		})
	}
	r := checkpointGraphFixture()
	checkpointGraphCheck(t, append(r, r[0]), false)
	nul := checkpointGraphFixture()
	checkpointGraphRow(nul, "assignment").Assignment.WorkID = "work-a\x00slot-a"
	if _, err := checkpointBuildIdentityIndex(nul, checkpointContentConfiguration{}, checkpointReadLimits{}); err == nil {
		t.Fatal("NUL accepted")
	}
}

func TestCheckpointGraphOwnerIdentityBoundaries(t *testing.T) {
	t.Parallel()
	rows := graphRows{}
	for _, id := range []string{"work-a", "work-b"} {
		work := checkpointGraphFixtureRecord("work", id)
		work.Work.WorkID = id
		rows = append(rows, work)
	}
	for i, key := range []checkpointAssignmentKey{{"work-a", "slot", 1}, {"work-a", "slot", 2}, {"work-b", "slot", 1}} {
		assignment := checkpointGraphFixtureRecord("assignment", fmt.Sprintf("assignment-%d", i))
		v := assignment.Assignment
		v.WorkID, v.AssignmentID, v.Epoch = key.Work, key.Assignment, key.Epoch
		v.Unowned, v.Participant, v.AgentID = true, "", ""
		rows = append(rows, assignment)
	}
	checkpointGraphCheck(t, rows, true)
	for _, kind := range []string{"work", "assignment"} {
		t.Run(kind, func(t *testing.T) {
			original := checkpointGraphFixture()
			trusted := checkpointValidatedCut{rows: map[checkpointReference]checkpointStateRecord{}, bytes: map[checkpointReference]uint64{}}
			for _, row := range original {
				key := checkpointReference{row.Kind, row.ID, row.Version}
				trusted.rows[key] = row
				var err error
				trusted.bytes[key], err = checkpointGraphRecordBytes(row)
				journalError(t, err, nil)
			}
			for _, reuse := range []bool{false, true} {
				var cuts []checkpointValidatedCut
				if reuse {
					cuts = []checkpointValidatedCut{trusted}
				}
				duplicate, err := checkpointCopyData(*checkpointGraphRow(original, kind), 1<<20)
				journalError(t, err, nil)
				check := func(want error, operation string, limits checkpointReadLimits) {
					t.Helper()
					_, err := checkpointBuildIdentityIndex(append(original, duplicate), checkpointContentConfiguration{}, limits, cuts...)
					var failure *checkpointError
					if !errors.Is(err, want) || !errors.As(err, &failure) || failure.Operation() != operation {
						t.Fatalf("trusted=%v: want %s, got %v", reuse, operation, err)
					}
				}
				check(errCheckpointInvalid, "graph_identity", checkpointReadLimits{})
				duplicate.ID += "-duplicate"
				if duplicate.Assignment != nil {
					// This task also belongs to another recipient. The duplicate
					// owner must be rejected before task-binding validation.
					duplicate.Assignment.TaskID = "task-b"
				}
				check(errCheckpointInvalid, "graph_owner_identity", checkpointReadLimits{})
				index, err := checkpointBuildIdentityIndex(original, checkpointContentConfiguration{}, checkpointReadLimits{}, cuts...)
				journalError(t, err, nil)
				check(errCheckpointLimit, "graph_bytes", checkpointReadLimits{MaxValidationBytes: index.validationBytes})
			}
		})
	}
}

func TestCheckpointGraphHistoricalCutReferences(t *testing.T) {
	t.Parallel()
	original := checkpointGraphFixture()
	x, err := checkpointBuildIdentityIndex(original, checkpointContentConfiguration{}, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	report := *checkpointGraphRow(original, "report")
	if err := checkpointValidateRecordGraph(report, x); err != nil {
		t.Fatal(err)
	}
	later := checkpointGraphFixture()
	checkpointGraphRow(later, "assignment").Assignment.Epoch = 2
	checkpointGraphRow(later, "assignment").Version = 2
	y, err := checkpointBuildIdentityIndex(later, checkpointContentConfiguration{}, checkpointReadLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if checkpointValidateRecordGraph(report, y) == nil {
		t.Fatal("old report matched a new epoch")
	}
	if !x.reference(checkpointReference{"assignment", "aa", 1}) || y.reference(checkpointReference{"assignment", "aa", 1}) {
		t.Fatal("versioned original-cut reference lost")
	}
	futureReport := report
	futureReport.Report = &checkpointReportRecord{}
	*futureReport.Report = *report.Report
	futureReport.Report.Epoch = 2
	if checkpointValidateRecordGraph(futureReport, x) == nil || checkpointValidateRecordGraph(futureReport, y) != nil {
		t.Fatal("historical FK not checked at original cut")
	}
}
func TestCheckpointGraphToolTurnBinding(t *testing.T) {
	t.Parallel()
	rows := checkpointGraphFixture()
	d := checkpointGraphRow(rows, "delivery").Delivery
	d.Mode, d.State, d.TaskID, d.Settled = "tool", "delivered", "task-b", true
	checkpointGraphCheck(t, rows, true)
	d.TaskID = "task-a"
	checkpointGraphCheck(t, rows, false)
	p := checkpointGraphFixtureRecord("physical", "physical-b")
	p.Physical = &checkpointPhysicalRecord{WorkID: "work-a", AssignmentID: "slot-b", Epoch: 1, Participant: "bob", AgentID: "agent-b", TaskID: "task-followup", Owner: "work", Kind: "native", Phase: "accepted", Accepted: true, Acceptance: "accepted", Effects: "unknown", Accounting: "pending", Error: checkpointSafeError{Category: "none"}}
	rows = append(rows, p)
	d.TaskID = "task-followup"
	checkpointGraphCheck(t, rows, true)
	p.ID = "physical-conflict"
	p.Physical = &checkpointPhysicalRecord{}
	*p.Physical = *rows[len(rows)-1].Physical
	p.Physical.Participant, p.Physical.AgentID, p.Physical.AssignmentID = "alice", "agent-a", "slot-a"
	checkpointGraphCheck(t, append(rows, p), false)
}
func checkpointGraphPipelineFixture() graphRows {
	rows := checkpointGraphFixture()
	checkpointGraphRow(rows, "work").Work.Mode = "pipeline"
	a := checkpointGraphRow(rows, "assignment").Assignment
	a.PipelineStageID = "first"
	b := checkpointGraphRow(rows, "ab").Assignment
	b.Participant, b.AgentID, b.PipelineStageID = "alice", "agent-a", "second"
	proposal := checkpointGraphRow(rows, "proposal").Proposal
	proposal.PipelineTargetStageID, proposal.Candidates = "second", []checkpointRecipient{{"alice", "agent-a", "slot-b", 1}}
	d := checkpointGraphRow(rows, "decision-record").Decision
	d.Recipients = append([]checkpointRecipient(nil), proposal.Candidates...)
	delivery := checkpointGraphRow(rows, "delivery").Delivery
	delivery.Recipient = proposal.Candidates[0]
	keep := graphRows{}
	for _, r := range rows {
		if r.Kind != "report" && r.Kind != "status" && r.Kind != "money" {
			keep = append(keep, r)
		}
	}
	return keep
}
func TestCheckpointGraphDependencyDAGAndBounds(t *testing.T) {
	t.Parallel()
	rows := graphRows{}
	for _, id := range []string{"a", "b", "c"} {
		r := checkpointGraphFixtureRecord("work", id)
		r.Work.WorkID = id
		rows = append(rows, r)
	}
	for i, pair := range [][2]string{{"b", "a"}, {"c", "b"}} {
		r := checkpointGraphFixtureRecord("dependency", fmt.Sprint(i))
		r.Dependency.Dependent, r.Dependency.Prerequisite = pair[0], pair[1]
		rows = append(rows, r)
	}
	checkpointGraphCheck(t, rows, true)
	cycle := checkpointGraphFixtureRecord("dependency", "cycle")
	cycle.Dependency.Dependent, cycle.Dependency.Prerequisite = "a", "c"
	checkpointGraphCheck(t, append(rows, cycle), false)
	cycle.Dependency.Prerequisite = "missing"
	checkpointGraphCheck(t, append(rows, cycle), false)
	if err := checkpointValidateRecordCut(rows, checkpointContentConfiguration{}, checkpointReadLimits{MaxRecords: 2}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	if err := checkpointValidateRecordCut(checkpointGraphFixture(), checkpointContentConfiguration{}, checkpointReadLimits{MaxBytes: 3000, MaxStringBytes: 1000}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
}
func TestCheckpointGraphParticipantAncestryAndRetainedEpochs(t *testing.T) {
	t.Parallel()
	rows := checkpointGraphFixture()
	p := checkpointGraphFixtureRecord("participant", "child")
	p.Participant = &checkpointParticipantRecord{Ancestry: "recorded", Participant: "child-alias", AgentID: "child-agent", SourceAgentID: "agent-a", RootAgentID: "agent-a", Depth: 1, Current: true}
	rows = append(rows, p)
	checkpointGraphCheck(t, rows, true)
	p.Participant.Depth = 2
	checkpointGraphCheck(t, rows, false)
	p.Participant.Depth, p.Participant.Ancestry, p.Participant.SourceAgentID, p.Participant.RootAgentID = 1, "external", "external-source", "external-root"
	checkpointGraphCheck(t, rows, true)
	p.Participant.Participant = "alice"
	checkpointGraphCheck(t, rows, false)
	p.Participant.Current, p.Participant.Retired = false, true
	checkpointGraphCheck(t, rows, true)
	old := checkpointGraphFixtureRecord("assignment", "retired-aa")
	old.Assignment.Epoch, old.Assignment.Retired = 2, true
	checkpointGraphCheck(t, append(rows, old), true)
}
func TestCheckpointGraphPipelineEvidence(t *testing.T) {
	t.Parallel()
	rows := checkpointGraphFixture()
	checkpointGraphRow(rows, "work").Work.Mode = "pipeline"
	checkpointGraphRow(rows, "aa").Assignment.PipelineStageID = "first"
	checkpointGraphRow(rows, "ab").Assignment.PipelineStageID = "second"
	output := checkpointGraphFixtureRecord("profile", "output-a")
	output.Profile.Kind, output.Profile.WorkID, output.Profile.StageID, output.Profile.AssignmentID, output.Profile.Epoch = "pipeline_output", "work-a", "first", "slot-a", 1
	evidence := checkpointGraphFixtureRecord("profile", "acceptance-a")
	evidence.Profile.Kind, evidence.Profile.WorkID, evidence.Profile.StageID, evidence.Profile.AssignmentID, evidence.Profile.Epoch, evidence.Profile.Phase = "pipeline_acceptance", "work-a", "first", "slot-a", 1, "committed"
	input := checkpointGraphFixtureRecord("profile", "input-b")
	input.Profile.Kind, input.Profile.WorkID, input.Profile.StageID, input.Profile.AssignmentID, input.Profile.Epoch = "pipeline_input", "work-a", "second", "slot-b", 1
	input.Profile.Dependencies = []checkpointPipelineDependency{{WorkID: "work-a", StageID: "first", EdgeID: "edge-a", AssignmentID: "slot-a", AgentID: "agent-a", TaskID: "task-a", Epoch: 1, GraphRevision: 1, EvidenceID: "acceptance-a", EvidenceRevision: 1, OutputID: "output-a", OutputRevision: 1, State: "succeeded", HostAccepted: true}}
	rows = append(rows, output, evidence, input)
	checkpointGraphCheck(t, rows, true)
	other := checkpointFixture("work")
	other.ID, other.Work.WorkID, other.Work.Mode = "other-work", "other-work", "pipeline"
	a := checkpointFixture("assignment")
	*a.Assignment = *checkpointGraphRow(rows, "ab").Assignment
	a.ID, a.Assignment.WorkID, a.Assignment.TaskID = "other-assignment", "other-work", ""
	input.Profile.WorkID = "other-work"
	checkpointGraphCheck(t, append(rows, other, a), false)
	input.Profile.WorkID = "work-a"
	dep := &input.Profile.Dependencies[0]
	dep.EvidenceID = "output-a"
	checkpointGraphCheck(t, rows, false)
	dep.EvidenceID = "acceptance-a"
	for _, phase := range []string{"declared", "pending", "rejected"} {
		evidence.Profile.Phase = phase
		checkpointGraphCheck(t, rows, false)
	}
	evidence.Profile.Phase = "committed"
	for _, kind := range []string{"pipeline_acceptance", "pipeline_branch", "pipeline_seal", "pipeline_skipped"} {
		evidence.Profile.Kind = kind
		checkpointGraphCheck(t, rows, true)
	}
	dep.StageID = "second"
	checkpointGraphCheck(t, rows, false)
	dep.StageID, dep.EvidenceRevision = "first", 2
	checkpointGraphCheck(t, rows, false)
	dep.EvidenceRevision, dep.OutputID = 1, "acceptance-a"
	checkpointGraphCheck(t, rows, false)
	dep.OutputID, dep.TaskID = "output-a", "task-b"
	checkpointGraphCheck(t, rows, false)
	dep.TaskID = "task-a"
	checkpointGraphCheck(t, rows, true)
	if err := checkpointValidateRecordCut(rows, checkpointContentConfiguration{}, checkpointReadLimits{MaxValidationBytes: 1}); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	second := checkpointGraphFixtureRecord("profile", "output-b")
	second.Profile.Kind, second.Profile.WorkID, second.Profile.StageID, second.Profile.AssignmentID, second.Profile.Epoch = "pipeline_output", "work-a", "second", "slot-b", 1
	rows = append(rows, second)
	status := checkpointGraphRow(rows, "status").Status
	status.State, status.Status, status.StageID, status.AssignmentID, status.Epoch, status.OutputID = "committed", "", "second", "slot-b", 1, "output-b"
	checkpointGraphCheck(t, rows, false)
	status.StageID, status.AssignmentID, status.OutputID = "first", "slot-a", "output-a"
	checkpointGraphCheck(t, rows, true)
}
func TestCheckpointGraphDeliveryObligation(t *testing.T) {
	t.Parallel()
	rows := checkpointGraphFixture()
	d := checkpointGraphRow(rows, "delivery").Delivery
	d.Mode, d.State, d.Claimed, d.TaskID, d.ObligationID = "turn", "running", true, "task-b", "physical-b"
	checkpointGraphCheck(t, rows, false)
	p := checkpointGraphFixtureRecord("physical", "physical-b")
	p.Physical = &checkpointPhysicalRecord{WorkID: "work-a", AssignmentID: "slot-b", Epoch: 1, Participant: "bob", AgentID: "agent-b", TaskID: "task-b", Owner: "delivery", Kind: "native", Phase: "accepted", Accepted: true, Acceptance: "accepted", Effects: "unknown", Accounting: "pending", Error: checkpointSafeError{Category: "none"}}
	rows = append(rows, p)
	checkpointGraphCheck(t, rows, true)
	d.ObligationID = "report-a"
	checkpointGraphCheck(t, rows, false)
	d.ObligationID = "physical-b"
	p.Physical.WorkID, p.Physical.TaskID = "other-work", "other-task"
	other := checkpointFixture("work")
	other.ID, other.Work.WorkID = "other-work", "other-work"
	a := checkpointGraphFixtureRecord("assignment", "other-slot")
	*a.Assignment = *checkpointGraphRow(rows, "ab").Assignment
	a.Assignment.WorkID, a.Assignment.TaskID = "other-work", "other-task"
	checkpointGraphCheck(t, append(rows, other, a), false)
	p.Physical.WorkID, p.Physical.TaskID = "work-a", "task-followup"
	checkpointGraphCheck(t, rows, false)
	d.Mode, d.State, d.Claimed, d.TaskID = "", "approved", false, ""
	p.Physical.TaskID, p.Physical.Accepted, p.Physical.Acceptance, p.Physical.Phase = "", false, "not_accepted", "reserved"
	checkpointGraphCheck(t, rows, true)
	p.Physical.Participant, p.Physical.AgentID, p.Physical.AssignmentID = "alice", "agent-a", "slot-a"
	checkpointGraphCheck(t, rows, false)
}
func checkpointGraphReplacementFixture(committed bool) graphRows {
	rows := checkpointGraphFixture()
	r := checkpointGraphRow(rows, "replacement").Replacement
	r.RequestID, r.Revision = "replacement-request", checkpointOwnerRevision{State: 1, Membership: 1}
	d := checkpointGraphFixtureRecord("decision", "replacement-decision")
	d.Decision.RequestID, d.Decision.RootID, d.Decision.ProposalID = r.RequestID, r.RequestID, r.OriginalRequestID
	d.Decision.DecisionID, d.Decision.WorkID, d.Decision.Kind, d.Decision.State, d.Decision.Applied, d.Decision.Expected = "replace-result", "", "replace", "replace", true, r.Revision
	rows = append(rows, d)
	if committed {
		old := checkpointGraphRow(rows, "pa").Participant
		old.Current, old.Retired = false, true
		p := checkpointFixture("participant")
		p.ID, p.Participant.AgentID = "candidate", "agent-c"
		a := checkpointFixture("assignment")
		a.ID, a.Assignment.AgentID, a.Assignment.Epoch = "new-assignment", "agent-c", 2
		checkpointGraphRow(rows, "aa").Assignment.Retired = true
		checkpointGraphRow(rows, "work").Work.OwnerRevision = 2
		r.State, r.Applied, r.FactoryReturned, r.Validated = "committed", true, true, true
		r.CandidateAgentID, r.DecisionID = "agent-c", "replace-result"
		r.Assignments = []checkpointReplacementAssignment{{WorkID: "work-a", AssignmentID: "slot-a", Revision: 1, Epoch: 1}}
		rows = append(rows, p, a)
	}
	return rows
}
func TestCheckpointGraphReplacementCuts(t *testing.T) {
	t.Parallel()
	pending := checkpointGraphReplacementFixture(false)
	checkpointGraphCheck(t, pending, true)
	d := checkpointGraphRow(pending, "replacement-decision").Decision
	d.Kind, d.State, d.Applied, d.DecisionID = "request", "pending", false, ""
	checkpointGraphCheck(t, pending, true)
	checkpointGraphCheck(t, checkpointGraphReplacementFixture(true), true)
	for _, field := range []string{"original", "preparation"} {
		rows := checkpointGraphReplacementFixture(false)
		duplicate := checkpointGraphFixtureRecord("replacement", "duplicate-replacement")
		if field == "original" {
			duplicate.Replacement.RequestID = "different-preparation"
		} else {
			duplicate.Replacement.RequestID, duplicate.Replacement.OriginalRequestID = "replacement-request", "different-original"
		}
		checkpointGraphCheck(t, append(rows, duplicate), false)
	}
	checkpointGraphMutations(t, func() graphRows { return checkpointGraphReplacementFixture(true) }, map[string]func(graphRows){
		"unrelated_decision":  func(r graphRows) { checkpointGraphRow(r, "replacement").Replacement.DecisionID = "decision-a" },
		"original_request":    func(r graphRows) { checkpointGraphRow(r, "replacement-decision").Decision.ProposalID = "proposal-a" },
		"preparation_request": func(r graphRows) { checkpointGraphRow(r, "replacement-decision").Decision.RequestID = "request-a" },
		"expected_revision":   func(r graphRows) { checkpointGraphRow(r, "replacement-decision").Decision.Expected.State++ },
		"wrong_root":          func(r graphRows) { checkpointGraphRow(r, "replacement-decision").Decision.RootID = "request-a" },
		"not_applied":         func(r graphRows) { checkpointGraphRow(r, "replacement-decision").Decision.Applied = false },
		"wrong_kind": func(r graphRows) {
			d := checkpointGraphRow(r, "replacement-decision").Decision
			d.Kind, d.WorkID, d.ProposalID = "accept", "work-a", "proposal-a"
		},
		"future_revision": func(r graphRows) { checkpointGraphRow(r, "replacement").Replacement.Assignments[0].Revision = 3 },
		"wrong_epoch":     func(r graphRows) { checkpointGraphRow(r, "replacement").Replacement.Assignments[0].Epoch = 2 },
	})
}
func TestCheckpointGraphDeliveryAuthorization(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		owner, kind, state, purpose string
		applied, want               bool
	}{
		{"coordinator", "accept", "applied", "", true, true},
		{"peer", "approve", "approved", "", true, true},
		{"peer", "redirect", "applied", "", true, true},
		{"coordinator", "redirect", "redirect", "", true, true},
		{"coordinator", "revise", "revise", "repair", true, true},
		// Effective recipient facts; raw request_repair projection still needs capture enrichment.
		{"coordinator", "request_repair", "request_repair", "repair", true, true},
		{"coordinator", "accept", "decision_rejected", "", false, false},
		{"coordinator", "accept", "failed", "", true, false},
		{"coordinator", "reject", "applied", "", true, false},
		{"coordinator", "stop", "stop", "", true, false},
		{"ownership", "transaction", "applied", "", true, false},
		{"coordinator", "revise", "revise", "", true, false},
	} {
		for mode, rows := range []graphRows{checkpointGraphFixture(), checkpointGraphPipelineFixture()} {
			t.Run(fmt.Sprintf("%s/%s/%s/mode%d", c.owner, c.kind, c.state, mode), func(t *testing.T) {
				d, v := checkpointGraphRow(rows, "decision-record").Decision, checkpointGraphRow(rows, "delivery").Delivery
				d.Owner, d.Kind, d.State, d.Applied, v.Purpose = c.owner, c.kind, c.state, c.applied, c.purpose
				if c.purpose == "repair" {
					v.Recipient = v.Sender
					d.Recipients = []checkpointRecipient{v.Sender}
				}
				checkpointGraphCheck(t, rows, c.want)
				if c.want {
					proposal := d.ProposalID
					d.ProposalID, v.ProposalID = "", ""
					checkpointGraphCheck(t, rows, false)
					d.ProposalID, v.ProposalID = proposal, proposal
				}
				if mode == 1 && c.want {
					p := checkpointGraphRow(rows, "proposal").Proposal
					p.Candidates[0].AssignmentID = "slot-a"
					checkpointGraphCheck(t, rows, false)
					p.Candidates[0].AssignmentID = "slot-b"
				}
				if c.want && c.purpose == "" {
					alternate := checkpointFixture("assignment")
					*alternate.Assignment = *checkpointGraphRow(rows, "ab").Assignment
					alternate.ID, alternate.Assignment.Epoch, alternate.Assignment.TaskID = "next-b", 2, ""
					d.Recipients[0].Epoch, v.Recipient.Epoch = 2, 2
					checkpointGraphCheck(t, append(rows, alternate), c.kind == "redirect")
					d.Recipients, v.Recipient = []checkpointRecipient{v.Sender}, v.Sender
					checkpointGraphCheck(t, rows, c.kind == "redirect" && checkpointGraphRow(rows, "work").Work.Mode != "pipeline")
				}
			})
		}
	}
}
func TestCheckpointGraphRetainedTimerGenerations(t *testing.T) {
	t.Parallel()
	for i, kind := range []string{"ping", "handler"} {
		rows := checkpointGraphFixture()
		v := checkpointGraphRow(rows, "timer").Timer
		v.Generation, v.Physical = 2, true
		if i == 0 {
			v.PingIDs = []string{"obligation"}
		} else {
			v.EscalationIDs = []string{"obligation"}
		}
		p := checkpointGraphFixtureRecord("physical", "obligation")
		p.Physical.WorkID, p.Physical.Participant, p.Physical.AgentID, p.Physical.Owner, p.Physical.Kind = v.WorkID, v.Participant, v.AgentID, "liveness", kind
		p.Physical.Phase, p.Physical.Returned = "running", false
		if kind == "ping" {
			p.Physical.Accepted, p.Physical.Acceptance, p.Physical.TaskID = true, "accepted", "ping-task"
		}
		rows = append(rows, p)
		for _, generation := range []uint64{1, 2, 3, 0} {
			p.Physical.Generation = generation
			checkpointGraphCheck(t, rows, generation > 0 && generation <= v.Generation)
		}
		p.Physical.Generation, p.Physical.Returned = 1, true
		checkpointGraphCheck(t, rows, false)
		p.Physical.Returned, p.Physical.Accepted, p.Physical.Acceptance, p.Physical.TaskID = false, false, "unknown", ""
		checkpointGraphCheck(t, rows, kind != "ping")
		p.Physical.Kind = "native"
		checkpointGraphCheck(t, rows, false)
	}
}
