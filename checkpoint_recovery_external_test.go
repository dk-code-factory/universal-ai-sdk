package agents_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/examples/collaboration/recovery/recipe"
)

type publicProfileBackend struct{ calls atomic.Int32 }

func (b *publicProfileBackend) Run(context.Context, agents.Request, func(agents.Event)) (agents.Response, error) {
	b.calls.Add(1)
	return agents.Response{Text: "actual fresh result"}, nil
}

func TestCheckpointPublicRecoveryRecipe(t *testing.T) {
	t.Parallel()
	for _, bridge := range []bool{false, true} {
		for _, content := range []bool{false, true} {
			t.Run(fmt.Sprintf("bridge=%t/content=%t", bridge, content), func(t *testing.T) {
				e, err := recipe.Run(context.Background(), bridge, content)
				if err != nil {
					t.Fatal(err)
				}
				if e.OldCalls != 1 || e.FreshCalls != 1 || e.OldLedger != 1 || e.FreshLedger != 1 || !e.BorrowedOpen || e.ContentIncluded != content || e.Confirmed {
					t.Fatal("public recovery changed execution, ownership, content or durability", e)
				}
			})
		}
	}
}

func TestCheckpointPublicInstalledProfiles(t *testing.T) {
	t.Parallel()
	for _, profile := range []string{"room", "connection", "pipeline"} {
		for _, bridge := range []bool{false, true} {
			for _, content := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/bridge=%t/content=%t", profile, bridge, content), func(t *testing.T) {
					publicInstalledProfile(t, profile, bridge, content)
				})
			}
		}
	}
}

func publicInstalledProfile(t *testing.T, profile string, generic, content bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	var cores []*agents.Collaboration
	var teams []*agents.Orchestrator
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			for _, h := range cores {
				_ = h.Close()
			}
			for _, team := range teams {
				_ = team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("public profile cleanup timed out")
		}
	})
	hostRefusal := errors.New("host has not accepted stage evidence")
	policies := []agents.CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "host.status", Version: "v1"}}
	options := agents.CheckpointCollaborationOptions{CollaborationOptions: agents.CollaborationOptions{
		Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision)},
		AssignedWork: &agents.AssignedWorkOptions{StatusPolicy: func(_ context.Context, _ agents.WorkReport, s agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
			return agents.WorkStatusDecision{Revision: s.Revision}, nil // No success authority is synthesized.
		}},
	}}
	aliases := []string{"a"}
	operations := agents.RoomOperations()
	switch profile {
	case "room":
		options.Room = &agents.CollaborationRoomOptions{Required: []agents.RoomParticipantRequirement{{Participant: "a"}}}
	case "connection":
		aliases, operations = []string{"a", "b"}, agents.ConnectionOperations()
		options.Connection = &agents.CollaborationConnectionOptions{Participants: [2]string{"a", "b"}}
	case "pipeline":
		options.AssignedWork = nil
		text := agents.PipelineValueContract{Kind: agents.PipelineText, MaxBytes: 128}
		graph, err := agents.CompilePipelineGraph(agents.PipelineGraph{Input: text, Stages: []agents.PipelineStage{{
			ID: "inspect", Participant: "a", Responsibility: "inspect approved input",
			Input:  agents.PipelineInputTransform{Mode: agents.PipelineIdentity, IncludeRoot: true, Output: text},
			Output: text, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal},
		}}})
		if err != nil {
			t.Fatal(err)
		}
		options.Pipeline = &agents.CollaborationPipelineOptions{Graph: graph, StatusPolicy: func(_ context.Context, _ agents.PipelineWorkReport, s agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
			return agents.PipelineStatusDecision{Revision: s.Revision}, hostRefusal // Host withholds stage acceptance.
		}}
		policies = []agents.CheckpointPolicyRequirement{{Kind: "pipeline_status", HostID: "host.pipeline", Version: "v1"}}
	}
	options.Journal = &agents.CheckpointJournalOptions{PolicyRequirements: policies}
	if content {
		options.Journal.Content.Policy.Categories = []string{"work_messages"}
		// Reserve worst-case escaped policy return/work images within record bytes.
		options.Journal.Content.WorkMessages.MaxBytes = 2048
		options.Journal.Content.Reports.MaxBytes = 4096
	}
	old, err := agents.NewCheckpointCollaboration(ctx, options) // Actual installed common pattern owners.
	if err != nil {
		t.Fatal(err)
	}
	cores = append(cores, old)
	backend := &publicProfileBackend{}
	start := func(h *agents.Collaboration, alias string) *agents.Agent {
		t.Helper()
		bridge, err := agents.NewCollaborationBridge(operations...)
		if err != nil {
			t.Fatal(err)
		}
		tools := []agents.Tool{bridge.Tool()}
		if !generic {
			tools, err = h.Tools(alias, operations...)
			if err != nil {
				t.Fatal(err)
			}
		}
		team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"same-name": {Provider: agents.Codex, Tools: tools}}})
		if err != nil {
			t.Fatal(err)
		}
		teams = append(teams, team)
		a, err := team.Start(ctx, "same-name")
		if err == nil && generic {
			err = bridge.Bind(h, alias, a)
		}
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	for _, alias := range aliases {
		if err := old.Attach(alias, start(old, alias)); err != nil {
			t.Fatal(err)
		}
	}
	source, err := old.CaptureCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []struct{ from, to string }{{`"major":1`, `"major":2`}, {`"profile":"collaboration-state-v1"`, `"profile":"unsupported-v2"`}} {
		if _, err := agents.ReadCheckpoint(bytes.NewReader(bytes.Replace(source.Bytes(), []byte(mutation.from), []byte(mutation.to), 1)), agents.CheckpointReadLimits{}); !errors.Is(err, agents.ErrCheckpointUnsupported) {
			t.Fatal("unsupported version/profile accepted", err)
		}
	}
	assigned, pipeline := make(chan agents.AssignedWork, 1), make(chan agents.PipelineWork, 1)
	options.Journal = nil // Recovery inherits source journal/content ceilings.
	if options.Pipeline != nil {
		options.Pipeline.Work = pipeline
	} else {
		options.AssignedWork.Work = assigned
	}
	configuration := agents.NewCheckpointRecoveryConfiguration(options, agents.SupervisorOptions{})
	request := agents.CheckpointPreparationRequest{ID: "public-profile", Source: source, AllowUnconfirmed: true, Policies: policies}
	bad := request
	bad.Policies = append([]agents.CheckpointPolicyRequirement(nil), policies...)
	bad.Policies[0].Version = "v2"
	var rejected agents.CheckpointPreparation
	if h, _, err := rejected.PrepareRecovery(ctx, bad, configuration); err == nil || h != nil {
		t.Fatal("unsupported host semantic version accepted", err)
	}
	var preparation agents.CheckpointPreparation
	h, prepared, err := preparation.PrepareRecovery(ctx, request, configuration)
	if err != nil {
		t.Fatal(err)
	}
	cores = append(cores, h)
	var bindings []agents.CheckpointBinding
	for _, participant := range old.Snapshot().Participants {
		bindings = append(bindings, agents.CheckpointBinding{Participant: participant.Participant, SourceAgentID: participant.AgentID, Agent: start(h, participant.Participant)})
	}
	approve := func(context.Context, agents.CheckpointReservationView) error { return nil }
	r, err := preparation.ReserveCandidates(ctx, agents.CheckpointReservationRequest{ID: "cohort", Preparation: prepared, Bindings: bindings, ValidateRecovery: approve, ValidateGrants: approve, ValidateProfile: approve})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if err = r.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	authority := agents.NewCheckpointRecoveryAuthority(func(context.Context, agents.CheckpointReservationView) (agents.CheckpointRecoveryExclusion, error) {
		finished := make(chan error, 1)
		go func() { finished <- old.Close() }()
		select {
		case err := <-finished:
			return agents.CheckpointRecoveryExclusion{Context: ctx, Release: func() {}}, err
		case <-ctx.Done():
			return agents.CheckpointRecoveryExclusion{}, ctx.Err()
		}
	})
	if _, err = r.Resume(ctx, agents.CheckpointResumeRequest{ID: "resume", Preparation: prepared, Bindings: bindings, Policies: policies, Configuration: configuration, Authority: authority}); err != nil {
		t.Fatal(err)
	}
	if !h.Snapshot().Room.Ready || !reflect.DeepEqual(h.Snapshot().Room.Required, old.Snapshot().Room.Required) || backend.calls.Load() != 0 {
		t.Fatal("installed requirements changed or recovery executed native work", h.Snapshot().Room, old.Snapshot().Room, backend.calls.Load())
	}
	if profile == "pipeline" {
		pipeline <- agents.PipelineWork{ID: "new-root", Goal: "fresh graph", Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "fresh root"}}
	} else {
		work := agents.AssignedWork{ID: "new-root", Goal: "fresh goal"}
		for _, alias := range aliases {
			work.Assignments = append(work.Assignments, agents.WorkAssignment{Participant: alias, Responsibility: "inspect"})
		}
		assigned <- work
	}
	select {
	case admission := <-h.AssignedAdmissions():
		if !admission.Admitted {
			t.Fatal(admission.Err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if profile == "pipeline" {
		// Admission publishes the graph's stage binding before the engine's
		// next advance creates transform evidence. Inspect that binding now.
		rows := h.PipelineSnapshot()
		if len(rows) != 1 || len(rows[0].Assignments) != 1 || rows[0].Assignments[0].PipelineStageID != "inspect" {
			t.Fatal("installed graph was not used for fresh admission", rows)
		}
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		s := h.Snapshot()
		complete := len(s.AssignedWork[0].Assignments) == len(aliases)
		for _, assignment := range s.AssignedWork[0].Assignments {
			complete = complete && assignment.Outcome != nil
		}
		for _, execution := range s.WorkOwnership.Executions {
			complete = complete && execution.Settled
		}
		if complete {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("fresh profile work did not execute", ctx.Err(), h.Err())
		}
	}
	if profile == "pipeline" {
		// Actual native return requires a committed transform. Verify the
		// installed graph's exact stage and input after that execution barrier.
		rows := h.PipelineSnapshot()
		if len(rows) != 1 || len(rows[0].Assignments) != 1 {
			t.Fatal("fresh pipeline work or stage binding disappeared", rows)
		}
		transforms := 0
		for _, record := range rows[0].Pipeline {
			if record.Kind != "transform" {
				continue
			}
			transforms++
			if record.StageID != "inspect" || record.State != "committed" || record.Err != nil || record.Value.Kind != agents.PipelineText || record.Value.Text != "fresh root" || record.WorkID != "new-root" || record.AssignmentID != rows[0].Assignments[0].AssignmentID {
				t.Fatal("installed graph transform did not drive fresh execution", record)
			}
		}
		if transforms != 1 {
			t.Fatal("installed graph transform evidence missing or duplicated", rows)
		}
		select {
		case result := <-h.WorkStatusResults():
			if result.State != "rejected" || !errors.Is(result.Err, hostRefusal) {
				t.Fatal("host stage refusal was not retained", result)
			}
		case <-ctx.Done():
			t.Fatal("stage policy did not settle", ctx.Err(), h.PipelineSnapshot())
		}
	}
	settled := h.Snapshot().AssignedWork[0]
	if settled.Status != agents.WorkPending || settled.Settled || settled.Err != nil || backend.calls.Load() != int32(len(aliases)) {
		t.Fatal("native evidence inferred host completion", settled, h.PipelineSnapshot(), h.Err())
	}
	for i, assignment := range settled.Assignments {
		if assignment.Outcome.Err != nil || assignment.Outcome.Result.TaskID == "" || len(teams[len(aliases)+i].Ledger().Entries()) != 1 {
			t.Fatal("actual native return/accounting missing", assignment)
		}
	}
	if _, err := h.CaptureCheckpoint(ctx); err != nil {
		t.Fatal("restored profile cannot be captured", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- h.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("recovered profile Close timed out", ctx.Err())
	}
	if err := h.Err(); err != nil {
		t.Fatal(err)
	}
	for _, binding := range bindings {
		if binding.Agent.Status().Closed {
			t.Fatal("profile closed borrowed agent")
		}
	}
}
