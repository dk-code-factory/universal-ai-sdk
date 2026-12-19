package collab_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/internal/collabfixture"
)

// The adapter owns construction and caller inputs only. Every observation below
// is an original SDK channel or copied public SDK record, never computed status.
type conformancePattern interface {
	Core() *agents.Collaboration
	ID() string
	Attach(string, *agents.Agent) error
	Detach(string) error
	Tools(string, ...agents.CollaborationOperation) ([]agents.Tool, error)
	Bind(*agents.CollaborationBridge, string, *agents.Agent) error
	Admissions() <-chan agents.AssignedWorkAdmission
	Outcomes() <-chan agents.AssignedWorkOutcome
	Events() <-chan agents.Event
	Done() <-chan struct{}
	Err() error
	Snapshot() agents.CollaborationSnapshot
	Stop() error
	Close() error
}
type conformanceSettings struct {
	PipelineGraph       *agents.PipelineGraph
	PipelineStagePolicy bool
	PipelinePolicy      func(context.Context, agents.PipelineWorkReport, agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error)
	ParticipantSchema   map[string]any
	ConnectionRecipe    *agents.ReviewReviseOptions
	NilWork             bool
	Supervisor          bool
	SameNames           bool
	Common              agents.CollaborationOptions
	Members             []string
	Groups              []agents.PeerGroup
	MaxAdmittedWork     int
	MaxElapsed          time.Duration
}
type conformanceInput struct {
	SendPipeline func(context.Context, agents.PipelineWork) error
	Send         func(context.Context, agents.AssignedWork) error
	Seal         func()
	Buffered     func() int
	Control      chan agents.CollaborationControl
}
type conformanceFactory struct {
	Name              string
	Bounded, Prebound bool
	Pipeline          bool
	Operations        func() []agents.CollaborationOperation
	SeedSettings      func(*conformanceSettings)
	Work              func(string, string) agents.AssignedWork
	Pair              *[2]string
	New               func(context.Context, conformanceSettings) (conformancePattern, conformanceInput, error)
}

type conformanceCommand struct {
	operation string
	input     any
	response  agents.Response
	err       error
	finish    bool
	event     *agents.Event
	reply     chan conformanceReply
}
type conformanceReply struct {
	value any
	err   error
}

// A turn exposes identities and a bounded command port. Only the Script's stack
// retains Run ctx/request/tools; operations execute there, synchronously.
type conformanceTurn struct {
	call       collabfixture.Call
	commands   chan conformanceCommand
	supervisor agents.SupervisorRequest
	delivery   agents.PeerDelivery
	pipeline   struct {
		StageID, AssignmentID, Goal string
		Epoch                       uint64
		Input                       agents.PipelineValue
	}
}
type conformanceBackend struct {
	*collabfixture.Backend
	mu         sync.Mutex
	running    map[string]int
	maxRunning map[string]int
	closes     map[string]int
}

func (b *conformanceBackend) CloseAgent(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closes[id]++
	return nil
}
func (b *conformanceBackend) closeCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, v := range b.closes {
		n += v
	}
	return n
}

type conformanceFixture struct {
	bridge     *agents.CollaborationBridge
	supervisor *agents.Agent
	ctx        context.Context
	cancel     context.CancelFunc
	pattern    conformancePattern
	input      conformanceInput
	backend    *conformanceBackend
	teams      []*agents.Orchestrator
	owners     []*agents.Agent
	members    map[string]*agents.Agent
	turns      chan conformanceTurn
	proposals  chan agents.WorkStatusProposal
	decisions  chan agents.CoordinatorDecision
	clock      *agents.ManualCollaborationClock
	barriers   []*collabfixture.Barrier
	// Only task.queued identities, copied by a cancellation-aware observer.
	queued  chan agents.Event
	factory conformanceFactory
}
type conformanceConfigure func(*conformanceSettings, *agents.Options)

func conformanceNew(t *testing.T, factory conformanceFactory, adjust conformanceConfigure) *conformanceFixture {
	t.Helper()
	// This bounds fixture setup and execution under race instrumentation and
	// parallel package load. SDK lifetime assertions use the manual clock below.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	f := &conformanceFixture{ctx: ctx, cancel: cancel, factory: factory, members: map[string]*agents.Agent{}, turns: make(chan conformanceTurn, 64), queued: make(chan agents.Event, 256), proposals: make(chan agents.WorkStatusProposal, 64), decisions: make(chan agents.CoordinatorDecision, 64)}
	f.backend = &conformanceBackend{running: map[string]int{}, maxRunning: map[string]int{}, closes: map[string]int{}}
	// Register before acquiring anything else. Every fatal path cancels/releases
	// before Close. Retain strong Agent owners through actual terminal accounting.
	t.Cleanup(func() {
		cancel()
		for _, b := range f.barriers {
			b.Release()
		}
		finished := make(chan struct{})
		go func() {
			if f.pattern != nil {
				_ = f.pattern.Close()
			}
			for _, team := range f.teams {
				_ = team.Close()
			}
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(15 * time.Second):
			t.Error("conformance owner cleanup deadline")
		}
		runtime.KeepAlive(f.owners)
	})
	var err error
	f.clock, err = agents.NewManualCollaborationClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	f.backend.Backend, err = collabfixture.NewBackend(128, func(ctx context.Context, r agents.Request, emit func(agents.Event)) (agents.Response, error) {
		f.backend.mu.Lock()
		f.backend.running[r.AgentID]++
		if f.backend.running[r.AgentID] > f.backend.maxRunning[r.AgentID] {
			f.backend.maxRunning[r.AgentID] = f.backend.running[r.AgentID]
		}
		f.backend.mu.Unlock()
		defer func() { f.backend.mu.Lock(); f.backend.running[r.AgentID]--; f.backend.mu.Unlock() }()
		turn := conformanceTurn{call: collabfixture.Call{Correlation: r.Correlation, AgentID: r.AgentID, TaskID: r.TaskID}, commands: make(chan conformanceCommand, 4)}
		_ = json.Unmarshal([]byte(r.Prompt), &turn.pipeline)
		if r.Participant != "coordinator" && json.Valid([]byte(r.Prompt)) {
			_ = json.Unmarshal([]byte(r.Prompt), &turn.delivery)
		}
		if r.Participant == "coordinator" {
			if e := json.Unmarshal([]byte(r.Prompt), &turn.supervisor); e != nil {
				return agents.Response{}, e
			}
		}
		select {
		case f.turns <- turn:
		case <-ctx.Done():
			return agents.Response{Text: "incurred partial"}, ctx.Err()
		}
		for {
			select {
			case <-ctx.Done():
				return agents.Response{Text: "incurred partial"}, ctx.Err()
			case cmd := <-turn.commands:
				if cmd.finish {
					return cmd.response, cmd.err
				}
				if cmd.event != nil {
					emit(*cmd.event)
					cmd.reply <- conformanceReply{}
					continue
				}
				data, e := json.Marshal(cmd.input)
				if e != nil {
					cmd.reply <- conformanceReply{err: e}
					continue
				}
				name := "collaboration_" + cmd.operation
				for _, tool := range r.Agent.Tools {
					if tool.Name == "collaboration" {
						name = "collaboration"
						data, e = json.Marshal(map[string]any{"operation": cmd.operation, "input": cmd.input})
						break
					}
				}
				if e != nil {
					cmd.reply <- conformanceReply{err: e}
					continue
				}
				v, e := collabfixture.ExecuteTool(ctx, r, name, data)
				cmd.reply <- conformanceReply{v, e}
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	settings := conformanceSettings{Members: []string{"a", "b"}, MaxAdmittedWork: 16, MaxElapsed: time.Hour, Common: agents.CollaborationOptions{MaxWork: 32, EventCapacity: 2048, AdmissionCapacity: 64, OutcomeCapacity: 64, Limits: &agents.CollaborationLimits{Clock: f.clock}, Coordinator: &agents.CoordinatorOptions{Decisions: f.decisions, Clock: f.clock, RequestCapacity: 64, ResultCapacity: 64}, AssignedWork: &agents.AssignedWorkOptions{Proposals: f.proposals, ResultCapacity: 64, StatusPolicy: func(_ context.Context, r agents.WorkReport, s agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: s.Revision}
		if r.Host && r.Proposal.Key == "accept" {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}}
	options := agents.Options{Backend: f.backend, Concurrency: 2, ProviderConcurrency: map[agents.Provider]int{agents.Codex: 2}, QueueCapacity: 32, OnEvent: func(e agents.Event) {
		if e.Type == "task.queued" {
			select {
			case f.queued <- e:
			case <-ctx.Done():
			}
		}
	}}
	if factory.SeedSettings != nil {
		factory.SeedSettings(&settings)
	}
	if adjust != nil {
		adjust(&settings, &options)
	}
	// Common authority cases refuse automatic stage acceptance explicitly. Graph
	// cases install their own stage policy. This does not consume an SDK output.
	if factory.Pipeline && !settings.PipelineStagePolicy && settings.Common.AssignedWork != nil && settings.Common.AssignedWork.StatusPolicy != nil {
		policy := settings.Common.AssignedWork.StatusPolicy
		settings.PipelinePolicy = func(ctx context.Context, r agents.PipelineWorkReport, w agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
			if r.Stage != nil {
				return agents.PipelineStatusDecision{Revision: w.Revision}, errConformanceStageRefused
			}
			d, err := policy(ctx, r.WorkReport, w.AssignedWorkSnapshot)
			return agents.PipelineStatusDecision{Revision: d.Revision, Status: d.Status, Reason: d.Reason}, err
		}
	}
	operations := factory.Operations()
	bridge, e := agents.NewCollaborationBridge(operations...)
	if e != nil {
		t.Fatal(e)
	}
	f.bridge = bridge
	if factory.Prebound {
		f.pattern, f.input, err = factory.New(ctx, settings)
		if err != nil {
			t.Fatal(err)
		}
	}
	options.Agents = map[string]agents.AgentConfig{}
	for _, alias := range settings.Members {
		tools := []agents.Tool{bridge.Tool()}
		name := "same"
		if factory.Prebound {
			name = alias
			tools, err = f.pattern.Tools(alias, operations...)
			if err != nil {
				t.Fatal(err)
			}
		}
		options.Agents[name] = agents.AgentConfig{Provider: agents.Codex, Tools: tools, StreamOutput: true, OutputSchema: settings.ParticipantSchema}
	}
	if settings.Supervisor {
		options.Agents["supervisor"] = agents.AgentConfig{Provider: agents.Codex, OutputSchema: agents.CoordinatorOutputSchema()}
	}
	var team *agents.Orchestrator
	if settings.SameNames && factory.Prebound {
		for _, alias := range settings.Members {
			local := options
			local.Agents = map[string]agents.AgentConfig{"same": options.Agents[alias]}
			owned, e := agents.New(local)
			if e != nil {
				t.Fatal(e)
			}
			f.teams = append(f.teams, owned)
			a, e := owned.Start(ctx, "same")
			if e != nil {
				t.Fatal(e)
			}
			f.owners = append(f.owners, a)
			f.members[alias] = a
		}
	} else {
		var e error
		team, e = agents.New(options)
		if e != nil {
			t.Fatal(e)
		}
		f.teams = append(f.teams, team)
		for _, alias := range settings.Members {
			name := "same"
			if factory.Prebound {
				name = alias
			}
			a, e := team.Start(ctx, name)
			if e != nil {
				t.Fatal(e)
			}
			f.owners = append(f.owners, a)
			f.members[alias] = a
		}
	}
	if settings.Supervisor {
		a, e := team.Start(ctx, "supervisor")
		if e != nil {
			t.Fatal(e)
		}
		f.supervisor = a
		f.owners = append(f.owners, a)
	}
	if !factory.Prebound {
		f.pattern, f.input, err = factory.New(ctx, settings)
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, alias := range settings.Members {
		a := f.members[alias]
		if !factory.Prebound {
			if e := f.pattern.Bind(bridge, alias, a); e != nil {
				t.Fatal(e)
			}
		}
		if e := f.pattern.Attach(alias, a); e != nil {
			t.Fatal(e)
		}
	}
	return f
}
func conformanceReceive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("early SDK output closure")
		}
		return v
	case <-ctx.Done():
		t.Fatal("conformance receive deadline", ctx.Err())
	}
	var z T
	return z
}

// Done and output closure are separate promises under test. Use an independent
// local deadline so an output left open fails here even after Done closes.
func conformanceDrainClosed[T any](t *testing.T, name string, ch <-chan T) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	count := 0
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return count
			}
			count++
		case <-ctx.Done():
			t.Fatal("SDK output closure deadline", name, ctx.Err())
		}
	}
}

func conformanceWait(t *testing.T, ctx context.Context, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal("conformance settlement deadline", ctx.Err())
	}
}

// Public synchronized snapshot predicates are observations; polling neither
// advances SDK time nor establishes ordering between independent native turns.
func conformanceObserve(t *testing.T, f *conformanceFixture, p func(agents.CollaborationSnapshot) bool) agents.CollaborationSnapshot {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		s := f.pattern.Snapshot()
		if p(s) {
			return s
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("public observation deadline", s, f.ctx.Err())
		case <-ticker.C:
		}
	}
}
func conformanceWork(id string, aliases ...string) agents.AssignedWork {
	w := agents.AssignedWork{ID: id, Goal: "implement and review"}
	for _, a := range aliases {
		w.Assignments = append(w.Assignments, agents.WorkAssignment{Participant: a, Responsibility: "verify evidence"})
	}
	return w
}
func conformanceSubmit(t *testing.T, f *conformanceFixture, w agents.AssignedWork) agents.AssignedWorkAdmission {
	t.Helper()
	if e := f.input.Send(f.ctx, w); e != nil {
		t.Fatal(e)
	}
	return conformanceReceive(t, f.ctx, f.pattern.Admissions())
}
func conformanceAdmit(t *testing.T, f *conformanceFixture, w agents.AssignedWork) {
	t.Helper()
	a := conformanceSubmit(t, f, w)
	if !a.Admitted || a.WorkID != w.ID || a.CollaborationID != f.pattern.ID() {
		t.Fatal("admission", a)
	}
}
func conformanceFind(s agents.CollaborationSnapshot, id string) agents.AssignedWorkSnapshot {
	for _, w := range s.AssignedWork {
		if w.WorkID == id {
			return w
		}
	}
	return agents.AssignedWorkSnapshot{}
}
func conformanceState(t *testing.T, f *conformanceFixture, id string) agents.AssignedWorkSnapshot {
	t.Helper()
	w := conformanceFind(f.pattern.Snapshot(), id)
	if w.WorkID == "" {
		t.Fatal("missing public work", id)
	}
	return w
}
func conformanceInvoke(t *testing.T, f *conformanceFixture, turn conformanceTurn, op string, input any) (any, error) {
	t.Helper()
	reply := make(chan conformanceReply, 1)
	select {
	case turn.commands <- conformanceCommand{operation: op, input: input, reply: reply}:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	r := conformanceReceive(t, f.ctx, reply)
	return r.value, r.err
}
func conformanceFinish(t *testing.T, f *conformanceFixture, turn conformanceTurn, response agents.Response, err error) {
	t.Helper()
	select {
	case turn.commands <- conformanceCommand{finish: true, response: response, err: err}:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
}
func conformanceNative(t *testing.T, f *conformanceFixture, turn conformanceTurn) {
	conformanceFinish(t, f, turn, agents.Response{Text: "native answer"}, nil)
}
func conformanceAccept(t *testing.T, f *conformanceFixture, id string) {
	t.Helper()
	if f.factory.Pipeline {
		conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
			w := conformancePipelineState(f, id)
			for _, a := range w.Assignments {
				if a.Outcome != nil && !a.Retired {
					processed := false
					for _, r := range w.StageReports {
						if r.Stage != nil && r.AssignmentID == a.AssignmentID && r.Epoch == a.Epoch {
							for _, v := range w.Results {
								if v.ReportID == r.ID && v.State != "pending" {
									processed = true
								}
							}
						}
					}
					if !processed {
						return false
					}
				}
			}
			return true
		})
		// A graph that has all stage dispositions also creates its own final host
		// policy report. Observe its actual return before proposing another exact
		// revision; simultaneous independent reports are intentionally stale.
		w := conformancePipelineState(f, id)
		allBranches := len(w.Assignments) > 0
		for _, a := range w.Assignments {
			if conformancePipelineRecord(w, a.PipelineStageID, "branch").ID == "" && conformancePipelineRecord(w, a.PipelineStageID, "skipped").ID == "" {
				allBranches = false
			}
		}
		if allBranches {
			conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
				w := conformancePipelineState(f, id)
				for _, r := range w.Reports {
					if r.Host && r.Proposal.Key == "pipeline-final" {
						for _, v := range w.Results {
							if v.ReportID == r.ID && v.State != "pending" {
								return true
							}
						}
					}
				}
				return false
			})
		}
	}
	w := conformanceState(t, f, id)
	select {
	case f.proposals <- agents.WorkStatusProposal{WorkID: id, Key: "accept", Kind: "completion", Content: "host verified", Revision: w.Revision}:
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
}
func conformanceBarrier(f *conformanceFixture) *collabfixture.Barrier {
	b := collabfixture.NewBarrier()
	f.barriers = append(f.barriers, b)
	return b
}
func conformanceLedger(t *testing.T, f *conformanceFixture, count int) {
	t.Helper()
	expected := map[string]agents.Result{}
	for _, owner := range f.owners {
		for _, outcome := range owner.Results() {
			if outcome.Result.CollaborationID == f.pattern.ID() {
				if _, exists := expected[outcome.Result.TaskID]; exists {
					t.Fatal("duplicate public task result", outcome)
				}
				expected[outcome.Result.TaskID] = outcome.Result
			}
		}
	}
	if len(expected) != count {
		t.Fatal("independent accepted-task result count", len(expected), "want", count)
	}
	seen := map[string]bool{}
	n := 0
	for _, team := range f.teams {
		for _, row := range team.Ledger().Entries() {
			if row.CollaborationID != f.pattern.ID() {
				continue
			}
			n++
			if row.TaskID == "" || seen[row.TaskID] || row.AgentID == "" || row.RunID != team.RunID() {
				t.Fatal("ledger identity/duplicate", row)
			}
			result, exists := expected[row.TaskID]
			if !exists || result.AgentID != row.AgentID || result.Correlation != row.Correlation {
				t.Fatal("ledger/result correlation mismatch", row, result)
			}
			seen[row.TaskID] = true
		}
	}
	if n != count {
		t.Fatal("actual accepted-task ledger count", n, "want", count)
	}
	s := f.pattern.Snapshot()
	if s.Limits.InFlight != 0 || s.Limits.Reserved != 0 || int(s.Limits.Accepted) != count {
		t.Fatal("physical attempt settlement", s.Limits)
	}
	for _, a := range f.owners {
		for _, o := range a.Results() {
			if o.Result.CollaborationID == f.pattern.ID() && !seen[o.Result.TaskID] {
				t.Fatal("result without actual ledger", o)
			}
		}
	}
	f.backend.mu.Lock()
	defer f.backend.mu.Unlock()
	for id, n := range f.backend.maxRunning {
		if n > 1 {
			t.Fatal("concurrent native turns on one instance", id, n)
		}
	}
}
func conformanceTerminal(t *testing.T, f *conformanceFixture, id string, status agents.WorkStatus) agents.AssignedWorkOutcome {
	t.Helper()
	var o agents.AssignedWorkOutcome
	select {
	case v, ok := <-f.pattern.Outcomes():
		if !ok {
			t.Fatal("early outcome closure", f.pattern.Snapshot())
		}
		o = v
	case <-f.ctx.Done():
		t.Fatal("outcome deadline", conformanceFind(f.pattern.Snapshot(), id), f.ctx.Err())
	}
	if o.Work.WorkID != id || o.Work.Status != status || !o.Work.Settled {
		t.Fatal("terminal outcome", o)
	}
	return o
}
func conformanceInspect(t *testing.T, f *conformanceFixture, turn conformanceTurn) agents.WorkAssignmentView {
	t.Helper()
	w := conformanceState(t, f, turn.call.WorkID)
	for _, a := range w.Assignments {
		if a.AgentID == turn.call.AgentID {
			v, e := conformanceInvoke(t, f, turn, "work", map[string]any{"action": "inspect", "assignmentId": a.AssignmentID, "epoch": a.Epoch})
			if e != nil {
				t.Fatal(e)
			}
			return v.(agents.WorkAssignmentView)
		}
	}
	t.Fatal("native task has no exact assignment", turn.call)
	return agents.WorkAssignmentView{}
}
func conformanceReport(t *testing.T, f *conformanceFixture, turn conformanceTurn, key, kind string) agents.WorkStatusResult {
	t.Helper()
	v := conformanceInspect(t, f, turn)
	out, e := conformanceInvoke(t, f, turn, "work", map[string]any{"action": kind, "assignmentId": v.AssignmentID, "epoch": v.Epoch, "revision": v.Revision, "key": key, "content": "done"})
	if e != nil {
		t.Fatal(e)
	}
	return out.(agents.WorkStatusResult)
}
func conformanceDecision(r agents.CoordinatorRequest, id, kind string) agents.CoordinatorDecision {
	d := agents.CoordinatorDecision{ID: id, RequestID: r.ID, ProposalID: r.Proposal.ProposalID, WorkID: r.Proposal.WorkID, Revision: r.Revision, Kind: kind}
	if kind == "accept" {
		for _, c := range r.Proposal.Candidates {
			d.Recipients = append(d.Recipients, c.Participant)
		}
	}
	return d
}
func conformanceDecisionResult(t *testing.T, f *conformanceFixture, id string) agents.CoordinatorResult {
	t.Helper()
	for {
		r := conformanceReceive(t, f.ctx, f.pattern.Core().CoordinatorResults())
		if r.Decision.ID == id {
			return r
		}
	}
}
func conformanceNoTurn(t *testing.T, f *conformanceFixture) {
	t.Helper()
	select {
	case v := <-f.turns:
		t.Fatal("unexpected native execution", v.call)
	default:
	}
}
func conformanceError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatal(fmt.Sprintf("error %v does not match %v", got, want))
	}
}

// These helpers construct inputs and observe explicitly named actual turns.
// They do not drain SDK outputs or command the backend on a scenario's behalf.
func conformanceBaseWork(f conformanceFactory, id, focus string) agents.AssignedWork {
	if f.Work != nil {
		return f.Work(id, focus)
	}
	return conformanceWork(id, focus)
}
func conformanceAliases(f conformanceFactory, focus string) []string {
	if f.Pair != nil {
		other := f.Pair[0]
		if other == focus {
			other = f.Pair[1]
		}
		return []string{focus, other}
	}
	return []string{focus}
}
func conformanceInitialCount(f conformanceFactory) int {
	if f.Pair != nil {
		return 2
	}
	return 1
}
func conformanceTurns(t *testing.T, f *conformanceFixture, id string, aliases ...string) map[string]conformanceTurn {
	t.Helper()
	turns := map[string]conformanceTurn{}
	for range aliases {
		turn := conformanceReceive(t, f.ctx, f.turns)
		expected := false
		for _, alias := range aliases {
			if alias == turn.call.Participant {
				expected = true
			}
		}
		if !expected || turn.call.WorkID != id || turns[turn.call.Participant].call.TaskID != "" || turn.call.AgentID != f.members[turn.call.Participant].Status().AgentID {
			t.Fatal("unexpected actual turn", turn.call, id, aliases)
		}
		turns[turn.call.Participant] = turn
	}
	return turns
}
func conformanceAssignment(w agents.AssignedWorkSnapshot, alias string) agents.WorkAssignmentSnapshot {
	for _, a := range w.Assignments {
		if a.Participant == alias {
			return a
		}
	}
	return agents.WorkAssignmentSnapshot{}
}
func conformanceNativeSettled(t *testing.T, f *conformanceFixture, id string, aliases ...string) {
	t.Helper()
	conformanceObserve(t, f, func(s agents.CollaborationSnapshot) bool {
		w := conformanceFind(s, id)
		for _, alias := range aliases {
			if conformanceAssignment(w, alias).Outcome == nil {
				return false
			}
		}
		if f.factory.Pipeline {
			for _, alias := range aliases {
				a := conformanceAssignment(w, alias)
				found := false
				for _, r := range conformancePipelineState(f, id).StageReports {
					if r.Stage != nil && r.AssignmentID == a.AssignmentID && r.Epoch == a.Epoch {
						for _, v := range w.Results {
							if v.ReportID == r.ID && v.State != "pending" {
								found = true
							}
						}
					}
				}
				if !found {
					return false
				}
			}
		}
		return true
	})
}

func conformancePropose(t *testing.T, f *conformanceFixture, turn conformanceTurn, key, content string) (any, error) {
	if f.factory.Pair != nil && !f.factory.Pipeline {
		return conformanceInvoke(t, f, turn, "review_revise", map[string]any{"action": "artifact", "key": key, "content": content})
	}
	return conformanceInvoke(t, f, turn, "peer", map[string]any{"action": "propose", "key": key, "content": content, "recipients": []string{"b"}})
}
