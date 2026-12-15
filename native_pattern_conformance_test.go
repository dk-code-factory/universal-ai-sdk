package agents_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
)

// This adapter observes installed tools and changes only the fixture prompt. Every
// response/event/tool context and accounting value comes from real SDKRuntime.
type patternNativeTransport struct {
	*agents.SDKRuntime
	prepared func(agents.Request)
}

func (b patternNativeTransport) Run(ctx context.Context, r agents.Request, emit func(agents.Event)) (agents.Response, error) {
	if b.prepared != nil {
		b.prepared(r)
	}
	var announcement struct{ Goal string }
	if json.Unmarshal([]byte(r.Prompt), &announcement) == nil && announcement.Goal != "" {
		r.Prompt = announcement.Goal
	}
	if r.Participant == "q" {
		r.Prompt = "identity"
	}
	return b.SDKRuntime.Run(ctx, r, emit)
}

type patternNativeProfile struct{ connection, pipeline, bounded, prebound bool }

func (p patternNativeProfile) name() string {
	pattern, life, prep := "room", "persistent", "generic"
	if p.connection {
		pattern = "connection"
	}
	if p.pipeline {
		pattern = "pipeline"
	}
	if p.bounded {
		life = "bounded"
	}
	if p.prebound {
		prep = "prebound"
	}
	return pattern + "/" + life + "/" + prep
}
func (p patternNativeProfile) aliases() []string {
	if p.connection {
		return []string{"p", "q"}
	}
	return []string{"p"}
}
func (p patternNativeProfile) operations() []agents.CollaborationOperation {
	if p.connection {
		return agents.ConnectionOperations()
	}
	return agents.RoomOperations()
}
func patternNativeProfiles() []patternNativeProfile {
	var out []patternNativeProfile
	for _, c := range []bool{false, true} {
		for _, b := range []bool{false, true} {
			for _, p := range []bool{false, true} {
				out = append(out, patternNativeProfile{connection: c, bounded: b, prebound: p})
			}
		}
	}
	for _, b := range []bool{false, true} {
		for _, p := range []bool{false, true} {
			out = append(out, patternNativeProfile{pipeline: true, bounded: b, prebound: p})
		}
	}
	return out
}

type patternNativeFixture struct {
	ctx           context.Context
	cancel        context.CancelFunc
	profile       patternNativeProfile
	native        *agents.SDKRuntime
	pattern       *collab.Room
	team          *agents.Orchestrator
	owners        []*agents.Agent
	members       map[string]*agents.Agent
	prepared      map[string][]agents.Tool
	pipelineInput chan agents.PipelineWork
	input         chan collab.Work
	proposals     chan agents.WorkStatusProposal
	control       chan collab.Control
	seal          sync.Once
}
type patternNativeSettings struct {
	prepared   func(agents.Request)
	overflow   bool
	count      int
	recipe     bool
	extra      []string
	operations []agents.CollaborationOperation
	tools      func(string, []agents.Tool) []agents.Tool
}

func patternNativeNew(t *testing.T, p patternNativeProfile, provider agents.Provider, s patternNativeSettings) *patternNativeFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	f := &patternNativeFixture{ctx: ctx, cancel: cancel, profile: p, members: map[string]*agents.Agent{}, prepared: map[string][]agents.Tool{}, input: make(chan collab.Work, 4), pipelineInput: make(chan agents.PipelineWork, 4), proposals: make(chan agents.WorkStatusProposal, 4), control: make(chan collab.Control, 4)}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() {
			if f.pattern != nil {
				_ = f.pattern.Close()
			}
			if f.team != nil {
				_ = f.team.Close()
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("native pattern cleanup deadline")
		}
		runtime.KeepAlive(f.owners)
	})
	f.native = agents.PatternNativeFixtureForTest(t, provider, append([]string{"GEMINI_API_KEY=fixture-api-key"}, s.extra...)...)
	common := agents.CollaborationOptions{MaxWork: 8, EventCapacity: 256, AdmissionCapacity: 16, OutcomeCapacity: 16, Limits: &agents.CollaborationLimits{}, Peers: &agents.PeerOptions{}, Coordinator: &agents.CoordinatorOptions{Decisions: make(chan agents.CoordinatorDecision), RequestCapacity: 32, ResultCapacity: 32}, AssignedWork: &agents.AssignedWorkOptions{Proposals: f.proposals, StatusPolicy: func(_ context.Context, r agents.WorkReport, w agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		d := agents.WorkStatusDecision{Revision: w.Revision}
		if r.Host && r.Proposal.Key == "accept" {
			d.Status = agents.WorkCompleted
		}
		return d, nil
	}}}
	construct := func() {
		count := s.count
		if count == 0 {
			count = 8
		}
		var e error
		if p.pipeline {
			text := agents.PipelineValueContract{Kind: agents.PipelineText, MaxBytes: 8192}
			graph, e := agents.CompilePipelineGraph(agents.PipelineGraph{Input: text, Stages: []agents.PipelineStage{{ID: "parent", Participant: "p", Responsibility: "verify", Input: agents.PipelineInputTransform{Mode: agents.PipelineIdentity, IncludeRoot: true, Output: text}, Output: text, Branch: agents.PipelineBranchPolicy{Mode: agents.PipelineBranchTerminal}}}})
			if e != nil {
				t.Fatal(e)
			}
			o := collab.PipelineOptions{Graph: graph, Work: f.pipelineInput, Control: f.control, Collaboration: common, StatusPolicy: func(ctx context.Context, r agents.PipelineWorkReport, w agents.PipelineWorkSnapshot) (agents.PipelineStatusDecision, error) {
				d, err := common.AssignedWork.StatusPolicy(ctx, r.WorkReport, w.AssignedWorkSnapshot)
				return agents.PipelineStatusDecision{Revision: d.Revision, Status: d.Status, Reason: d.Reason}, err
			}}
			var pipeline *collab.Pipeline
			if p.bounded {
				pipeline, e = collab.RunPipeline(ctx, collab.RunPipelineOptions{PipelineOptions: o, MaxAdmittedWork: count, MaxElapsed: 12 * time.Second})
			} else {
				pipeline, e = collab.NewPipeline(ctx, o)
			}
			if pipeline != nil {
				f.pattern = pipeline.Room
			}
			if e != nil {
				t.Fatal(e)
			}
		} else if p.connection {
			o := collab.ConnectionOptions{Participants: [2]string{"p", "q"}, Work: f.input, Control: f.control, Collaboration: common}
			if s.recipe {
				o.ReviewRevise = &collab.ReviewReviseOptions{Author: "p", Reviewer: "q"}
			}
			var c *collab.Connection
			if p.bounded {
				c, e = collab.RunConnection(ctx, collab.RunConnectionOptions{ConnectionOptions: o, MaxAdmittedWork: count, MaxElapsed: 12 * time.Second})
			} else {
				c, e = collab.NewConnection(ctx, o)
			}
			if c != nil {
				f.pattern = c.Room
			}
		} else {
			o := collab.RoomOptions{Work: f.input, Control: f.control, Required: []collab.ParticipantRequirement{{Participant: "p"}}, Collaboration: common}
			if p.bounded {
				f.pattern, e = collab.RunRoom(ctx, collab.RunRoomOptions{RoomOptions: o, MaxAdmittedWork: count, MaxElapsed: 12 * time.Second})
			} else {
				f.pattern, e = collab.NewRoom(ctx, o)
			}
		}
		if e != nil {
			t.Fatal(e)
		}
	}
	if s.overflow {
		common.AssignedWork.ResultCapacity = 1
	}
	operations := append(p.operations(), s.operations...)
	bridge, e := agents.NewCollaborationBridge(operations...)
	if e != nil {
		t.Fatal(e)
	}
	if p.prebound {
		construct()
	}
	configs := map[string]agents.AgentConfig{}
	for _, alias := range p.aliases() {
		tools := []agents.Tool{bridge.Tool()}
		if p.prebound {
			tools, e = f.pattern.Tools(alias, operations...)
			if e != nil {
				t.Fatal(e)
			}
		}
		f.prepared[alias] = tools
		if s.tools != nil {
			tools = s.tools(alias, tools)
		}
		config := agents.AgentConfig{Provider: provider, Model: "test", Tools: tools}
		if provider == agents.Antigravity {
			config.Billing = agents.API
		}
		configs[alias] = config
	}
	f.team, e = agents.New(agents.Options{Backend: patternNativeTransport{SDKRuntime: f.native, prepared: s.prepared}, Concurrency: 2, Agents: configs})
	if e != nil {
		t.Fatal(e)
	}
	for _, alias := range p.aliases() {
		a, e := f.team.Start(ctx, alias)
		if e != nil {
			t.Fatal(e)
		}
		f.owners = append(f.owners, a)
		f.members[alias] = a
	}
	if !p.prebound {
		construct()
	}
	for _, alias := range p.aliases() {
		if !p.prebound {
			if e = f.pattern.Bind(bridge, alias, f.members[alias]); e != nil {
				t.Fatal(e)
			}
		}
		if e = f.pattern.Attach(alias, f.members[alias]); e != nil {
			t.Fatal(e)
		}
	}
	return f
}
func patternNativeReceive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("unexpected closed native output")
		}
		return v
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}
func patternNativeWait(t *testing.T, ctx context.Context, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
func patternNativeObserve(t *testing.T, f *patternNativeFixture, predicate func(agents.CollaborationSnapshot) bool) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if predicate(f.pattern.Snapshot()) {
			return
		}
		select {
		case <-tick.C:
		case <-f.ctx.Done():
			t.Fatal("native observation deadline", f.pattern.Snapshot())
		}
	}
}
func patternNativeState(f *patternNativeFixture, id string) agents.AssignedWorkSnapshot {
	for _, w := range f.pattern.Snapshot().AssignedWork {
		if w.WorkID == id {
			return w
		}
	}
	return agents.AssignedWorkSnapshot{}
}
func patternNativeAdmit(t *testing.T, f *patternNativeFixture, id, goal string) {
	t.Helper()
	w := collab.Work{ID: id, Goal: goal}
	for _, alias := range f.profile.aliases() {
		w.Assignments = append(w.Assignments, collab.Assignment{Participant: alias, Responsibility: "verify"})
	}
	if f.profile.pipeline {
		select {
		case f.pipelineInput <- agents.PipelineWork{ID: id, Goal: goal, Input: agents.PipelineValue{Kind: agents.PipelineText, Text: "native fixture input"}}:
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	} else {
		select {
		case f.input <- w:
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	a := patternNativeReceive(t, f.ctx, f.pattern.Admissions())
	if !a.Admitted || a.WorkID != id {
		t.Fatal(a)
	}
}
func patternNativePipelineState(f *patternNativeFixture, id string) agents.PipelineWorkSnapshot {
	for _, row := range f.pattern.Core().PipelineSnapshot() {
		if row.WorkID == id {
			return row
		}
	}
	return agents.PipelineWorkSnapshot{}
}
func patternNativeSettled(t *testing.T, f *patternNativeFixture, id string) {
	t.Helper()
	patternNativeObserve(t, f, func(agents.CollaborationSnapshot) bool {
		w := patternNativeState(f, id)
		if len(w.Assignments) != len(f.profile.aliases()) {
			return false
		}
		for _, a := range w.Assignments {
			if a.Outcome == nil {
				return false
			}
			if f.profile.pipeline {
				done := false
				for _, r := range patternNativePipelineState(f, id).StageReports {
					if r.Stage != nil && r.AssignmentID == a.AssignmentID {
						for _, v := range w.Results {
							if v.ReportID == r.ID && v.State != "pending" {
								done = true
							}
						}
					}
				}
				if !done {
					return false
				}
			}
		}
		return true
	})
}
func patternNativeAccept(t *testing.T, f *patternNativeFixture, id string) {
	t.Helper()
	w := patternNativeState(f, id)
	f.proposals <- agents.WorkStatusProposal{WorkID: id, Key: "accept", Kind: "completion", Content: "host verified actual native result", Revision: w.Revision}
	out := patternNativeReceive(t, f.ctx, f.pattern.Outcomes())
	if out.Work.WorkID != id || out.Work.Status != agents.WorkCompleted || !out.Work.Settled {
		t.Fatal(out)
	}
}
func patternNativeSeal(f *patternNativeFixture) {
	f.seal.Do(func() {
		if f.profile.pipeline {
			close(f.pipelineInput)
		} else {
			close(f.input)
		}
	})
}
func patternNativeMessage(t *testing.T, f *patternNativeFixture, alias, prompt string) (agents.Result, error) {
	t.Helper()
	h, e := f.members[alias].Message(f.ctx, prompt)
	if e != nil {
		return agents.Result{}, e
	}
	return h.Wait(f.ctx)
}
func patternNativeLedger(t *testing.T, f *patternNativeFixture, count int) {
	t.Helper()
	rows := f.team.Ledger().Entries()
	if len(rows) != count {
		t.Fatal("native task accounting count", len(rows), count)
	}
	ids := map[string]bool{}
	for _, row := range rows {
		if ids[row.TaskID] || row.TaskID == "" || row.AgentID == "" || row.RunID != f.team.RunID() {
			t.Fatal(row)
		}
		ids[row.TaskID] = true
		found := false
		for _, owner := range f.owners {
			for _, out := range owner.Results() {
				if out.Result.TaskID == row.TaskID {
					if row.AgentID != out.Result.AgentID || row.Correlation != out.Result.Correlation {
						t.Fatal(row, out)
					}
					found = true
				}
			}
		}
		if !found {
			t.Fatal("native ledger without actual result", row)
		}
	}
	if n := patternNativeDrain(t, "native outcomes", f.pattern.Outcomes()); n != 0 {
		t.Fatal("late/duplicate native aggregate outcome", n)
	}
	patternNativeDrain(t, "native admissions", f.pattern.Admissions())
	patternNativeDrain(t, "native events", f.pattern.Events())
	patternNativeDrain(t, "native work results", f.pattern.Core().WorkStatusResults())
	patternNativeDrain(t, "native coordinator results", f.pattern.Core().CoordinatorResults())
	limits := f.pattern.Snapshot().Limits
	if limits.Reserved != 0 || limits.InFlight != 0 {
		t.Fatal(limits)
	}
}

func TestPatternNativeReuseAndLoss(t *testing.T) {
	t.Parallel()

	for _, provider := range []agents.Provider{agents.Codex, agents.Claude, agents.Antigravity} {
		for _, profile := range patternNativeProfiles() {
			modes := []string{"idle", "settled", "input", "cancel", "overflow"}
			if profile.bounded {
				modes = append(modes, "count")
			}
			for _, mode := range modes {
				t.Run(string(provider)+"/"+profile.name()+"/"+mode, func(t *testing.T) {
					t.Parallel()

					entered := make(chan struct{}, 1)
					s := patternNativeSettings{tools: func(_ string, tools []agents.Tool) []agents.Tool {
						return append(tools, agents.Tool{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
							select {
							case entered <- struct{}{}:
							default:
							}
							<-ctx.Done()
							return nil, ctx.Err()
						}})
					}}
					if mode == "count" {
						s.count = 1
					}
					if mode == "overflow" {
						s.overflow = true
					}
					f := patternNativeNew(t, profile, provider, s)
					// A clean idle detach releases the genuine borrowed instance for seeding.
					for _, alias := range profile.aliases() {
						if e := f.pattern.Detach(alias); e != nil {
							t.Fatal(e)
						}
					}
					seed, e := patternNativeMessage(t, f, "p", "identity")
					if e != nil {
						t.Fatal(e)
					}
					if mode != "idle" {
						// Generic binding is already installed and remains available after idle detach.
						for _, alias := range profile.aliases() {
							if e := f.pattern.Attach(alias, f.members[alias]); e != nil {
								t.Fatal(e)
							}
						}
						goal := "identity"
						if mode == "cancel" || mode == "overflow" {
							goal = "tool"
						}
						patternNativeAdmit(t, f, "native-work", goal)
						if mode == "cancel" || mode == "overflow" {
							patternNativeReceive(t, f.ctx, entered)
							patternNativeObserve(t, f, func(s agents.CollaborationSnapshot) bool { return s.Limits.Accepted == uint64(len(profile.aliases())) })
							if mode == "cancel" {
								f.control <- collab.Control{CancelWorkID: "native-work"}
							} else {
								// An accepted partner may still be publishing its genuine final
								// outcome. Hold p in its real HTTP callback and observe q settlement
								// before sending exact revision-checked host reports.
								if profile.connection {
									patternNativeObserve(t, f, func(s agents.CollaborationSnapshot) bool {
										w := patternNativeState(f, "native-work")
										for _, a := range w.Assignments {
											if a.Participant == "q" {
												return a.Outcome != nil && s.Limits.InFlight == 1
											}
										}
										return false
									})
								}
								for i := 0; i < 2; i++ {
									row := patternNativeState(f, "native-work")
									f.proposals <- agents.WorkStatusProposal{WorkID: row.WorkID, Key: fmt.Sprintf("progress-%d", i), Kind: "progress", Content: "actual host report output", Revision: row.Revision}
									if i == 0 {
										patternNativeObserve(t, f, func(agents.CollaborationSnapshot) bool { return len(patternNativeState(f, "native-work").Results) == 1 })
									}
								}
								patternNativeObserve(t, f, func(s agents.CollaborationSnapshot) bool { return errors.Is(s.Err, agents.ErrCollaborationOverflow) })
							}
							out := patternNativeReceive(t, f.ctx, f.pattern.Outcomes())
							if out.Work.Status != agents.WorkCancelled || !out.Work.Settled {
								t.Fatal(out)
							}
							_ = f.pattern.Stop()
							patternNativeWait(t, f.ctx, f.pattern.Done())
							_, e = patternNativeMessage(t, f, "p", "identity")
							if !errors.Is(e, agents.ErrConversationLost) {
								t.Fatal("destructive accepted cancellation did not retain explicit native loss", e)
							}
							patternNativeLedger(t, f, 2+len(profile.aliases()))
							return
						}
						patternNativeSettled(t, f, "native-work")
						if patternNativeState(f, "native-work").Status != agents.WorkPending {
							t.Fatal("native answer acquired semantic authority")
						}
						if mode == "input" {
							patternNativeSeal(f)
						}
						patternNativeAccept(t, f, "native-work")
						if mode == "input" || mode == "count" {
							patternNativeWait(t, f.ctx, f.pattern.Done())
						} else {
							for _, alias := range profile.aliases() {
								if e = f.pattern.Detach(alias); e != nil {
									t.Fatal(e)
								}
							}
						}
					}
					result, e := patternNativeMessage(t, f, "p", "identity")
					if e != nil || result.Text != seed.Text || result.AgentID != seed.AgentID || result.TaskID == seed.TaskID {
						t.Fatal("clean borrowed conversation reuse", result, e)
					}
					if provider == agents.Claude && (result.Cost.ReportedUSD == nil || math.Abs(*result.Cost.ReportedUSD-.01) > 1e-12) {
						t.Fatal("native cumulative turn continuity", seed, result)
					}
					if f.members["p"].Status().Closed {
						t.Fatal("pattern closed borrowed Agent")
					}
					expected := 2
					if mode != "idle" {
						expected += len(profile.aliases())
					}
					if profile.connection {
						if _, e = patternNativeMessage(t, f, "q", "identity"); e != nil {
							t.Fatal("clean borrowed partner reuse", e)
						}
						expected++
					}
					if mode != "input" && mode != "count" {
						_ = f.pattern.Stop()
						patternNativeWait(t, f.ctx, f.pattern.Done())
					}
					patternNativeLedger(t, f, expected)
				})
			}
		}
	}
}

func TestPatternNativeOrigin(t *testing.T) {
	t.Parallel()

	for _, provider := range []agents.Provider{agents.Codex, agents.Claude, agents.Antigravity} {
		for _, profile := range patternNativeProfiles() {
			t.Run(string(provider)+"/"+profile.name(), func(t *testing.T) {
				t.Parallel()

				var ordinary, privileged atomic.Int32
				extra := agents.CollaborationOperation{Name: "report", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
					privileged.Add(1)
					return "privileged", nil
				}}
				s := patternNativeSettings{recipe: profile.connection, operations: []agents.CollaborationOperation{extra}, tools: func(_ string, tools []agents.Tool) []agents.Tool {
					return append(tools, agents.Tool{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
						info, ok := agents.NativeToolContext(ctx)
						if !ok || info.OriginKnown || info.WorkID != "" || info.TaskID != "" {
							return nil, errors.New("native HTTP fabricated work provenance")
						}
						ordinary.Add(1)
						return 42, nil
					}})
				}}
				f := patternNativeNew(t, profile, provider, s)
				name := "collaboration"
				if profile.prebound {
					target := "report"
					if profile.connection {
						target = "review_revise"
					}
					for _, tool := range f.prepared["p"] {
						if tool.Name == "collaboration_"+target {
							name = tool.Name
						}
					}
				}
				if profile.connection {
					name += "|review_revise"
				}
				for turn := 1; turn <= 2; turn++ {
					id := fmt.Sprintf("origin-%d", turn)
					patternNativeAdmit(t, f, id, fmt.Sprintf("collaboration-origin-%d:%s", turn, name))
					patternNativeSettled(t, f, id)
					row := patternNativeState(f, id)
					var result agents.Result
					for _, a := range row.Assignments {
						if a.Participant == "p" {
							if a.Outcome.Err != nil {
								t.Fatal(a.Outcome.Err)
							}
							result = a.Outcome.Result
						}
					}
					var replies []struct {
						Case     string `json:"case"`
						Rejected bool   `json:"rejected"`
						Text     string `json:"text"`
					}
					if e := json.Unmarshal([]byte(result.Text), &replies); e != nil || len(replies) != 7 {
						t.Fatal("pinned origin wire replies", result.Text, e)
					}
					seen := map[string]bool{}
					for _, reply := range replies {
						if seen[reply.Case] {
							t.Fatal(reply)
						}
						seen[reply.Case] = true
						if reply.Case == "ordinary" {
							if reply.Rejected || reply.Text != "42" {
								t.Fatal(reply)
							}
						} else if !reply.Rejected || reply.Text != agents.ErrCollaborationOrigin.Error() {
							t.Fatal("pinned HTTP origin gained privilege", reply)
						}
					}
					if privileged.Load() != 0 || ordinary.Load() != int32(turn) || len(f.pattern.Snapshot().Coordinator.Records) != 0 {
						t.Fatal("native origin mutated authority", f.pattern.Snapshot())
					}
					patternNativeAccept(t, f, id)
				}
				patternNativeSeal(f)
				patternNativeWait(t, f.ctx, f.pattern.Done())
				patternNativeLedger(t, f, 2*len(profile.aliases()))
			})
		}
	}
}

func TestPatternNativeCumulativeChildren(t *testing.T) {
	t.Parallel()

	for _, profile := range patternNativeProfiles() {
		t.Run(profile.name(), func(t *testing.T) {
			t.Parallel()

			release := filepath.Join(t.TempDir(), "child-release")
			type childCallback struct {
				info agents.NativeToolExecution
				err  error
			}
			callback := make(chan childCallback, 2)
			var preparedMu sync.RWMutex
			var privileged atomic.Int32
			var prepared agents.Tool
			f := patternNativeNew(t, profile, agents.Claude, patternNativeSettings{prepared: func(r agents.Request) {
				if r.Participant != "p" {
					return
				}
				for _, tool := range r.Agent.Tools {
					if tool.Name == "collaboration_report" || tool.Name == "collaboration" {
						preparedMu.Lock()
						prepared = tool
						preparedMu.Unlock()
					}
				}
			}, extra: []string{"FIXTURE_CHILD_RELEASE=" + release, "FIXTURE_CHILD_WHOLE_USD=1", "FIXTURE_CHILD_LARGE_USAGE=1"}, operations: []agents.CollaborationOperation{{Name: "report", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
				privileged.Add(1)
				return nil, nil
			}}}, tools: func(alias string, tools []agents.Tool) []agents.Tool {
				return append(tools, agents.Tool{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
					info, ok := agents.NativeToolContext(ctx)
					if !ok || info.OriginKnown || info.WorkID != "" || info.TaskID != "" {
						err := errors.New("native child fabricated current parent authority")
						callback <- childCallback{info, err}
						return nil, err
					}
					preparedMu.RLock()
					actual := prepared
					preparedMu.RUnlock()
					if actual.Execute == nil {
						err := errors.New("actual installed tool was not observed in Run request")
						callback <- childCallback{info, err}
						return nil, err
					}
					input := json.RawMessage(`{}`)
					if actual.Name == "collaboration" {
						input = json.RawMessage(`{"operation":"report","input":{}}`)
					}
					_, e := actual.Execute(ctx, input)
					if !errors.Is(e, agents.ErrCollaborationOrigin) {
						err := fmt.Errorf("child privileged origin: %w", e)
						callback <- childCallback{info, err}
						return nil, err
					}
					callback <- childCallback{info, nil}
					return "ok", nil
				}})
			}})
			patternNativeAdmit(t, f, "parent-first", "native-children")
			patternNativeSettled(t, f, "parent-first")
			first := patternNativeState(f, "parent-first")
			var parent agents.WorkAssignmentSnapshot
			for _, a := range first.Assignments {
				if a.Participant == "p" {
					parent = a
				}
			}
			if parent.Outcome == nil || parent.Outcome.Err != nil || parent.Outcome.Result.Cost.ReportedUSD == nil || *parent.Outcome.Result.Cost.ReportedUSD != 7 {
				t.Fatal("first authoritative parent total", parent)
			}
			if e := os.WriteFile(release, nil, 0600); e != nil {
				t.Fatal(e)
			}
			if reply := patternNativeReceive(t, f.ctx, callback); reply.err != nil {
				t.Fatal(reply.info, reply.err)
			}
			child3 := func() agents.NativeChildSnapshot {
				s, e := f.members["p"].NativeChildren()
				if e != nil {
					t.Fatal(e)
				}
				return s
			}
			patternNativeObserve(t, f, func(agents.CollaborationSnapshot) bool {
				s := child3()
				return len(s.Children) == 1 && s.Children[0].Usage.TotalTokens != nil && *s.Children[0].Usage.TotalTokens == 3
			})
			for observation := 0; observation < 2; observation++ {
				s := child3()
				c := s.Children[0]
				if s.Complete || s.Support != agents.SupportSupported || s.Availability != agents.AvailabilityAvailable || c.Accounting != agents.NativeChildParentAggregate || !c.OriginKnown || c.WorkID != "parent-first" || c.TaskID != parent.Outcome.Result.TaskID || c.AgentID != parent.AgentID || c.Usage.TotalTokens == nil || *c.Usage.TotalTokens != 3 {
					t.Fatal("child observation lost launch provenance/unknown coverage", s)
				}
				summary := f.team.Ledger().SummaryFor(agents.SpendingFilter{RunID: f.team.RunID(), AgentID: parent.AgentID})
				if summary.Tasks != 1 || summary.ReportedUSD == nil || *summary.ReportedUSD != 7 {
					t.Fatal("child progress changed finance", summary)
				}
			}
			patternNativeAccept(t, f, "parent-first")
			patternNativeAdmit(t, f, "parent-second", "native-children-followup")
			patternNativeSettled(t, f, "parent-second")
			second := patternNativeState(f, "parent-second")
			var next agents.WorkAssignmentSnapshot
			for _, a := range second.Assignments {
				if a.Participant == "p" {
					next = a
				}
			}
			if next.Outcome == nil || next.Outcome.Err != nil || next.AgentID != parent.AgentID || next.Outcome.Result.TaskID == parent.Outcome.Result.TaskID || next.Outcome.Result.Cost.ReportedUSD == nil || *next.Outcome.Result.Cost.ReportedUSD != 3 {
				t.Fatal("second cumulative parent delta", next)
			}
			patternNativeObserve(t, f, func(agents.CollaborationSnapshot) bool {
				s := child3()
				return len(s.Children) == 1 && s.Children[0].Terminal && s.Children[0].Usage.TotalTokens != nil && *s.Children[0].Usage.TotalTokens == 500
			})
			c := child3().Children[0]
			if c.TaskID != parent.Outcome.Result.TaskID || c.WorkID != "parent-first" || c.TaskID == next.Outcome.Result.TaskID || privileged.Load() != 0 {
				t.Fatal("later parent retargeted child origin", c)
			}
			patternNativeAccept(t, f, "parent-second")
			patternNativeSeal(f)
			patternNativeWait(t, f.ctx, f.pattern.Done())
			patternNativeLedger(t, f, 2*len(profile.aliases()))
			rows := f.team.Ledger().Entries()
			count := 0
			sum := 0.0
			for _, row := range rows {
				if row.AgentID == parent.AgentID {
					count++
					if row.ReportedUSD == nil {
						t.Fatal(row)
					}
					sum += *row.ReportedUSD
					if row.TaskID != parent.Outcome.Result.TaskID && row.TaskID != next.Outcome.Result.TaskID {
						t.Fatal("child invented ledger row", row)
					}
				}
			}
			if count != 2 || sum != 10 || f.pattern.Snapshot().Limits.Accepted != uint64(2*len(profile.aliases())) {
				t.Fatal("parent cumulative accounting", count, sum, f.pattern.Snapshot().Limits)
			}
		})
	}
}

// Native conversation/session/provider IDs stay private. Tests assert original
// public AgentID/TaskID, pinned native responses, real costs and explicit loss.

func patternNativeDrain[T any](t *testing.T, name string, channel <-chan T) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	n := 0
	for {
		select {
		case _, ok := <-channel:
			if !ok {
				return n
			}
			n++
		case <-ctx.Done():
			t.Fatal(name, "did not close after Done")
			return n
		}
	}
}
