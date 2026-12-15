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
	"github.com/dkropachev/universal-ai-sdk/collab"
)

type session struct {
	ctx     context.Context
	request agents.Request
	finish  chan struct{}
}
type backend struct {
	sessions     chan session
	mu           sync.Mutex
	running      map[string]int
	simultaneous bool
	closes       int
}

func (b *backend) Run(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
	b.mu.Lock()
	b.running[r.AgentID]++
	if b.running[r.AgentID] > 1 {
		b.simultaneous = true
	}
	b.mu.Unlock()
	defer func() { b.mu.Lock(); b.running[r.AgentID]--; b.mu.Unlock() }()
	s := session{ctx, r, make(chan struct{})}
	select {
	case b.sessions <- s:
	case <-ctx.Done():
		return agents.Response{}, ctx.Err()
	}
	select {
	case <-s.finish:
		return agents.Response{Text: "native answer"}, nil
	case <-ctx.Done():
		return agents.Response{Text: "partial answer"}, ctx.Err()
	}
}
func (b *backend) CloseAgent(context.Context, string) error {
	b.mu.Lock()
	b.closes++
	b.mu.Unlock()
	return nil
}
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("early channel closure")
		}
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("receive deadline")
	}
	var z T
	return z
}
func done(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement deadline")
	}
}
func eventually(t *testing.T, p func() bool) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if p() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("condition deadline")
		case <-tick.C:
		}
	}
}

type fixture struct {
	room      *collab.Room
	team      *agents.Orchestrator
	agents    []*agents.Agent
	work      chan collab.Work
	control   chan collab.Control
	proposals chan agents.WorkStatusProposal
	decisions chan agents.CoordinatorDecision
	backend   *backend
	cancel    context.CancelFunc
}

func newFixture(t *testing.T, bounded, prebound bool, adjust func(*collab.RoomOptions), extra ...agents.CollaborationOperation) *fixture {
	return newPatternFixture(t, "room", bounded, prebound, adjust, extra...)
}
func newPatternFixture(t *testing.T, pattern string, bounded, prebound bool, adjust func(*collab.RoomOptions), extra ...agents.CollaborationOperation) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	f := &fixture{work: make(chan collab.Work, 8), control: make(chan collab.Control, 8), proposals: make(chan agents.WorkStatusProposal, 8), decisions: make(chan agents.CoordinatorDecision, 16), backend: &backend{sessions: make(chan session, 16), running: map[string]int{}}, cancel: cancel}
	// Cleanup is registered before all assertions; cancellation precedes blocking Close.
	t.Cleanup(func() {
		cancel()
		finished := make(chan struct{})
		go func() {
			if f.room != nil {
				_ = f.room.Close()
			}
			if f.team != nil {
				_ = f.team.Close()
			}
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Error("fixture cleanup deadline")
		}
		runtime.KeepAlive(f.agents)
	})
	o := collab.RoomOptions{Work: f.work, Control: f.control, Required: []collab.ParticipantRequirement{{Participant: "a"}, {Participant: "b"}}, Groups: []agents.PeerGroup{{Name: "reviewers", Participants: []string{"b"}}}, Collaboration: agents.CollaborationOptions{EventCapacity: 1024, Coordinator: &agents.CoordinatorOptions{Decisions: f.decisions}, AssignedWork: &agents.AssignedWorkOptions{Proposals: f.proposals, StatusPolicy: func(_ context.Context, _ agents.WorkReport, s agents.AssignedWorkSnapshot) (agents.WorkStatusDecision, error) {
		return agents.WorkStatusDecision{Revision: s.Revision, Status: agents.WorkCompleted}, nil
	}}}}
	if adjust != nil {
		adjust(&o)
	}
	var err error
	if pattern == "connection" {
		co := collab.ConnectionOptions{Participants: [2]string{"a", "b"}, Work: o.Work, Control: o.Control, Collaboration: o.Collaboration}
		var connection *collab.Connection
		if bounded {
			connection, err = collab.RunConnection(ctx, collab.RunConnectionOptions{ConnectionOptions: co, MaxAdmittedWork: 2, MaxElapsed: 8 * time.Second})
		} else {
			connection, err = collab.NewConnection(ctx, co)
		}
		if connection != nil {
			f.room = connection.Room
		}
	} else if bounded {
		f.room, err = collab.RunRoom(ctx, collab.RunRoomOptions{RoomOptions: o, MaxAdmittedWork: 2, MaxElapsed: 8 * time.Second})
	} else {
		f.room, err = collab.NewRoom(ctx, o)
	}
	if err != nil {
		t.Fatal(err)
	}
	ops := append(agents.RoomOperations(), extra...)
	bridge, err := agents.NewCollaborationBridge(ops...)
	if err != nil {
		t.Fatal(err)
	}
	configs := map[string]agents.AgentConfig{"same": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}
	if prebound {
		configs = map[string]agents.AgentConfig{}
		for _, alias := range []string{"a", "b"} {
			tools, e := f.room.Tools(alias, ops...)
			if e != nil {
				t.Fatal(e)
			}
			configs[alias] = agents.AgentConfig{Provider: agents.Codex, Tools: tools}
		}
	}
	f.team, err = agents.New(agents.Options{Backend: f.backend, Concurrency: 2, Agents: configs})
	if err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{"a", "b"} {
		name := "same"
		if prebound {
			name = alias
		}
		a, e := f.team.Start(ctx, name)
		if e != nil {
			t.Fatal(e)
		}
		f.agents = append(f.agents, a)
		if !prebound {
			if e = f.room.Bind(bridge, alias, a); e != nil {
				t.Fatal(e)
			}
		}
		if e = f.room.Attach(alias, a); e != nil {
			t.Fatal(e)
		}
	}
	return f
}
func work(id string) collab.Work {
	return collab.Work{ID: id, Goal: "build and review", Assignments: []collab.Assignment{{Participant: "a", Responsibility: "build"}, {Participant: "b", Responsibility: "review"}}}
}
func snapshot(t *testing.T, f *fixture, id string) agents.AssignedWorkSnapshot {
	t.Helper()
	for _, w := range f.room.Snapshot().AssignedWork {
		if w.WorkID == id {
			return w
		}
	}
	t.Fatal("missing work", id)
	return agents.AssignedWorkSnapshot{}
}
func approve(t *testing.T, f *fixture, id string) {
	s := snapshot(t, f, id)
	f.proposals <- agents.WorkStatusProposal{WorkID: id, Key: "approve-" + id, Revision: s.Revision, Kind: "completion", Content: "host evidence"}
}
func invoke(t *testing.T, s session, name string, input any) (any, error) {
	t.Helper()
	raw, _ := json.Marshal(input)
	for _, tool := range s.request.Agent.Tools {
		if tool.Name == "collaboration" {
			raw, _ = json.Marshal(map[string]any{"operation": name, "input": input})
			return tool.Execute(s.ctx, raw)
		}
		if tool.Name == "collaboration_"+name {
			return tool.Execute(s.ctx, raw)
		}
	}
	t.Fatal("missing prepared tool", name)
	return nil, nil
}

func TestRoomPublicConformance(t *testing.T) {
	t.Parallel()
	runPublicConformance(t, "room")
}
func TestConnectionPublicConformance(t *testing.T) {
	t.Parallel()
	runPublicConformance(t, "connection")
}
func runPublicConformance(t *testing.T, pattern string) {
	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			t.Run(fmt.Sprint(bounded, "/", prebound), func(t *testing.T) {
				t.Parallel()

				f := newPatternFixture(t, pattern, bounded, prebound, nil)
				close(f.control)
				if f.room.Admissions() != f.room.Core().AssignedAdmissions() || f.room.Outcomes() != f.room.Core().AssignedOutcomes() || f.room.Events() != f.room.Core().Events() || f.room.Done() != f.room.Core().Done() {
					t.Fatal("output identity")
				}
				if !f.room.Snapshot().Room.Ready {
					t.Fatal(f.room.Snapshot().Room)
				}
				f.work <- work("one")
				f.work <- work("two")
				if bounded {
					for _, id := range []string{"extra-one", "extra-two", "extra-three"} {
						f.work <- work(id)
					}
				}
				for i := 0; i < 2; i++ {
					if a := receive(t, f.room.Admissions()); !a.Admitted || a.CollaborationID != f.room.ID() {
						t.Fatal(a)
					}
				}
				if !bounded {
					close(f.work)
				}
				// Both work IDs overlap in the common owner. Native turns remain per-instance serialized.
				ids := map[string]bool{}
				for i := 0; i < 4; i++ {
					s := receive(t, f.backend.sessions)
					ids[s.request.WorkID] = true
					close(s.finish)
				}
				if len(ids) != 2 {
					t.Fatal("work correlation", ids)
				}
				eventually(t, func() bool {
					a, b := snapshot(t, f, "one"), snapshot(t, f, "two")
					return a.Assignments[0].Outcome != nil && a.Assignments[1].Outcome != nil && b.Assignments[0].Outcome != nil && b.Assignments[1].Outcome != nil
				})
				select {
				case <-f.room.Done():
					t.Fatal("native answers ended policy-pending room")
				default:
				}
				for _, id := range []string{"one", "two"} {
					approve(t, f, id)
					o := receive(t, f.room.Outcomes())
					if o.Work.WorkID != id || !o.Work.Settled || o.Work.Status != agents.WorkCompleted {
						t.Fatal(o)
					}
				}
				done(t, f.room.Done())
				if bounded && len(f.work) != 3 {
					t.Fatal("extra input consumed")
				}
				f.backend.mu.Lock()
				simultaneous, closes := f.backend.simultaneous, f.backend.closes
				f.backend.mu.Unlock()
				if simultaneous || closes != 0 {
					t.Fatal("borrowed ownership/native serialization", simultaneous, closes)
				}
				if len(f.team.Ledger().Entries()) != 4 || f.room.Snapshot().Room.AcceptedWork != 2 {
					t.Fatal("accounting", f.room.Snapshot())
				}
				for _, a := range f.agents {
					reuseCtx, reuseCancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer reuseCancel()
					h, e := a.Message(reuseCtx, "reuse")
					if e != nil {
						t.Fatal(e)
					}
					s := receive(t, f.backend.sessions)
					close(s.finish)
					if _, e = h.Wait(reuseCtx); e != nil {
						t.Fatal(e)
					}
				}
				if e := f.room.Close(); e != nil {
					t.Fatal(e)
				}
			})
		}
	}
}

func TestRoomPublicLifetimeParity(t *testing.T) {
	t.Parallel()
	runPublicLifetimeParity(t, "room")
}
func TestConnectionPublicLifetimeParity(t *testing.T) {
	t.Parallel()
	runPublicLifetimeParity(t, "connection")
}
func runPublicLifetimeParity(t *testing.T, pattern string) {
	for _, bounded := range []bool{false, true} {
		for _, action := range []string{"cancel", "stop", "close", "external", "context", "overflow"} {
			t.Run(fmt.Sprint(bounded, "/", action), func(t *testing.T) {
				t.Parallel()

				f := newPatternFixture(t, pattern, bounded, false, func(o *collab.RoomOptions) {
					if action == "overflow" {
						o.Collaboration.EventCapacity = 1
					}
				})
				f.work <- work("active")
				if a := receive(t, f.room.Admissions()); !a.Admitted {
					t.Fatal(a)
				}
				if action == "overflow" {
					done(t, f.room.Done())
					s := f.room.Snapshot()
					if !errors.Is(s.Err, agents.ErrCollaborationOverflow) || len(s.AssignedWork) != 1 || !s.AssignedWork[0].Settled {
						t.Fatal(s)
					}
					return
				}
				receive(t, f.backend.sessions)
				receive(t, f.backend.sessions)
				switch action {
				case "cancel":
					f.control <- collab.Control{CancelWorkID: "active"}
				case "stop":
					_ = f.room.Stop()
				case "close":
					closed := make(chan struct{})
					go func() { _ = f.room.Close(); close(closed) }()
					done(t, closed)
				case "external":
					closed := make(chan error, 1)
					go func() { closed <- f.agents[0].Close() }()
					if err := receive(t, closed); err != nil {
						t.Fatal(err)
					}
				case "context":
					f.cancel()
				}
				o := receive(t, f.room.Outcomes())
				if o.Work.Status != agents.WorkCancelled || !o.Work.Settled {
					t.Fatal(o)
				}
				if action == "cancel" || action == "external" {
					_ = f.room.Stop()
				}
				done(t, f.room.Done())
				if len(f.team.Ledger().Entries()) != 2 {
					t.Fatal("terminal accounting", f.team.Ledger().Entries())
				}
				for {
					select {
					case _, ok := <-f.room.Outcomes():
						if !ok {
							return
						}
						t.Fatal("duplicate outcome")
					default:
						t.Fatal("output not closed")
					}
				}
			})
		}
	}
}

func TestRoomPublicCallbackSettlement(t *testing.T) {
	t.Parallel()
	runPublicCallbackSettlement(t, "room")
}
func TestConnectionPublicCallbackSettlement(t *testing.T) {
	t.Parallel()

	runPublicCallbackSettlement(t, "connection")
}
func runPublicCallbackSettlement(t *testing.T, pattern string) {
	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			for _, ownership := range []bool{false, true} {
				for _, cancelled := range []bool{false, true} {
					t.Run(fmt.Sprint(bounded, "/", prebound, "/", ownership, "/", cancelled), func(t *testing.T) {
						t.Parallel()

						entered, release := make(chan struct{}), make(chan struct{})
						var once sync.Once
						t.Cleanup(func() { once.Do(func() { close(release) }) })
						op := agents.CollaborationOperation{Name: "effect", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, agents.CollaborationInvocation, json.RawMessage) (any, error) {
							close(entered)
							<-release
							return nil, nil
						}}
						f := newPatternFixture(t, pattern, bounded, prebound, func(o *collab.RoomOptions) {
							if ownership {
								o.Collaboration.WorkOwnership = &agents.WorkOwnershipOptions{}
							}
						}, op)
						// Register release after fixture cleanup so Fatal releases the callback first.
						t.Cleanup(func() { f.cancel(); once.Do(func() { close(release) }) })
						f.work <- work("callback")
						receive(t, f.room.Admissions())
						a, b := receive(t, f.backend.sessions), receive(t, f.backend.sessions)
						returned := make(chan struct{})
						go func() { _, _ = invoke(t, a, "effect", map[string]any{}); close(returned) }()
						done(t, entered)
						close(a.finish)
						close(b.finish)
						eventually(t, func() bool {
							return snapshot(t, f, "callback").Assignments[0].Outcome != nil && snapshot(t, f, "callback").Assignments[1].Outcome != nil
						})
						expected := agents.WorkCompleted
						if cancelled {
							expected = agents.WorkCancelled
							_ = f.room.Stop()
						} else {
							approve(t, f, "callback")
						}
						eventually(t, func() bool { return snapshot(t, f, "callback").Status == expected })
						close(f.work)
						select {
						case <-f.room.Done():
							t.Fatal("Done preceded actual callback settlement")
						default:
						}
						if snapshot(t, f, "callback").Settled {
							t.Fatal("semantic terminal erased callback")
						}
						once.Do(func() { close(release) })
						done(t, returned)
						if o := receive(t, f.room.Outcomes()); !o.Work.Settled {
							t.Fatal(o)
						}
						done(t, f.room.Done())
					})
				}

			}
		}
	}
}

func TestRoomPublicConfiguration(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	retain := func(r *collab.Room) {
		if r == nil {
			return
		}
		t.Cleanup(func() {
			cancel()
			closed := make(chan struct{})
			go func() { _ = r.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(3 * time.Second):
				t.Error("configuration cleanup deadline")
			}
			runtime.KeepAlive(r)
		})
	}
	required := []collab.ParticipantRequirement{{Participant: "a"}}
	for _, o := range []collab.RunRoomOptions{{RoomOptions: collab.RoomOptions{Required: required}}, {RoomOptions: collab.RoomOptions{Required: required}, MaxAdmittedWork: 1}, {RoomOptions: collab.RoomOptions{Required: required}, MaxElapsed: time.Second}, {RoomOptions: collab.RoomOptions{Required: required}, MaxAdmittedWork: -1, MaxElapsed: time.Second}} {
		r, e := collab.RunRoom(ctx, o)
		retain(r)
		if e == nil {
			t.Fatal("invalid bounded options")
		}
	}
	for _, c := range []agents.CollaborationOptions{{Work: make(chan agents.Work)}, {Control: make(chan agents.CollaborationControl)}, {AssignedWork: &agents.AssignedWorkOptions{Work: make(chan agents.AssignedWork)}}, {Room: &agents.CollaborationRoomOptions{Required: required}}} {
		r, e := collab.NewRoom(ctx, collab.RoomOptions{Required: required, Collaboration: c})
		retain(r)
		if e == nil {
			t.Fatal("duplicate input/profile owner")
		}
	}
	r, e := collab.NewRoom(ctx, collab.RoomOptions{Required: required})
	retain(r)
	if e != nil {
		t.Fatal(e)
	}
	if s := r.Snapshot(); s.Room.Ready || len(s.Room.Missing) == 0 {
		t.Fatal(s)
	}
	if e := r.Stop(); e != nil {
		t.Fatal(e)
	}
	done(t, r.Done())
}
