package agents

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type livenessForwardValueKey struct{}
type livenessForwardChildKey struct{}
type livenessForwardTurn struct {
	ctx     context.Context
	request Request
}
type livenessForwardResult struct {
	ctx  context.Context
	task *TaskHandle
	err  error
}

// Keep the real native Start/Close and callback machinery, while translating
// only the reminder prompt to the existing offline request_input scenario.
type livenessForwardNative struct {
	*SDKRuntime
	turns chan<- livenessForwardTurn
}

func (b *livenessForwardNative) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	select {
	case b.turns <- livenessForwardTurn{ctx, r}:
	case <-ctx.Done():
		return Response{}, ctx.Err()
	}
	if strings.Contains(r.Prompt, `"Goal":"initial goal"`) {
		return Response{Text: "initial answer"}, nil
	}
	r.Prompt = "input"
	return b.SDKRuntime.Run(ctx, r, emit)
}

func livenessForwardAgent(t *testing.T, backend Backend, config AgentConfig, queued chan<- Event) (*Orchestrator, *Agent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	team, err := New(Options{Backend: backend, Concurrency: 1, Prices: testPrices(), Agents: map[string]AgentConfig{"agent": config}, OnEvent: func(e Event) {
		if e.Type == "task.queued" {
			select {
			case queued <- e:
			default:
			}
		}
	}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var agent *Agent
	t.Cleanup(func() {
		cancel()
		closed := make(chan error, 1)
		go func() { closed <- team.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("forwarding team cleanup timed out")
		}
		runtime.KeepAlive(agent)
	})
	agent, err = team.Start(ctx, "agent")
	if err != nil {
		t.Fatal(err)
	}
	return team, agent
}

func TestWorkLivenessAcceptedContextForwarding(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"backend", "native_input"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			queued := make(chan Event, 16)
			auxTurns := make(chan livenessForwardTurn, 2)
			auxCanceled := make(chan Request, 2)
			auxBackend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				select {
				case auxTurns <- livenessForwardTurn{ctx, r}:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
				<-ctx.Done()
				select {
				case auxCanceled <- r:
				default:
				}
				return Response{Text: "actual forwarded partial", Accounting: testAccounting()}, ctx.Err()
			})
			// Separate controllers/Orchestrators have free native capacity while the
			// source reminder holds its own concurrency-one permit. No nested Wait.
			plainTeam, plain := livenessForwardAgent(t, auxBackend, AgentConfig{Provider: Codex}, queued)
			derivedInput := make(chan Work, 1)
			derived := newCollaborationTest(t, CollaborationOptions{Work: derivedInput})
			derivedBridge := mustBridge(t, CollaborationWorkOperation())
			derivedTeam, derivedAgent := livenessForwardAgent(t, auxBackend, AgentConfig{Provider: Codex, Tools: []Tool{derivedBridge.Tool()}}, queued)
			if err := derivedBridge.Bind(derived, "derived", derivedAgent); err != nil {
				t.Fatal(err)
			}
			if err := derived.Attach("derived", derivedAgent); err != nil {
				t.Fatal(err)
			}

			release := make(chan struct{})
			var once sync.Once
			forwarded := make(chan livenessForwardResult, 1)
			forward := func(ctx context.Context) (string, error) {
				task, err := plain.Message(ctx, "forwarded plain")
				select {
				case derivedInput <- Work{ID: "derived", Goal: "forwarded work", Assignee: "derived", Context: context.WithValue(ctx, livenessForwardChildKey{}, "child")}:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				select {
				case forwarded <- livenessForwardResult{ctx, task, err}:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				select {
				case <-release:
					return "forwarding complete", nil
				case <-ctx.Done():
					return "forwarding canceled", ctx.Err()
				}
			}
			turns := make(chan livenessForwardTurn, 2)
			var backend Backend = backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				select {
				case turns <- livenessForwardTurn{ctx, r}:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
				if strings.Contains(r.Prompt, `"Goal":"initial goal"`) {
					return Response{Text: "initial answer"}, nil
				}
				text, err := forward(ctx)
				return Response{Text: text, Accounting: testAccounting()}, err
			})
			config := AgentConfig{Provider: Codex}
			if mode == "native_input" {
				backend = &livenessForwardNative{SDKRuntime: fixtureRuntime(t, Codex), turns: turns}
				config.OnInput = func(ctx context.Context, question string) (string, error) {
					if question != "Which language?" {
						return "", errors.New("unexpected native input question")
					}
					return forward(ctx)
				}
			}
			clock := newCoordinatorClock()
			input := make(chan AssignedWork, 1)
			control := make(chan CollaborationControl, 1)
			h := newCollaborationTest(t, CollaborationOptions{Control: control, AssignedWork: &AssignedWorkOptions{Work: input, StatusPolicy: rejectWorkPolicy}, WorkLiveness: livenessOptions(clock)})
			bridge := mustBridge(t, CollaborationWorkOperation())
			config.Tools = []Tool{bridge.Tool()}
			mainTeam, main := livenessForwardAgent(t, backend, config, queued)
			if err := bridge.Bind(h, "source", main); err != nil {
				t.Fatal(err)
			}
			if err := h.Attach("source", main); err != nil {
				t.Fatal(err)
			}
			workCtx, cancelWork := context.WithTimeout(context.WithValue(context.Background(), livenessForwardValueKey{}, "normal value"), 10*time.Second)
			defer cancelWork()
			// Fatal-safe release precedes the owners' bounded cancel/Close cleanup.
			t.Cleanup(func() {
				cancelWork()
				once.Do(func() { close(release) })
				runtime.KeepAlive([]*Agent{main, plain, derivedAgent})
			})
			input <- AssignedWork{ID: "source", Goal: "initial goal", Context: workCtx, Assignments: []WorkAssignment{{Participant: "source", Responsibility: "implement"}}}
			if a := collabReceive(t, h.AssignedAdmissions()); !a.Admitted {
				t.Fatal(a)
			}
			initial := collabReceive(t, turns)
			livenessAwait(t, h, func(s CollaborationSnapshot) bool { return s.AssignedWork[0].Assignments[0].Outcome != nil })
			livenessTick(h, clock, 100*time.Millisecond)
			reminder := collabReceive(t, turns)
			result := collabReceive(t, forwarded)
			if a := collabReceive(t, derived.Admissions()); !a.Admitted {
				t.Fatal(a)
			}
			// Observe real controller acceptance OR actual rejection for derived work.
			// In the before-fix control both forwarding errors remain diagnosable.
			collabEventually(t, func() bool {
				s := derived.Snapshot().Delivery
				return len(s.Work) == 1 && len(s.Work[0].Announcements) == 1 && (s.Work[0].Announcements[0].Accepted || s.Work[0].Announcements[0].Err != nil)
			})
			announcement := derived.Snapshot().Delivery.Work[0].Announcements[0]
			if result.err != nil || result.task == nil || !announcement.Accepted || announcement.Err != nil {
				t.Fatalf("accepted reminder context forwarding failed: Message=%v (stale=%t); derived announcement=%v (stale=%t)", result.err, errors.Is(result.err, ErrWorkStatusStale), announcement.Err, errors.Is(announcement.Err, ErrWorkStatusStale))
			}
			if reminder.request.TaskID == "" || reminder.request.TaskID == initial.request.TaskID || reminder.request.WorkID != "source" {
				t.Fatal(initial.request, reminder.request)
			}
			row := livenessRow(t, h, "source", "source")
			if len(row.Pings) != 1 || !row.Pings[0].Accepted || row.Pings[0].TaskID != reminder.request.TaskID {
				t.Fatal(row)
			}
			authority := initial.ctx.Value(assignmentContextKey{})
			deadline, hasDeadline := reminder.ctx.Deadline()
			if authority == nil || !hasDeadline {
				t.Fatal("missing original assignment authority/deadline")
			}
			seen := map[string]livenessForwardTurn{}
			for i := 0; i < 2; i++ {
				turn := collabReceive(t, auxTurns)
				seen[turn.request.Prompt] = turn
				gotDeadline, ok := turn.ctx.Deadline()
				guard, _ := turn.ctx.Value(nativeIntentGuardKey{}).(*nativeIntentGuard)
				if turn.ctx.Err() != nil || turn.ctx.Value(livenessForwardValueKey{}) != "normal value" || turn.ctx.Value(assignmentContextKey{}) != authority || !ok || !gotDeadline.Equal(deadline) || guard != nil {
					t.Fatal("execution context propagation changed", turn.request, turn.ctx.Err())
				}
			}
			plainTurn, plainOK := seen["forwarded plain"]
			derivedTurn, derivedOK := seen["forwarded work"]
			if !plainOK || !derivedOK || plainTurn.request.WorkID != "" || derivedTurn.request.WorkID != "derived" || derivedTurn.request.TaskID != announcement.TaskID || derivedTurn.ctx.Value(livenessForwardChildKey{}) != "child" {
				t.Fatal(seen, announcement)
			}
			if result.ctx.Err() != nil || result.ctx.Value(assignmentContextKey{}) != authority || result.ctx.Value(livenessForwardValueKey{}) != "normal value" {
				t.Fatal("source callback context changed")
			}
			// All four actual task.queued events precede the Backend.Run observations.
			taskIDs := map[string]bool{initial.request.TaskID: true, reminder.request.TaskID: true, plainTurn.request.TaskID: true, derivedTurn.request.TaskID: true}
			if len(taskIDs) != 4 || taskIDs[""] {
				t.Fatal("missing/distinct actual task identities", taskIDs)
			}
			for i := 0; i < 4; i++ {
				e := collabReceive(t, queued)
				if !taskIDs[e.TaskID] {
					t.Fatal("unattributed accepted task", e)
				}
				delete(taskIDs, e.TaskID)
			}
			once.Do(func() { close(release) })
			for i := 0; i < 2; i++ {
				collabReceive(t, auxCanceled)
			}
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer waitCancel()
			plainResult, plainErr := result.task.Wait(waitCtx)
			if !errors.Is(plainErr, context.Canceled) || errors.Is(plainErr, context.DeadlineExceeded) || plainResult.TaskID != plainTurn.request.TaskID {
				t.Fatal(plainResult, plainErr)
			}
			outcome := collabReceive(t, derived.Outcomes())
			if !errors.Is(outcome.Outcome.Err, context.Canceled) || errors.Is(outcome.Outcome.Err, context.DeadlineExceeded) || outcome.Outcome.Result.TaskID != derivedTurn.request.TaskID {
				t.Fatal(outcome)
			}
			if plainTurn.ctx.Err() != context.Canceled || derivedTurn.ctx.Err() != context.Canceled || result.ctx.Err() != context.Canceled {
				t.Fatal("parent execution cancellation did not reach descendants")
			}
			livenessAwait(t, h, func(s CollaborationSnapshot) bool { return !s.WorkLiveness[0].PhysicalOutstanding })
			row = livenessRow(t, h, "source", "source")
			if row.Generation != 1 || row.PingsIssued != 1 || row.Pings[0].Err != nil {
				t.Fatal("forwarding altered original reminder authority/outcome", row)
			}
			for _, pair := range []struct {
				team *Orchestrator
				ids  []string
			}{{mainTeam, []string{initial.request.TaskID, reminder.request.TaskID}}, {plainTeam, []string{plainTurn.request.TaskID}}, {derivedTeam, []string{derivedTurn.request.TaskID}}} {
				entries := pair.team.Ledger().Entries()
				counts := map[string]int{}
				for _, e := range entries {
					counts[e.TaskID]++
				}
				if len(entries) != len(pair.ids) {
					t.Fatal("fictional or duplicated accepted accounting", entries)
				}
				for _, id := range pair.ids {
					if counts[id] != 1 {
						t.Fatal("accepted task must settle exactly once", id, entries)
					}
				}
			}
			control <- CollaborationControl{CancelWorkID: "source"}
			collabReceive(t, h.AssignedOutcomes())
			close(input)
			close(derivedInput)
			collabDone(t, h.Done())
			collabDone(t, derived.Done())
			runtime.KeepAlive([]*Agent{main, plain, derivedAgent})
		})
	}
}
