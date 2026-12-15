package agents

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

type coordinatorForkBackend struct {
	*forkTestBackend
	runner Backend
}

func (b *coordinatorForkBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	return b.runner.Run(ctx, r, emit)
}

// The coordinator's direct membership commit must honor the same controller
// reservation as public Attach, including after outside-lock host validation.
func TestNativeForkCoordinatorMembershipReservation(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"authorization", "initialization", "grant_recheck"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()

			entered, release := make(chan struct{}), make(chan struct{})
			validated, validateRelease := make(chan struct{}), make(chan struct{})
			var releaseOnce, validateOnce, validatedOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			unblockValidation := func() { validateOnce.Do(func() { close(validateRelease) }) }
			b := newForkTestBackend()
			waitForRelease := func(ctx context.Context) error {
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if phase == "initialization" {
				b.onFork = func(ctx context.Context, _ NativeForkRequest) (NativeForkResult, error) {
					if err := waitForRelease(ctx); err != nil {
						return NativeForkResult{}, err
					}
					return NativeForkResult{State: ForkCreated, Guarantee: NativeHistory}, nil
				}
			}
			f := newCoordinatorFixture(t, false, func(o *CoordinatorOptions) {
				if phase == "grant_recheck" {
					o.ValidateGrants = func(ctx context.Context, _ CoordinatorRequest, _ CoordinatorDecision) error {
						validatedOnce.Do(func() { close(validated) })
						select {
						case <-validateRelease:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}
				}
			}, func(sessions chan<- collaborationToolSession) Backend {
				return &coordinatorForkBackend{forkTestBackend: b, runner: toolSessionBackend(sessions)}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			done := make(chan struct{})
			started := false
			t.Cleanup(func() {
				cancel()
				unblock()
				unblockValidation()
				if started {
					collabDone(t, done)
				}
			})
			s := f.start(t, "reserved-member", "a")
			source, err := f.team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			f.agents = append(f.agents, source)
			defer runtime.KeepAlive(source)
			if err = f.bridge.Bind(f.h, "d", source); err != nil {
				t.Fatal(err)
			}
			if _, err = coordinateCall(t, s, map[string]any{"action": "state", "key": "attach", "effects": CoordinatorEffects{Metadata: []CoordinatorMetadata{{Participant: "b", Values: map[string]string{"role": "proposed"}}}}}); err != nil {
				t.Fatal(err)
			}
			req := collabReceive(t, f.h.CoordinatorRequests())
			d := coordinatorDecisionFor(req, "reserved-attach", "update")
			d.Effects = CoordinatorEffects{
				Membership: []CoordinatorMembership{{Participant: "d", Agent: source}},
				Groups:     []CoordinatorGroup{{Name: "new-members", Participants: []string{"d"}}},
				Metadata:   []CoordinatorMetadata{{Participant: "d", Values: map[string]string{"role": "prepared"}}},
			}
			before := f.h.Snapshot()
			if phase == "grant_recheck" {
				d.Effects.Grants = []CoordinatorGrant{{Participant: "d", Operations: []string{"peer"}}}
				f.decisions <- d
				collabDone(t, validated)
			}
			options := allowFork(source)
			if phase != "initialization" {
				options.Authorize = func(ctx context.Context, _ NativeForkAuthorization) (bool, error) {
					err := waitForRelease(ctx)
					return err == nil, err
				}
			}
			type outcome struct {
				agent *Agent
				err   error
			}
			forked := make(chan outcome, 1)
			started = true
			go func() {
				defer close(done)
				a, _, err := f.team.Fork(ctx, source, options)
				forked <- outcome{a, err}
			}()
			collabDone(t, entered)
			if err := f.h.Attach("d", source); !errors.Is(err, ErrAgentBusy) {
				t.Fatal("public attachment bypassed reservation", err)
			}
			if _, err := source.Message(ctx, "competing work"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal("submission bypassed reservation", err)
			}
			if phase == "grant_recheck" {
				unblockValidation()
			} else {
				f.decisions <- d
			}
			if r := coordinatorResultFor(t, f.h, d.ID); r.Applied || !errors.Is(r.Err, ErrAgentBusy) {
				t.Fatal("transaction stole fork source ownership", r)
			}
			assertCoordinatorUnchanged(t, before, f.h.Snapshot())
			unblock()
			result := collabReceive(t, forked)
			if result.err != nil || result.agent == nil {
				t.Fatal("fork failed after rejected attachment", result.err)
			}
			defer runtime.KeepAlive(result.agent)
			d.ID = "released-attach"
			f.decisions <- d
			if r := coordinatorResultFor(t, f.h, d.ID); !r.Applied {
				t.Fatal("reservation was not released", r)
			}
			if len(f.h.Snapshot().Participants) != 4 {
				t.Fatal("prepared source did not attach after fork")
			}
			finishPeerSession(s)
		})
	}
}
