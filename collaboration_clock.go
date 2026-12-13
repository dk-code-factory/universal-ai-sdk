package agents

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrCollaborationClock identifies invalid or unsupported clock configuration
// and invalid manual-clock operations. Rejected operations do not change time
// or active timers.
var ErrCollaborationClock = errors.New("invalid collaboration clock")

// ManualCollaborationClock implements CollaborationClock using SDK-owned time.
// Time advances only through Advance. Construct it with NewManualCollaborationClock;
// a nil or zero value is invalid. Now returns zero for an invalid clock, Advance
// returns ErrCollaborationClock, and NewTimer panics with ErrCollaborationClock.
// Methods are safe for concurrent use and never wait for timer consumers.
// Use the same clock pointer for owners that must share one configured domain.
type ManualCollaborationClock struct {
	state *manualCollaborationClockState
}

// manualCollaborationClockState owns only time and active timers. In particular,
// no method acquires collaboration/controller locks or invokes host callbacks.
// Future concrete admission checks may read now while holding mu, ordering their
// permission transition against Advance without calling an injected clock.
type manualCollaborationClockState struct {
	mu     sync.Mutex
	now    time.Time
	timers map[*manualCollaborationTimer]struct{}
}

type manualCollaborationTimer struct {
	clock   *manualCollaborationClockState
	at      time.Time
	channel chan time.Time
	active  bool // protected by clock.mu; fired and stopped timers are inactive
}

type manualCollaborationClockSignal struct {
	timer *manualCollaborationTimer
	at    time.Time
}

var _ CollaborationClock = (*ManualCollaborationClock)(nil)
var _ CollaborationTimer = (*manualCollaborationTimer)(nil)

// NewManualCollaborationClock creates a clock in the UTC calendar range 1..9999.
// The initial value must be nonzero, including after UTC normalization. A local
// timezone or monotonic component is not retained as a separate time domain.
func NewManualCollaborationClock(initial time.Time) (*ManualCollaborationClock, error) {
	now := initial.Round(0).UTC()
	if !validManualCollaborationTime(now) {
		return nil, fmt.Errorf("%w: invalid_initial_time", ErrCollaborationClock)
	}
	return &ManualCollaborationClock{state: &manualCollaborationClockState{now: now, timers: make(map[*manualCollaborationTimer]struct{})}}, nil
}

func validManualCollaborationTime(value time.Time) bool {
	return !value.IsZero() && value.Year() >= 1 && value.Year() <= 9999
}

func manualCollaborationTimeAfter(now time.Time, d time.Duration) (time.Time, error) {
	if d < 0 {
		return time.Time{}, fmt.Errorf("%w: backwards_advance", ErrCollaborationClock)
	}
	next := now.Add(d)
	if !validManualCollaborationTime(next) || next.Before(now) || (d > 0 && !next.After(now)) || next.Sub(now) != d {
		return time.Time{}, fmt.Errorf("%w: time_overflow", ErrCollaborationClock)
	}
	return next, nil
}

// Now returns the current SDK time. It does not consult the system clock.
func (c *ManualCollaborationClock) Now() time.Time {
	if c == nil || c.state == nil {
		return time.Time{}
	}
	state := c.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.now
}

// NewTimer schedules one buffered notification. Nonpositive durations notify
// immediately with the current SDK time. Positive timers notify with the SDK
// time of the Advance that makes them due, which can be later than their deadline.
// No goroutine is started. Invalid clocks or deadlines outside the supported
// calendar range panic with an error matching ErrCollaborationClock.
func (c *ManualCollaborationClock) NewTimer(d time.Duration) CollaborationTimer {
	if c == nil || c.state == nil {
		panic(fmt.Errorf("%w: uninitialized_clock", ErrCollaborationClock))
	}
	state := c.state
	state.mu.Lock()
	timer := &manualCollaborationTimer{clock: state, channel: make(chan time.Time, 1)}
	if d <= 0 {
		timer.at = state.now
		state.mu.Unlock()
		deliverManualCollaborationClockSignals([]manualCollaborationClockSignal{{timer: timer, at: timer.at}})
		return timer
	}
	at, err := manualCollaborationTimeAfter(state.now, d)
	if err != nil {
		state.mu.Unlock()
		panic(err)
	}
	timer.at = at
	timer.active = true
	state.timers[timer] = struct{}{}
	state.mu.Unlock()
	return timer
}

// newTimerAt registers an existing absolute deadline atomically against Advance.
// Unlike Now followed by NewTimer, advancing between observation and registration
// cannot move the deadline. Due timers publish once after releasing clock.mu.
func (state *manualCollaborationClockState) newTimerAt(at time.Time) CollaborationTimer {
	state.mu.Lock()
	timer := &manualCollaborationTimer{clock: state, at: at, channel: make(chan time.Time, 1)}
	now := state.now
	due := !now.Before(at)
	if !due {
		timer.active = true
		state.timers[timer] = struct{}{}
	}
	state.mu.Unlock()
	if due {
		deliverManualCollaborationClockSignals([]manualCollaborationClockSignal{{timer: timer, at: now}})
	}
	return timer
}

func (t *manualCollaborationTimer) C() <-chan time.Time { return t.channel }

// Stop removes an active timer without closing or draining its channel. A timer
// is already fired once Advance publishes it as due, even if its notification
// has not yet been delivered. Stop then returns false and cannot retract it.
func (t *manualCollaborationTimer) Stop() bool {
	state := t.clock
	state.mu.Lock()
	defer state.mu.Unlock()
	if !t.active {
		return false
	}
	t.active = false
	delete(state.timers, t)
	return true
}

// Advance publishes a nonnegative change before sending due notifications.
// Notifications never block, even if no consumer is reading. Negative changes
// and calendar overflow fail without changing the clock or any timer.
func (c *ManualCollaborationClock) Advance(d time.Duration) error {
	signals, err := c.advance(d)
	if err != nil {
		return err
	}
	deliverManualCollaborationClockSignals(signals)
	return nil
}

// advance separates authoritative publication from notification. Its returned
// signals are owned by the caller and delivered once; they are not retained in
// another clock queue. Same-package tests can postpone delivery to demonstrate
// that fresh SDK time does not depend on receiver/lifecycle progress.
func (c *ManualCollaborationClock) advance(d time.Duration) ([]manualCollaborationClockSignal, error) {
	if c == nil || c.state == nil {
		return nil, fmt.Errorf("%w: uninitialized_clock", ErrCollaborationClock)
	}
	state := c.state
	state.mu.Lock()
	defer state.mu.Unlock()
	next, err := manualCollaborationTimeAfter(state.now, d)
	if err != nil {
		return nil, err
	}
	state.now = next
	var signals []manualCollaborationClockSignal
	for timer := range state.timers {
		if !next.Before(timer.at) {
			timer.active = false
			delete(state.timers, timer)
			signals = append(signals, manualCollaborationClockSignal{timer: timer, at: next})
		}
	}
	return signals, nil
}

func deliverManualCollaborationClockSignals(signals []manualCollaborationClockSignal) {
	for _, signal := range signals {
		select {
		case signal.timer.channel <- signal.at:
		default:
		}
	}
}
