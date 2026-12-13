package agents

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"
)

var manualClockTestTime = time.Date(2001, 2, 3, 4, 5, 6, 7, time.UTC)

func manualClockForTest(t *testing.T, initial time.Time) *ManualCollaborationClock {
	t.Helper()
	c, err := NewManualCollaborationClock(initial)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func manualClockActiveTimers(c *ManualCollaborationClock) int {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return len(c.state.timers)
}
func manualClockNoTick(t *testing.T, timer CollaborationTimer) {
	t.Helper()
	select {
	case value, ok := <-timer.C():
		t.Fatalf("unexpected timer notification %v (open %v)", value, ok)
	default:
	}
}
func manualClockTick(t *testing.T, timer CollaborationTimer, want time.Time) {
	t.Helper()
	select {
	case value, ok := <-timer.C():
		if !ok || !value.Equal(want) {
			t.Fatalf("notification %v (open %v), want %v", value, ok, want)
		}
	default:
		t.Fatal("missing timer notification")
	}
	manualClockNoTick(t, timer)
}
func manualClockPanics(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		value := recover()
		err, ok := value.(error)
		if !ok || !errors.Is(err, ErrCollaborationClock) {
			t.Fatalf("panic %v, want ErrCollaborationClock", value)
		}
	}()
	f()
}
func manualClockWait(t *testing.T, done <-chan struct{}) {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		t.Fatal("manual clock operation did not finish")
	}
}

func TestManualCollaborationClockConstructorAndInvalidReceivers(t *testing.T) {
	t.Parallel()

	for _, initial := range []time.Time{
		{}, time.Date(0, 12, 31, 23, 59, 59, 0, time.UTC), time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.FixedZone("east", 3600)),
		time.Date(9999, 12, 31, 23, 59, 59, 0, time.FixedZone("west", -3600)),
	} {
		if clock, err := NewManualCollaborationClock(initial); clock != nil || !errors.Is(err, ErrCollaborationClock) {
			t.Fatalf("invalid initial time accepted: %v %v %v", initial, clock, err)
		}
	}
	for _, initial := range []time.Time{
		manualClockTestTime, time.Date(1, 1, 1, 0, 0, 0, 1, time.UTC), time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC),
		time.Date(2001, 2, 3, 4, 5, 6, 7, time.FixedZone("offset", -3600)), time.Now(),
	} {
		clock := manualClockForTest(t, initial)
		if got := clock.Now(); got != initial.Round(0).UTC() || got.Location() != time.UTC {
			t.Fatalf("normalization: %v != %v", got, initial.Round(0).UTC())
		}
		if manualClockActiveTimers(clock) != 0 {
			t.Fatal("new clock owns timers")
		}
	}
	for _, clock := range []*ManualCollaborationClock{nil, {}} {
		if !clock.Now().IsZero() {
			t.Fatal("invalid clock has a nonzero time")
		}
		for _, d := range []time.Duration{-1, 0, 1} {
			if err := clock.Advance(d); !errors.Is(err, ErrCollaborationClock) {
				t.Fatalf("invalid receiver Advance(%v): %v", d, err)
			}
		}
		manualClockPanics(t, func() { clock.NewTimer(time.Second) })
	}
}

func TestManualCollaborationClockThresholdsAndJump(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	early := clock.NewTimer(time.Second)
	equal := clock.NewTimer(2 * time.Second)
	later := clock.NewTimer(4 * time.Second)
	for _, timer := range []CollaborationTimer{early, equal, later} {
		if cap(timer.C()) != 1 {
			t.Fatal("timer channel is not one-buffered")
		}
		manualClockNoTick(t, timer)
	}
	if err := clock.Advance(0); err != nil || clock.Now() != manualClockTestTime {
		t.Fatalf("zero Advance: %v %v", clock.Now(), err)
	}
	if manualClockActiveTimers(clock) != 3 {
		t.Fatal("zero advance changed active timers")
	}
	if err := clock.Advance(time.Second - 1); err != nil {
		t.Fatal(err)
	}
	manualClockNoTick(t, early)
	if err := clock.Advance(1); err != nil {
		t.Fatal(err)
	}
	manualClockTick(t, early, manualClockTestTime.Add(time.Second))
	if early.Stop() {
		t.Fatal("fired timer still active")
	}
	manualClockNoTick(t, equal)
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	manualClockTick(t, equal, manualClockTestTime.Add(2*time.Second))
	if err := clock.Advance(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	manualClockTick(t, later, manualClockTestTime.Add(12*time.Second))
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("fired timers retained")
	}
	if err := clock.Advance(0); err != nil {
		t.Fatal(err)
	}
	for _, timer := range []CollaborationTimer{early, equal, later} {
		manualClockNoTick(t, timer)
	}
}

func TestManualCollaborationClockImmediateTimersAndStop(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	for _, d := range []time.Duration{0, -1, time.Duration(math.MinInt64)} {
		timer := clock.NewTimer(d)
		if timer.Stop() {
			t.Fatal("immediate timer was active")
		}
		manualClockTick(t, timer, manualClockTestTime)
	}
	stopped := clock.NewTimer(time.Hour)
	if !stopped.Stop() || stopped.Stop() {
		t.Fatal("active Stop is not once-only")
	}
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("stopped timer retained")
	}
	if err := clock.Advance(2 * time.Hour); err != nil {
		t.Fatal(err)
	}
	manualClockNoTick(t, stopped)
	// Stop does not drain an already published notification or close its channel.
	fired := clock.NewTimer(0)
	if fired.Stop() {
		t.Fatal("Stop retracted immediate firing")
	}
	manualClockTick(t, fired, clock.Now())
	manualClockNoTick(t, fired)
}

func TestManualCollaborationClockRejectedOperationsDoNotMutate(t *testing.T) {
	t.Parallel()

	end := time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	initial := end.Add(-2)
	clock := manualClockForTest(t, initial)
	timer := clock.NewTimer(2)
	for _, d := range []time.Duration{-1, 3, time.Duration(math.MaxInt64)} {
		if err := clock.Advance(d); !errors.Is(err, ErrCollaborationClock) {
			t.Fatalf("invalid Advance(%v): %v", d, err)
		}
		if clock.Now() != initial || manualClockActiveTimers(clock) != 1 {
			t.Fatal("failed advance mutated time or timers")
		}
		manualClockNoTick(t, timer)
	}
	manualClockPanics(t, func() { clock.NewTimer(3) })
	if clock.Now() != initial || manualClockActiveTimers(clock) != 1 {
		t.Fatal("timer overflow mutated clock")
	}
	if err := clock.Advance(2); err != nil || clock.Now() != end {
		t.Fatalf("last supported timestamp: %v %v", clock.Now(), err)
	}
	manualClockTick(t, timer, end)
	if err := clock.Advance(1); !errors.Is(err, ErrCollaborationClock) || clock.Now() != end {
		t.Fatalf("upper bound overflow: %v", err)
	}
	if err := clock.Advance(0); err != nil {
		t.Fatal(err)
	}
	manualClockPanics(t, func() { clock.NewTimer(1) })
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("overflow leaked timer")
	}
	// Large valid durations are not confused with arithmetic overflow.
	ordinary := manualClockForTest(t, manualClockTestTime)
	if err := ordinary.Advance(time.Duration(math.MaxInt64)); err != nil {
		t.Fatal(err)
	}
	if !ordinary.Now().Equal(manualClockTestTime.Add(time.Duration(math.MaxInt64))) {
		t.Fatal("large duration truncated")
	}
}

func TestManualCollaborationClockPublicationBeforeNotification(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	timer := clock.NewTimer(time.Second)
	signals, err := clock.advance(time.Second)
	if err != nil || len(signals) != 1 {
		t.Fatalf("staged advance: %d %v", len(signals), err)
	}
	if clock.Now() != manualClockTestTime.Add(time.Second) || manualClockActiveTimers(clock) != 0 {
		t.Fatal("time/timer publication waited for notification")
	}
	manualClockNoTick(t, timer)
	if timer.Stop() {
		t.Fatal("Stop retracted a firing awaiting notification")
	}
	// Another Advance progresses without consuming or delivering the held signals.
	if err := clock.Advance(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	manualClockNoTick(t, timer)
	deliverManualCollaborationClockSignals(signals)
	manualClockTick(t, timer, manualClockTestTime.Add(time.Second))
	if clock.Now() != manualClockTestTime.Add(3*time.Second) {
		t.Fatal("notification changed authoritative time")
	}
}

func TestManualCollaborationClockNoReadersAndRetiredTimers(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	const n = 2048
	timers := make([]CollaborationTimer, n)
	for i := range timers {
		timers[i] = clock.NewTimer(time.Second)
		if i%2 == 0 && !timers[i].Stop() {
			t.Fatal("fresh timer failed to stop")
		}
	}
	if manualClockActiveTimers(clock) != n/2 {
		t.Fatal("stopped timers accumulated")
	}
	done := make(chan struct{})
	var advanceErr error
	go func() { advanceErr = clock.Advance(time.Hour); close(done) }()
	manualClockWait(t, done)
	if advanceErr != nil {
		t.Fatal(advanceErr)
	}
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("fired timers accumulated")
	}
	for i, timer := range timers {
		if timer.Stop() {
			t.Fatal("retired timer active")
		}
		if i%2 == 0 {
			manualClockNoTick(t, timer)
		} else {
			manualClockTick(t, timer, manualClockTestTime.Add(time.Hour))
		}
	}
	// Clock advancement is independent of both SDK owner locks. This does not
	// exercise native guard integration or claim to prove final task admission.
	h := &Collaboration{}
	c := &controller{}
	h.mu.Lock()
	c.mu.Lock()
	done = make(chan struct{})
	go func() { advanceErr = clock.Advance(time.Second); close(done) }()
	completed := false
	select {
	case <-done:
		completed = true
	case <-time.After(3 * time.Second):
	}
	c.mu.Unlock()
	h.mu.Unlock()
	if !completed {
		manualClockWait(t, done)
		t.Fatal("clock depended on SDK owner locks")
	}
	if advanceErr != nil {
		t.Fatal(advanceErr)
	}
}

func TestManualCollaborationClockConcurrentAdvanceNowTimers(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	const workers = 8
	const rounds = 128
	var group sync.WaitGroup
	failures := make(chan string, workers)
	for worker := 0; worker < workers; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			previous := clock.Now()
			for i := 0; i < rounds; i++ {
				timer := clock.NewTimer(1)
				if err := clock.Advance(1); err != nil {
					failures <- err.Error()
					return
				}
				timer.Stop() // Stop may lose to either this or another worker's Advance.
				now := clock.Now()
				if now.Before(previous) {
					failures <- "Now moved backwards"
					return
				}
				previous = now
			}
		}()
	}
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	manualClockWait(t, done)
	close(failures)
	for failure := range failures {
		t.Fatal(failure)
	}
	if got, want := clock.Now(), manualClockTestTime.Add(workers*rounds); got != want {
		t.Fatalf("lost time advances: %v != %v", got, want)
	}
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("concurrent timers retained")
	}
}

func TestManualCollaborationClockStopFiringRace(t *testing.T) {
	t.Parallel()

	clock := manualClockForTest(t, manualClockTestTime)
	const n = 128
	timers := make([]CollaborationTimer, n)
	stopped := make([]bool, n)
	for i := range timers {
		timers[i] = clock.NewTimer(1)
	}
	start := make(chan struct{})
	failures := make(chan error, n)
	var group sync.WaitGroup
	for i := range timers {
		group.Add(2)
		go func(i int) { defer group.Done(); <-start; stopped[i] = timers[i].Stop() }(i)
		go func() {
			defer group.Done()
			<-start
			if err := clock.Advance(1); err != nil {
				failures <- err
			}
		}()
	}
	close(start)
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	manualClockWait(t, done)
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	if manualClockActiveTimers(clock) != 0 {
		t.Fatal("racing retired timers retained")
	}
	for i, timer := range timers {
		if timer.Stop() {
			t.Fatal("second Stop succeeded")
		}
		select {
		case at, ok := <-timer.C():
			if !ok || stopped[i] || !at.After(manualClockTestTime) || at.After(clock.Now()) {
				t.Fatalf("timer %d: stopped %v tick %v open %v", i, stopped[i], at, ok)
			}
		default:
			if !stopped[i] {
				t.Fatalf("timer %d neither stopped nor fired", i)
			}
		}
		manualClockNoTick(t, timer)
	}
}
