package agents

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"
)

func TestConnectionFailureSchedulingIsBounded(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}

	// The subprocess keeps unrelated tests out of the process-wide resource count.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &connection{ctx: ctx, cancel: cancel, callbacks: make(map[string]context.CancelFunc), closeDone: make(chan struct{})}
	entered, release, ownerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { c.closeOnce.Do(func() { close(entered); <-release; close(c.closeDone) }); close(ownerDone) }()
	<-entered
	defer func() { close(release); <-ownerDone }()
	before := runtime.NumGoroutine()
	c.fail(errors.New("first failure"))
	for i := 0; i < 1024; i++ {
		c.callback("post-cancel", wireFrame{})
	}
	runtime.Gosched()
	if extra := runtime.NumGoroutine() - before; extra > 16 {
		t.Fatalf("failure spawned %d shutdown waiters", extra)
	}
	if c.failure().Error() != "first failure" {
		t.Fatal("first error was replaced", c.failure())
	}
}
func TestCanceledConnectionStopsFrameDispatch(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := &connection{ctx: ctx, cancel: cancel, callbacks: make(map[string]context.CancelFunc), closeDone: make(chan struct{}), events: make(chan wireFrame, 1), done: make(chan struct{}), maximum: 1 << 20}
	// Make any unexpected shutdown safe without a real child process.
	close(c.closeDone)
	c.closeOnce.Do(func() {})
	c.read(io.NopCloser(strings.NewReader("{\"type\":\"control_request\",\"request_id\":\"1\"}\n")))
	if c.err != nil {
		t.Fatal("canceled intake still dispatched a callback", c.err)
	}
	if len(c.callbacks) != 0 {
		t.Fatal("canceled intake admitted callback")
	}
}
