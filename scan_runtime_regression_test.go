package agents

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoginCancellationReturnsWithBlockedCallerInput(t *testing.T) {
	t.Parallel()
	ready := filepath.Join(t.TempDir(), "login-ready")
	b := fixtureRuntime(t, Codex, "FIXTURE_AUTH=expired", "FIXTURE_LOGIN_BLOCK=1", "FIXTURE_LOGIN_READY="+ready)
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- b.Login(ctx, Codex, LoginOptions{Mode: LoginHeadless, Stdin: reader, Stdout: io.Discard, Stderr: io.Discard})
	}()
	collabEventually(t, func() bool { _, err := os.Stat(ready); return err == nil })
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("login cancellation waited for caller input")
	}
}

func TestDirectNativeStartRejectsNonJSONOptionsWithoutPanic(t *testing.T) {
	t.Parallel()
	for _, value := range []any{math.NaN(), math.Inf(1), make(chan int), func() {}} {
		config := AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": map[string]any{"features.shell_tool": value}}}}
		err := (&SDKRuntime{}).Start(context.Background(), Request{AgentID: "invalid-native", Agent: config})
		if !errors.Is(err, ErrUnsupportedFeature) {
			t.Fatalf("invalid options were not rejected: %T %v", value, err)
		}
		assertSafeErrorTree(t, err)
	}
}
