package collab_test

import (
	"context"
	"errors"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/collab"
	"runtime"
	"testing"
	"time"
)

func TestConnectionPublicConfigurationAndRequiredCatalog(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	retain := func(c *collab.Connection) {
		if c != nil {
			t.Cleanup(func() {
				cancel()
				closed := make(chan struct{})
				go func() { _ = c.Close(); close(closed) }()
				done(t, closed)
				runtime.KeepAlive(c)
			})
		}
	}
	for _, pair := range [][2]string{{}, {"a", "a"}, {"a", ""}} {
		c, e := collab.NewConnection(ctx, collab.ConnectionOptions{Participants: pair})
		retain(c)
		if !errors.Is(e, agents.ErrConnectionConfiguration) {
			t.Fatal(e)
		}
	}
	for _, bounds := range []collab.RunConnectionOptions{{}, {MaxAdmittedWork: 1}, {MaxElapsed: time.Second}, {MaxAdmittedWork: -1, MaxElapsed: time.Second}} {
		bounds.Participants = [2]string{"a", "b"}
		c, e := collab.RunConnection(ctx, bounds)
		retain(c)
		if e == nil {
			t.Fatal("invalid run bound")
		}
	}
	negative := -1
	tooMany := 4
	for _, r := range []*collab.ReviewReviseOptions{{Author: "a", Reviewer: "a"}, {Author: "a", Reviewer: "b", MaxRevisions: &negative}, {Author: "a", Reviewer: "b", MaxRevisions: &tooMany}, {Author: "a", Reviewer: "b", MaxGuidanceBytes: -1}} {
		c, e := collab.NewConnection(ctx, collab.ConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: r})
		retain(c)
		if e == nil {
			t.Fatal("invalid recipe options", r)
		}
	}
	c, e := collab.NewConnection(ctx, collab.ConnectionOptions{Participants: [2]string{"a", "b"}, ReviewRevise: &collab.ReviewReviseOptions{Author: "a", Reviewer: "b"}})
	retain(c)
	if e != nil {
		t.Fatal(e)
	}
	if c.Snapshot().Room.Ready {
		t.Fatal("missing members/policies ready")
	}
	ops, e := c.Tools("a")
	if e != nil || len(ops) != 6 {
		t.Fatal(len(ops), e)
	}
	if c.Core().AssignedAdmissions() != c.Admissions() || c.Core().AssignedOutcomes() != c.Outcomes() {
		t.Fatal("output relay")
	}
}
