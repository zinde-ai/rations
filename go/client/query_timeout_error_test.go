package client_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/zinde-ai/rations/go/client"
)

// timeLimit is the server's error for a passed time limit; which says whose it was.
func timeLimit(which string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		_ = grpc.SetTrailer(ctx, metadata.Pairs("rations-time-limit", which))
		return status.Error(codes.DeadlineExceeded, "the query took too long")
	}
}

// TestTimeLimitIsNotRetried: the error of a passed limit comes back after one request, and
// IsQueryTimeout is true only for a passed timeout_ms.
func TestTimeLimitIsNotRetried(t *testing.T) {
	ctx := context.Background()
	for _, server := range []struct {
		name    string
		answer  func(ctx context.Context) error
		timeout time.Duration
		query   bool
	}{
		{"timeout_ms", timeLimit("timeout_ms"), 5 * time.Second, true},
		{"the client's deadline", timeLimit("client_deadline"), 5 * time.Second, false},
		{"another deadline", func(context.Context) error {
			return status.Error(codes.DeadlineExceeded, "timeout_ms")
		}, 5 * time.Second, false},
		{"no answer", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 200 * time.Millisecond, false},
	} {
		target, requests := startFailing(t, server.answer)
		c := connect(t, target, client.WithTimeout(server.timeout), client.WithBackoff(5*time.Millisecond, 20*time.Millisecond))
		search := &client.SearchOptions{Timeout: time.Minute}
		aggregate := &client.AggregateOptions{Timeout: time.Minute}
		for name, call := range map[string]func() error{
			"Search":          func() error { _, err := c.Search(ctx, "i", "*", search); return err },
			"SearchPrefix":    func() error { _, err := c.SearchPrefix(ctx, "i:", "*", search); return err },
			"Aggregate":       func() error { _, err := c.Aggregate(ctx, "i", "*", aggregate); return err },
			"AggregatePrefix": func() error { _, err := c.AggregatePrefix(ctx, "i:", "*", aggregate); return err },
			"AggregateCursor": func() error { _, err := c.AggregateCursor(ctx, "i", "*", 1, aggregate); return err },
		} {
			requests.Store(0)
			err := call()
			if got := requests.Load(); client.Code(err) != codes.DeadlineExceeded || got != 1 {
				t.Errorf("%s, %s: %v after %d requests, want DEADLINE_EXCEEDED after 1", server.name, name, err, got)
			}
			if got := client.IsQueryTimeout(err); got != server.query {
				t.Errorf("%s, %s: IsQueryTimeout(%v) = %v", server.name, name, err, got)
			}
		}
	}
	for _, err := range []error{nil, context.DeadlineExceeded} {
		if client.IsQueryTimeout(err) {
			t.Errorf("IsQueryTimeout(%v) = true", err)
		}
	}
}
