package client_test

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/zinde-ai/rations/go/client"
)

const noMaster = "partition 7 has no master right now"

func failingOver(context.Context) error { return status.Error(codes.Unavailable, noMaster) }

// theCalls are a read, a repeatable write and two writes that count.
var theCalls = []struct {
	name string
	// once says that the call must not run twice.
	once bool
	call func(ctx context.Context, c *client.Client) error
}{
	{"HashGet", false, func(ctx context.Context, c *client.Client) error {
		_, _, err := c.HashGet(ctx, "k", "f")
		return err
	}},
	{"HashSet", false, func(ctx context.Context, c *client.Client) error {
		_, err := c.HashSet(ctx, "k", client.Field{Name: "f", Value: []byte("v")})
		return err
	}},
	{"HashIncrement", true, func(ctx context.Context, c *client.Client) error {
		_, err := c.HashIncrement(ctx, "k", "n", 1)
		return err
	}},
	{"SuggestAdd with incr", true, func(ctx context.Context, c *client.Client) error {
		_, err := c.SuggestAdd(ctx, "d", "shoes", 1, true, nil)
		return err
	}},
}

// defaults connects a client that has its default settings but for opts.
func defaults(t *testing.T, target string, opts ...client.Option) *client.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := client.New(ctx, target, append(opts, client.WithWaitForConnection())...)
	ok(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestDefaultRetriesOutlastAFailover counts the requests of a client with its default settings, and
// takes the time. Calls that count are sent once, unless the pod says that it did not start them.
func TestDefaultRetriesOutlastAFailover(t *testing.T) {
	for _, server := range []struct {
		name   string
		answer func(context.Context) error
	}{
		{"unavailable", failingOver},
		{"not started", notStarted},
	} {
		for _, call := range theCalls {
			t.Run(server.name+"/"+call.name, func(t *testing.T) {
				t.Parallel()
				target, requests := startFailing(t, server.answer)
				c := defaults(t, target)
				start := time.Now()
				err := call.call(context.Background(), c)
				took := time.Since(start)
				if client.Code(err) != codes.Unavailable {
					t.Errorf("want UNAVAILABLE, got %v", err)
				}
				want, least := int32(20), 4*time.Second
				if call.once && server.name == "unavailable" {
					want, least = 1, 0
				}
				if got := requests.Load(); got != want || took < least || took >= 10*time.Second {
					t.Errorf("%d requests in %v, want %d in %v to 10s", got, took, want, least)
				}
			})
		}
	}
}

// TestACallOutOfTimeSaysWhyItsLastTryFailed: the limit passes in a wait between two tries, or during a
// try that gets no answer. It is the client's own limit or that of the caller's context.
func TestACallOutOfTimeSaysWhyItsLastTryFailed(t *testing.T) {
	const limit = 500 * time.Millisecond
	for _, silent := range []bool{false, true} {
		for _, own := range []bool{false, true} {
			for _, call := range theCalls[:2] {
				name := call.name
				if silent {
					name += ", a try without an answer"
				}
				if own {
					name += ", limit of the context"
				}
				t.Run(name, func(t *testing.T) {
					var tries atomic.Int32
					target, _ := startFailing(t, func(ctx context.Context) error {
						if tries.Add(1) > 3 && silent {
							<-ctx.Done()
							return ctx.Err()
						}
						return failingOver(ctx)
					})
					ctx := context.Background()
					var opts []client.Option
					if !own {
						opts = append(opts, client.WithTimeout(limit))
					}
					c := defaults(t, target, opts...)
					if own {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, limit)
						defer cancel()
					}
					start := time.Now()
					err := call.call(ctx, c)
					took := time.Since(start)
					if client.Code(err) != codes.DeadlineExceeded {
						t.Errorf("want DEADLINE_EXCEEDED, got %v", err)
					}
					if !strings.Contains(client.Message(err), noMaster) {
						t.Errorf("the error does not say why the last try failed: %v", err)
					}
					if took < limit-50*time.Millisecond || took > limit+time.Second {
						t.Errorf("it took %v, the limit is %v", took, limit)
					}
				})
			}
		}
	}
}

// TestMaxAttemptsIsTheNumberOfRequests counts the requests for numbers below and above the 5 tries
// that gRPC makes by itself, also of a write above the 256 KiB that gRPC keeps by default.
func TestMaxAttemptsIsTheNumberOfRequests(t *testing.T) {
	ctx := context.Background()
	quick := client.WithBackoff(time.Millisecond, 5*time.Millisecond)
	big := bytes.Repeat([]byte("x"), 1<<20)
	for _, n := range []int{1, 4, 5, 6, 8, 100} {
		target, requests := startFailing(t, failingOver)
		c := defaults(t, target, client.WithMaxAttempts(n), quick)
		check := func(name string, want int, err error) {
			t.Helper()
			if got := requests.Swap(0); int(got) != want || client.Code(err) != codes.Unavailable {
				t.Errorf("%s with %d tries: %v after %d requests, want UNAVAILABLE after %d", name, n, err, got, want)
			}
		}
		for _, call := range theCalls {
			want := n
			if call.once {
				want = 1
			}
			check(call.name, want, call.call(ctx, c))
		}
		_, err := c.HashSet(ctx, "k", client.Field{Name: "f", Value: big})
		check("HashSet of 1 MiB", n, err)
	}
}

func TestMaxAttemptsIsFrom1To100(t *testing.T) {
	for n, good := range map[int]bool{-1: false, 0: false, 1: true, 6: true, 100: true, 101: false} {
		c, err := client.New(context.Background(), "dns:///127.0.0.1:1", client.WithMaxAttempts(n))
		if (err == nil) != good {
			t.Errorf("WithMaxAttempts(%d): %v", n, err)
		}
		if err == nil {
			_ = c.Close()
		}
	}
}
