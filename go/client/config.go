package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/zinde-ai/rations/go/client/pb"
)

// Option changes how a client connects, balances and retries.
type Option func(*config)

type config struct {
	timeout           time.Duration
	connectTimeout    time.Duration
	maxAttempts       int
	initialBackoff    time.Duration
	maxBackoff        time.Duration
	resolveInterval   time.Duration
	maxMessageBytes   int
	waitForConnection bool
	dialOptions       []grpc.DialOption
}

func defaultConfig() config {
	return config{
		timeout:         10 * time.Second,
		connectTimeout:  3 * time.Second,
		maxAttempts:     20,
		initialBackoff:  50 * time.Millisecond,
		maxBackoff:      500 * time.Millisecond,
		resolveInterval: 30 * time.Second,
		maxMessageBytes: 256 << 20,
	}
}

func (c config) validate() error {
	switch {
	case c.maxAttempts < 1 || c.maxAttempts > maxAttemptsLimit:
		return fmt.Errorf("rations client: max attempts must be from 1 to %d, got %d", maxAttemptsLimit, c.maxAttempts)
	case c.initialBackoff <= 0 || c.maxBackoff < c.initialBackoff:
		return errors.New("rations client: backoff must be positive and the maximum no less than the initial wait")
	case c.maxMessageBytes <= 0:
		return errors.New("rations client: the message size limit must be positive")
	}
	return nil
}

// maxAttemptsLimit is the most tries that can be asked for. It guards against a typing mistake.
const maxAttemptsLimit = 100

// WithTimeout sets how long one call may take, retries included, when the context given to the
// call has no deadline. When the time is over the call fails with DEADLINE_EXCEEDED, and the text says
// why the last try failed. The default is 10 seconds; zero or less means no limit. When [Client.HashSetMany] sends several requests, each of them may take that long.
func WithTimeout(d time.Duration) Option { return func(c *config) { c.timeout = d } }

// WithConnectTimeout sets how long opening one connection may take. The default is 3 seconds.
func WithConnectTimeout(d time.Duration) Option { return func(c *config) { c.connectTimeout = d } }

// WithMaxAttempts sets the most tries of a retryable call, the first included, from 1 (no
// retry) to 100. With the default, 20, the waits between the tries add up to 4 to 8 seconds, longer than
// a failover takes. Set fewer for a quick error: with 4, a call waits at most 0.35 seconds between its tries.
func WithMaxAttempts(n int) Option { return func(c *config) { c.maxAttempts = n } }

// WithBackoff sets the wait before the second try of a call and the longest wait between two
// tries; the wait doubles from try to try, and each is shortened by up to half at random. The defaults
// are 50 ms and 500 ms.
func WithBackoff(initial, max time.Duration) Option {
	return func(c *config) { c.initialBackoff, c.maxBackoff = initial, max }
}

// WithResolveInterval sets how often the target names are resolved again, so pods that came and
// went are found. The default is 30 seconds; zero or less turns the timer off (the names are then
// resolved again only when a connection fails). It applies to "dns:///" targets and plain
// "host:port" ones.
func WithResolveInterval(d time.Duration) Option { return func(c *config) { c.resolveInterval = d } }

// WithMaxMessageBytes sets the largest message sent or received, in bytes. The default is 256 MiB
// (gRPC's own limit is 4 MiB).
func WithMaxMessageBytes(n int) Option { return func(c *config) { c.maxMessageBytes = n } }

// WithWaitForConnection makes New wait until a pod is reachable, or its context is done.
func WithWaitForConnection() Option { return func(c *config) { c.waitForConnection = true } }

// WithDialOptions adds gRPC dial options, such as transport credentials for TLS (the client
// uses plain text otherwise) or an interceptor. They come after the client's own and win.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(c *config) { c.dialOptions = append(c.dialOptions, opts...) }
}

func backoffConfig(c config) backoff.Config {
	return backoff.Config{
		BaseDelay:  c.initialBackoff,
		Multiplier: 1.6,
		Jitter:     0.2,
		MaxDelay:   c.maxBackoff,
	}
}

// kind says what a call may do when it fails.
type kind int

const (
	// kindRead is a read: tried again after UNAVAILABLE.
	kindRead kind = iota
	// kindIdempotent is a write that gives the same result when done twice: tried again.
	kindIdempotent
	// kindOnce is a write that would count twice (or a cursor read, which moves the cursor): not
	// tried again once a pod may have started it (see retry).
	kindOnce
)

// methodKinds is what each method of the Rations service is. A test checks that it holds every
// method of the service, so a new call cannot be left out.
var methodKinds = map[string]kind{
	"CreateIndex": kindOnce, "AlterIndex": kindOnce, "DropIndex": kindOnce,
	"ListIndexes": kindRead, "GetIndex": kindRead,
	"AddAlias": kindOnce, "UpdateAlias": kindOnce, "DeleteAlias": kindOnce,
	"TagValues": kindRead, "Analyze": kindRead,
	"SetSynonymGroup": kindIdempotent, "DeleteSynonymGroup": kindOnce, "SynonymGroups": kindRead,

	"HashSet": kindIdempotent, "HashSetMany": kindIdempotent,
	"HashGet": kindRead, "HashGetMany": kindRead, "HashGetAll": kindRead,
	"HashRemove": kindIdempotent, "HashSetIfAbsent": kindOnce, "HashHas": kindRead, "HashLen": kindRead,
	"HashFieldNames": kindRead, "HashFieldValues": kindRead, "HashFieldLen": kindRead,
	"HashIncrement": kindOnce, "HashIncrementFloat": kindOnce,
	"HashRandomFields": kindRead, "HashFieldsMatching": kindRead,
	"DeleteKeys": kindIdempotent, "KeyExists": kindRead, "ListKeys": kindRead,
	"ExpireKey": kindIdempotent, "ExpireKeyAt": kindIdempotent,
	"KeyTtl": kindRead, "PersistKey": kindIdempotent,

	"Search": kindRead, "Aggregate": kindRead,
	"AggregateCursor": kindOnce, "CursorRead": kindOnce, "CursorDelete": kindOnce,
	"CursorSweep": kindIdempotent,

	// SuggestAdd with incr is kindOnce: retry looks at the request.
	"SuggestAdd": kindIdempotent, "SuggestGet": kindRead, "SuggestDelete": kindOnce, "SuggestLen": kindRead,
}

// serviceName is the gRPC service the typed calls belong to.
const serviceName = "rations.v1.Rations"

// serviceConfig is the gRPC service config of the client: round robin over the pods. It has no retry
// policy, because gRPC makes at most 5 tries and does not say why the last one failed when the time is
// over: every try is made by retry.
const serviceConfig = `{"loadBalancingConfig":[{"round_robin":{}}]}`

// notStartedKey is the metadata key of an UNAVAILABLE whose call was certainly not started (see the
// top of the proto file).
const notStartedKey = "rations-not-started"

// timeLimitKey is the metadata key of a DEADLINE_EXCEEDED with which the server ended a query at its time
// limit (see the top of the proto file).
const timeLimitKey = "rations-time-limit"

// timeLimitQuery is the value of timeLimitKey when that limit was the query's own Timeout.
const timeLimitQuery = "timeout_ms"

// retry makes the tries of a call, with growing waits between them. After UNAVAILABLE a call that may
// be repeated is tried again, and one that must not run twice only when the pod says that it did not
// start it.
func (c config) retry(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	once := methodKinds[strings.TrimPrefix(method, "/"+serviceName+"/")] == kindOnce
	if add, ok := req.(*pb.SuggestAddRequest); ok {
		once = once || add.GetIncr()
	}
	wait := c.initialBackoff
	var last error
	for try := 1; ; try++ {
		var trailer metadata.MD
		err := invoke(ctx, method, req, reply, conn, append(slices.Clone(opts), grpc.Trailer(&trailer))...)
		if hasCode(err, codes.DeadlineExceeded) {
			if slices.Contains(trailer.Get(timeLimitKey), timeLimitQuery) {
				return &queryTimeoutError{err}
			}
			return outOfTime(err, last)
		}
		if !hasCode(err, codes.Unavailable) || try >= c.maxAttempts {
			return err
		}
		if once && len(trailer.Get(notStartedKey)) == 0 {
			return err
		}
		last = err
		// Shortened by up to half at random, so that clients do not all come back at once.
		timer := time.NewTimer(wait/2 + rand.N(wait/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return outOfTime(status.FromContextError(ctx.Err()).Err(), last)
		case <-timer.C:
		}
		wait = min(2*wait, c.maxBackoff)
	}
}

// outOfTime adds to a DEADLINE_EXCEEDED why the try before failed, if there was one.
func outOfTime(err, last error) error {
	if last == nil || !hasCode(err, codes.DeadlineExceeded) {
		return err
	}
	return status.Errorf(codes.DeadlineExceeded, "%s; the try before failed with %v: %s", Message(err), Code(last), Message(last))
}
