package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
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
		maxAttempts:     4,
		initialBackoff:  50 * time.Millisecond,
		maxBackoff:      2 * time.Second,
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

// maxAttemptsLimit is the most tries gRPC allows for one call.
const maxAttemptsLimit = 5

// WithTimeout sets how long one call may take, retries included, when the context given to the
// call has no deadline. When the time is over the call fails with DEADLINE_EXCEEDED. The default is 10 seconds; zero or less means no limit. When
// [Client.HashSetMany] sends several requests, each of them may take that long.
func WithTimeout(d time.Duration) Option { return func(c *config) { c.timeout = d } }

// WithConnectTimeout sets how long opening one connection may take. The default is 3 seconds.
func WithConnectTimeout(d time.Duration) Option { return func(c *config) { c.connectTimeout = d } }

// WithMaxAttempts sets the most tries of a retryable call, the first included, from 1 (no
// retry) to 5. The default is 4.
func WithMaxAttempts(n int) Option { return func(c *config) { c.maxAttempts = n } }

// WithBackoff sets the wait before the second try of a call and the longest wait between two
// tries; the wait doubles from try to try. The defaults are 50 ms and 2 s.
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

	// SuggestAdd with incr is kindOnce: the call itself turns the retry off.
	"SuggestAdd": kindIdempotent, "SuggestGet": kindRead, "SuggestDelete": kindOnce, "SuggestLen": kindRead,
}

// serviceName is the gRPC service the typed calls belong to.
const serviceName = "rations.v1.Rations"

// serviceConfig is the gRPC service config of the client: round robin over the pods, and a retry
// policy for the calls that may be tried again.
func (c config) serviceConfig() (string, error) {
	type name struct {
		Service string `json:"service"`
		Method  string `json:"method"`
	}
	type retryPolicy struct {
		MaxAttempts          int      `json:"maxAttempts"`
		InitialBackoff       string   `json:"initialBackoff"`
		MaxBackoff           string   `json:"maxBackoff"`
		BackoffMultiplier    float64  `json:"backoffMultiplier"`
		RetryableStatusCodes []string `json:"retryableStatusCodes"`
	}
	type methodConfig struct {
		Name        []name      `json:"name"`
		RetryPolicy retryPolicy `json:"retryPolicy"`
	}
	type serviceConfig struct {
		LoadBalancingConfig []map[string]struct{} `json:"loadBalancingConfig"`
		MethodConfig        []methodConfig        `json:"methodConfig,omitempty"`
	}
	sc := serviceConfig{LoadBalancingConfig: []map[string]struct{}{{"round_robin": {}}}}
	if c.maxAttempts > 1 {
		var names []name
		for method, k := range methodKinds {
			if k != kindOnce {
				names = append(names, name{Service: serviceName, Method: method})
			}
		}
		sort.Slice(names, func(i, j int) bool { return names[i].Method < names[j].Method })
		sc.MethodConfig = []methodConfig{{
			Name: names,
			RetryPolicy: retryPolicy{
				MaxAttempts:          c.maxAttempts,
				InitialBackoff:       seconds(c.initialBackoff),
				MaxBackoff:           seconds(c.maxBackoff),
				BackoffMultiplier:    2,
				RetryableStatusCodes: []string{"UNAVAILABLE"},
			},
		}}
	}
	out, err := json.Marshal(sc)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// notStartedKey is the metadata key of an UNAVAILABLE whose call was certainly not started (see the
// top of the proto file).
const notStartedKey = "rations-not-started"

// timeLimitKey is the metadata key of a DEADLINE_EXCEEDED with which the server ended a query at its time
// limit (see the top of the proto file).
const timeLimitKey = "rations-time-limit"

// timeLimitQuery is the value of timeLimitKey when that limit was the query's own Timeout.
const timeLimitQuery = "timeout_ms"

// tries is what gRPC reports about the tries of one call (countTries).
type tries struct {
	begun atomic.Int32
	// answered says that the answer of the last try had begun.
	answered atomic.Bool
}

// triesKey finds the tries of a call in its context.
type triesKey struct{}

// countTries fills in the tries of each call.
type countTries struct{}

func (countTries) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (countTries) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (countTries) HandleConn(context.Context, stats.ConnStats)                       {}

func (countTries) HandleRPC(ctx context.Context, event stats.RPCStats) {
	t, ok := ctx.Value(triesKey{}).(*tries)
	if !ok {
		return
	}
	switch event := event.(type) {
	case *stats.Begin:
		// One that gRPC repeats by itself never reached a pod.
		if !event.IsTransparentRetryAttempt {
			t.begun.Add(1)
		}
		t.answered.Store(false)
	case *stats.InHeader:
		t.answered.Store(true)
	}
}

// retry tries a call again where the retry policy of gRPC does not, with its number of tries and its
// waits:
//   - a call that may be repeated, when its pod dies after the answer has begun. gRPC leaves that to
//     the caller. From then on every further try is made here.
//   - a call that must not run twice, when the pod says that it did not start it.
func (c config) retry(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	once := methodKinds[strings.TrimPrefix(method, "/"+serviceName+"/")] == kindOnce
	if add, ok := req.(*pb.SuggestAddRequest); ok {
		once = once || add.GetIncr()
	}
	made := &tries{}
	ctx = context.WithValue(ctx, triesKey{}, made)
	opts = slices.Clone(opts)
	wait := c.initialBackoff
	for first := true; ; first = false {
		var trailer metadata.MD
		err := invoke(ctx, method, req, reply, conn, append(slices.Clone(opts), grpc.Trailer(&trailer))...)
		if hasCode(err, codes.DeadlineExceeded) && slices.Contains(trailer.Get(timeLimitKey), timeLimitQuery) {
			return &queryTimeoutError{err}
		}
		if !hasCode(err, codes.Unavailable) || int(made.begun.Load()) >= c.maxAttempts {
			return err
		}
		if once && len(trailer.Get(notStartedKey)) == 0 {
			return err
		}
		if !once && first {
			if !made.answered.Load() {
				return err
			}
			// gRPC tries nothing again that it did not keep.
			opts = append(opts, grpc.MaxRetryRPCBufferSize(0))
		}
		// Shortened by up to half at random, so that clients do not all come back at once.
		timer := time.NewTimer(wait/2 + rand.N(wait/2+1))
		select {
		case <-ctx.Done():
			timer.Stop()
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
		wait = min(2*wait, c.maxBackoff)
	}
}

// seconds writes a duration the way a service config wants it: "0.05s".
func seconds(d time.Duration) string { return fmt.Sprintf("%.9fs", d.Seconds()) }
