// Package client is the network client of a Rations cluster: the typed gRPC calls of
// rations-server as Go methods, with balancing over the pods and retries.
//
// A cluster is any number of pods and any pod answers any call: it sends a key command to the
// partition's master and gathers a search or an aggregation from every partition. The client
// therefore only has to find the pods and spread its calls over them. Give it a DNS name that
// resolves to every ready pod (a headless Service in Kubernetes):
//
//	c, err := client.New(ctx, "dns:///rations-headless.default.svc:50051")
//	if err != nil { ... }
//	defer c.Close()
//	_, err = c.HashSet(ctx, "item:1", client.Field{Name: "title", Value: []byte("red hat")})
//
// The client keeps one connection to each pod, takes the next call to the next pod
// (round robin), sets a pod aside when its connection breaks, and looks at the name again every
// [WithResolveInterval] so pods that came and went are found.
//
// # Retries
//
// A call that failed with UNAVAILABLE (the pod went away, or the partition is failing over) is
// tried again, on another pod when there is one, with growing waits and at most [WithMaxAttempts]
// tries, but only when trying again is safe:
//
//   - A read, and a write that gives the same result when done twice (HashSet,
//     HashSetMany, HashRemove, Delete, Expire, SuggestAdd without incr, ...), is retried.
//   - A write that would count twice (HashIncrement, HashSetIfAbsent, SuggestAdd with incr,
//     CreateIndex, cursor reads, ...) is never
//     retried once a pod may have started it. A pod that could not be reached at all
//     is skipped for every call, and every call is tried again after a pod that says that it did
//     not start it, because it is loading its snapshot.
//
// One deadline covers the whole call, retries included ([WithTimeout], or that of the context).
// When it passes, or when the server answers DEADLINE_EXCEEDED, the call fails with that code and
// nothing is tried again. The text then says why the try before failed.
//
// By default a call is tried for at least 4 seconds, longer than a failover takes, so the calls that are
// retried only take longer while a master is replaced. The writes that would count twice can still fail
// then. If the cluster stays down, the error comes after up to 10 seconds. An app that wants it sooner
// sets fewer tries with [WithMaxAttempts].
//
// Rations is a cache: after UNAVAILABLE the caller can check what it needs and reload it from
// its own source of truth.
//
// # Errors
//
// A failed call returns a gRPC status error with Rations's text. [IsNotFound],
// [IsAlreadyExists], [IsInvalidArgument] and [IsUnavailable] tell the common cases apart; the
// full list of codes is at the top of proto/rations/v1/rations.proto.
package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/zinde-ai/rations/go/client/pb"
)

// Client talks to the pods of one Rations cluster. It is safe for concurrent use; Close it when
// done.
type Client struct {
	conn    *grpc.ClientConn
	rpc     pb.RationsClient
	timeout time.Duration

	closeOnce sync.Once
}

// retryHeaderBytes is more than gRPC puts before a message.
const retryHeaderBytes = 1024

// New creates a client for target: "dns:///rations-headless.default.svc:50051" (every address the
// name has is a pod), "dns:///10.0.0.1:50051,10.0.0.2:50051" (several names, a pod or a Service
// each) or a plain "host:port". Any other gRPC target, such as "passthrough:///host:port", is
// given to gRPC as it is.
//
// New does not wait for a connection unless [WithWaitForConnection] is given: the connections
// open in the background, and a call made before one is ready fails with UNAVAILABLE (and is
// retried if it is a retryable call). ctx limits only the wait for a connection.
func New(ctx context.Context, target string, opts ...Option) (*Client, error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if target == "" {
		return nil, errors.New("rations client: empty target")
	}
	dialOptions := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(cfg.maxMessageBytes),
			grpc.MaxCallSendMsgSize(cfg.maxMessageBytes),
			// gRPC sends a request that no pod took to another one only if it kept it, 256 KiB by
			// default: keep every request that may be sent, with room for its header.
			grpc.MaxRetryRPCBufferSize(
				min(cfg.maxMessageBytes, math.MaxInt-retryHeaderBytes)+retryHeaderBytes),
		),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoffConfig(cfg),
			// A pod that is down is tried again soon; pods come back fast in Kubernetes.
			MinConnectTimeout: cfg.connectTimeout,
		}),
	}
	dialOptions = append(dialOptions, cfg.dialOptions...)
	// After the interceptors of the app, so that they run once for each call and not for each try.
	dialOptions = append(dialOptions, grpc.WithChainUnaryInterceptor(cfg.retry))
	if polled, ok := pollTarget(target); ok {
		target = polled
		dialOptions = append(dialOptions,
			grpc.WithResolvers(pollBuilder{interval: cfg.resolveInterval}),
			// A list of names is no valid :authority; the first name stands for all of them.
			grpc.WithAuthority(firstName(polled)))
	}
	conn, err := grpc.NewClient(target, dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("rations client: %w", err)
	}
	c := &Client{
		conn:    conn,
		rpc:     pb.NewRationsClient(conn),
		timeout: cfg.timeout,
	}
	conn.Connect()
	if cfg.waitForConnection {
		if err := c.waitReady(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return c, nil
}

// waitReady blocks until a connection to one pod is ready, or ctx is done.
func (c *Client) waitReady(ctx context.Context) error {
	for {
		state := c.conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if state == connectivity.Shutdown {
			return ErrClosed
		}
		if !c.conn.WaitForStateChange(ctx, state) {
			return fmt.Errorf("rations client: no pod reachable: %w", ctx.Err())
		}
	}
}

// ErrClosed is returned by a call on a client that was closed.
var ErrClosed = errors.New("rations client: closed")

// Close closes the connections to the pods. Calls in flight fail. Closing twice is fine.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		err = c.conn.Close()
	})
	return err
}

// context gives a call its deadline: the client's timeout, unless ctx has a deadline already.
func (c *Client) context(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok || c.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}
