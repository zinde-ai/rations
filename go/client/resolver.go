package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/resolver"
)

// pollScheme is the scheme of the resolver that looks a name up again at a fixed interval.
const pollScheme = "rations-dns"

// pollTarget turns a "dns:///host:port[,host:port...]" target or a plain "host:port" into a
// target of the polling resolver. Any other target (passthrough:, unix:, a scheme of the
// caller's own) is returned as it is, with false.
//
// The resolver of gRPC itself looks a name up again only when a connection fails, so a pod that
// was added to a headless Service would not be found until another pod went away. This one asks
// every interval (never, with an interval of zero: then it looks again only when a connection
// fails). It also takes several names, each one a Service or a pod.
func pollTarget(target string) (string, bool) {
	switch {
	case strings.HasPrefix(target, "dns:///"):
		return pollScheme + ":///" + strings.TrimPrefix(target, "dns:///"), true
	case strings.Contains(target, "://"), strings.HasPrefix(target, "unix:"):
		return target, false
	default:
		return pollScheme + ":///" + target, true
	}
}

// firstName is the first host:port of a target of the polling resolver.
func firstName(target string) string {
	names := strings.TrimPrefix(target, pollScheme+":///")
	name, _, _ := strings.Cut(names, ",")
	return strings.TrimSpace(name)
}

type pollBuilder struct {
	interval time.Duration
	// lookup finds the addresses of a host name; nil means the system resolver (tests set it).
	lookup func(ctx context.Context, host string) ([]string, error)
}

func (b pollBuilder) Scheme() string { return pollScheme }

func (b pollBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	var names []hostPort
	for _, name := range strings.Split(target.Endpoint(), ",") {
		host, port, err := net.SplitHostPort(strings.TrimSpace(name))
		if err != nil || host == "" {
			return nil, fmt.Errorf("rations client: %q is not host:port", name)
		}
		names = append(names, hostPort{host, port})
	}
	lookup := b.lookup
	if lookup == nil {
		lookup = net.DefaultResolver.LookupHost
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &pollResolver{
		names: names, cc: cc, interval: b.interval, lookup: lookup,
		cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	go r.run(ctx)
	return r, nil
}

type hostPort struct{ host, port string }

// pollResolver resolves host names to the addresses of their pods now and then.
type pollResolver struct {
	names    []hostPort
	cc       resolver.ClientConn
	interval time.Duration
	lookup   func(ctx context.Context, host string) ([]string, error)
	cancel   context.CancelFunc
	wake     chan struct{}
	done     chan struct{}

	mu   sync.Mutex
	last []string
}

func (r *pollResolver) run(ctx context.Context) {
	defer close(r.done)
	var tick <-chan time.Time
	if r.interval > 0 {
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()
		tick = ticker.C
	}
	for {
		r.resolve(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick:
		case <-r.wake:
		}
	}
}

func (r *pollResolver) resolve(ctx context.Context) {
	var addrs []string
	var failure error
	for _, name := range r.names {
		lookup, cancel := context.WithTimeout(ctx, 5*time.Second)
		ips, err := r.lookup(lookup, name.host)
		cancel()
		if err != nil {
			failure = err
			continue
		}
		for _, ip := range ips {
			addrs = append(addrs, net.JoinHostPort(ip, name.port))
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(addrs) == 0 {
		if failure == nil {
			failure = errors.New("no address")
		}
		// Keep the pods already known when the names cannot be looked up for a moment.
		if r.last == nil {
			r.cc.ReportError(failure)
		}
		return
	}
	sort.Strings(addrs)
	addrs = slices.Compact(addrs)
	if slices.Equal(addrs, r.last) {
		return
	}
	state := resolver.State{}
	for _, a := range addrs {
		state.Addresses = append(state.Addresses, resolver.Address{Addr: a})
	}
	if err := r.cc.UpdateState(state); err != nil {
		return
	}
	r.last = addrs
}

// ResolveNow looks the name up as soon as it can (gRPC asks for it when a connection fails).
func (r *pollResolver) ResolveNow(resolver.ResolveNowOptions) {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Close stops the polling.
func (r *pollResolver) Close() {
	r.cancel()
	<-r.done
}
