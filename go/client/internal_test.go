package client

import (
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/zinde-ai/rations/go/client/pb"
)

// No exported identifier of the package is named after a Redis command: it does not start with FT
// and is not a hash, key or cursor command name. The check reads every non-test file of the
// package (the generated pb package is another directory).
func TestNoRedisNamesInTheExportedAPI(t *testing.T) {
	banned := map[string]bool{}
	for _, name := range strings.Fields(`HSet HGet HMGet HMSet HGetAll HDel HSetNX HExists HLen HKeys HVals HStrLen
		HIncrBy HIncrByFloat HRandField HScan Del Keys CursorDel CursorGC SugGetOptions Do Command`) {
		banned[name] = true
	}
	fset := token.NewFileSet()
	packages, err := parser.ParseDir(fset, ".", func(info os.FileInfo) bool {
		return !strings.HasSuffix(info.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	pkg, ok := packages["client"]
	if !ok {
		t.Fatalf("package client not found among %d packages", len(packages))
	}
	check := func(id *ast.Ident) {
		if id == nil || !id.IsExported() {
			return
		}
		if strings.HasPrefix(id.Name, "FT") || banned[id.Name] {
			t.Errorf("%s: exported name %s is a Redis name", fset.Position(id.Pos()), id.Name)
		}
	}
	for _, file := range pkg.Files {
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				check(d.Name)
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch sp := spec.(type) {
					case *ast.TypeSpec:
						check(sp.Name)
						if st, ok := sp.Type.(*ast.StructType); ok {
							for _, f := range st.Fields.List {
								for _, n := range f.Names {
									check(n)
								}
							}
						}
					case *ast.ValueSpec:
						for _, n := range sp.Names {
							check(n)
						}
					}
				}
			}
		}
	}
}

// Every method of the service has a kind, and no kind is left over for a method that is gone.
func TestEveryMethodHasAKind(t *testing.T) {
	var methods []string
	for _, m := range pb.Rations_ServiceDesc.Methods {
		methods = append(methods, m.MethodName)
		if _, ok := methodKinds[m.MethodName]; !ok {
			t.Errorf("method %s has no kind in methodKinds", m.MethodName)
		}
	}
	for name := range methodKinds {
		if !slices.Contains(methods, name) {
			t.Errorf("methodKinds has %s, which the service does not", name)
		}
	}
	if pb.Rations_ServiceDesc.ServiceName != serviceName {
		t.Errorf("service name %q, want %q", pb.Rations_ServiceDesc.ServiceName, serviceName)
	}
}

func TestHashSetManyMayBeRepeated(t *testing.T) {
	if k := methodKinds["HashSetMany"]; k != kindIdempotent {
		t.Fatalf("HashSetMany has kind %d", k)
	}
}

func TestRequestLen(t *testing.T) {
	entries := slices.Repeat([]HashEntry{{Key: "key", Fields: []Field{{Name: "f", Value: make([]byte, 1000)}}}}, 10)
	size := entries[0].size()
	for _, c := range []struct{ limit, want int }{
		{3 * size, 3}, {3*size - 1, 2}, {10, 1}, {100 * size, 10},
	} {
		if n := requestLen(entries, c.limit); n != c.want {
			t.Errorf("requestLen(%d) = %d, want %d", c.limit, n, c.want)
		}
	}
	// The size is never less than what the entry takes in a message.
	request := &pb.HashSetManyRequest{}
	total := 0
	for _, e := range entries {
		request.Entries = append(request.Entries, &pb.HashEntry{Key: e.Key, Fields: fieldsProto(e.Fields)})
		total += e.size()
	}
	if n := proto.Size(request); n > total {
		t.Errorf("a request of %d bytes was counted as %d", n, total)
	}
}

// gRPC spreads the calls and leaves the tries to the client, which tries each method again as its kind says.
func TestServiceConfig(t *testing.T) {
	var parsed map[string][]map[string]json.RawMessage
	if err := json.Unmarshal([]byte(serviceConfig), &parsed); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, serviceConfig)
	}
	if _, ok := parsed["loadBalancingConfig"][0]["round_robin"]; !ok || len(parsed) != 1 {
		t.Fatalf("not only round robin: %s", serviceConfig)
	}

	for _, attempts := range []int{1, 20} {
		c := defaultConfig()
		c.maxAttempts = attempts
		c.initialBackoff, c.maxBackoff = time.Microsecond, time.Microsecond
		for method, k := range methodKinds {
			for _, code := range []codes.Code{codes.Unavailable, codes.Internal} {
				calls := 0
				err := c.retry(t.Context(), "/"+serviceName+"/"+method, nil, nil, nil,
					func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
						calls++
						return status.Error(code, "x")
					})
				want := attempts
				if k == kindOnce || code != codes.Unavailable {
					want = 1
				}
				if calls != want || status.Code(err) != code {
					t.Errorf("%s: kind %d, %d calls and %v, want %d", method, k, calls, err, want)
				}
			}
		}
	}
}

// The interceptors of the app see a call once, however often it is tried.
func TestAnInterceptorOfTheAppRunsOncePerCall(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fake, server := &failsOnce{}, grpc.NewServer()
	pb.RegisterRationsServer(server, fake)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	seen := 0
	count := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		seen++
		return invoke(ctx, method, req, reply, conn, opts...)
	}
	c, err := New(t.Context(), "dns:///"+listener.Addr().String(), WithWaitForConnection(),
		WithDialOptions(grpc.WithChainUnaryInterceptor(count)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Search(t.Context(), "ix", "*", nil); err != nil {
		t.Fatal(err)
	}
	if seen != 1 || len(fake.after) != 2 {
		t.Fatalf("the interceptor saw %d calls of %d requests, want 1 of 2", seen, len(fake.after))
	}
}

func TestPollTarget(t *testing.T) {
	for target, want := range map[string]struct {
		out string
		ok  bool
	}{
		"dns:///svc.ns.svc:50051": {"rations-dns:///svc.ns.svc:50051", true},
		"svc:50051":               {"rations-dns:///svc:50051", true},
		"dns:///a:1,b:2":          {"rations-dns:///a:1,b:2", true},
		"passthrough:///host:1":   {"passthrough:///host:1", false},
		"unix:/tmp/rations.sock":  {"unix:/tmp/rations.sock", false},
		"xds:///rations":          {"xds:///rations", false},
	} {
		if out, ok := pollTarget(target); out != want.out || ok != want.ok {
			t.Errorf("pollTarget(%q) = %q %v, want %q %v", target, out, ok, want.out, want.ok)
		}
	}
	if got := firstName("rations-dns:///a:1,b:2"); got != "a:1" {
		t.Errorf("firstName = %q", got)
	}
}

// fakeConn records what a resolver tells gRPC.
type fakeConn struct {
	resolver.ClientConn
	mu     sync.Mutex
	states [][]string
	errs   []error
}

func (f *fakeConn) UpdateState(s resolver.State) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var addrs []string
	for _, a := range s.Addresses {
		addrs = append(addrs, a.Addr)
	}
	f.states = append(f.states, addrs)
	return nil
}

func (f *fakeConn) ReportError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs = append(f.errs, err)
}

func (f *fakeConn) last() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.states) == 0 {
		return nil
	}
	return f.states[len(f.states)-1]
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// The resolver finds pods that were added, keeps the ones it knows when the name cannot be
// looked up, and joins several names.
func TestPollResolver(t *testing.T) {
	var mu sync.Mutex
	pods := map[string][]string{"a": {"10.0.0.1"}, "b": {"10.0.1.1", "10.0.1.2"}}
	var failing bool
	lookup := func(_ context.Context, host string) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			return nil, errors.New("dns is down")
		}
		return pods[host], nil
	}
	cc := &fakeConn{}
	b := pollBuilder{interval: 10 * time.Millisecond, lookup: lookup}
	r, err := b.Build(resolver.Target{URL: mustURL("rations-dns:///a:50051,b:50051")}, cc, resolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	waitFor(t, "the three pods", func() bool {
		return slices.Equal(cc.last(), []string{"10.0.0.1:50051", "10.0.1.1:50051", "10.0.1.2:50051"})
	})

	mu.Lock()
	pods["b"] = append(pods["b"], "10.0.1.3") // a pod was added
	mu.Unlock()
	waitFor(t, "the added pod", func() bool { return len(cc.last()) == 4 })

	mu.Lock()
	failing = true
	mu.Unlock()
	time.Sleep(60 * time.Millisecond)
	if len(cc.last()) != 4 {
		t.Fatalf("pods dropped while the name could not be looked up: %v", cc.last())
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if len(cc.errs) != 0 {
		t.Fatalf("an error was reported although pods were known: %v", cc.errs)
	}
}

func TestPollResolverReportsAFailureAtStart(t *testing.T) {
	cc := &fakeConn{}
	b := pollBuilder{lookup: func(context.Context, string) ([]string, error) { return nil, errors.New("no such host") }}
	r, err := b.Build(resolver.Target{URL: mustURL("rations-dns:///nowhere:1")}, cc, resolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	waitFor(t, "the error", func() bool {
		cc.mu.Lock()
		defer cc.mu.Unlock()
		return len(cc.errs) > 0
	})
	if _, err := (pollBuilder{}).Build(resolver.Target{URL: mustURL("rations-dns:///no-port")}, cc, resolver.BuildOptions{}); err == nil {
		t.Fatal("a name without a port was accepted")
	}
}

func mustURL(s string) url.URL {
	u, err := url.Parse(s)
	if err != nil {
		panic(err)
	}
	return *u
}

// failsOnce answers the first search with UNAVAILABLE and the next ones with no document.
type failsOnce struct {
	pb.UnimplementedRationsServer
	mu    sync.Mutex
	after []int
}

func (s *failsOnce) Search(_ context.Context, r *pb.SearchRequest) (*pb.SearchResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.after = append(s.after, len(r.After))
	if len(s.after) == 1 {
		return nil, status.Error(codes.Unavailable, "a partition is failing over")
	}
	return &pb.SearchResponse{}, nil
}

// The token of a pattern that matches many words is large, and its search is tried again all the
// same.
func TestSearchWithALargePageTokenIsRetried(t *testing.T) {
	for _, tc := range []struct {
		size int
		opts []Option
	}{
		{size: 100},
		{size: 300 << 10},
		{size: 3 << 20},
		{size: 100, opts: []Option{WithMaxMessageBytes(math.MaxInt)}},
	} {
		size := tc.size
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		fake := &failsOnce{}
		server := grpc.NewServer()
		pb.RegisterRationsServer(server, fake)
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		c, err := New(t.Context(), "dns:///"+listener.Addr().String(), append(tc.opts, WithWaitForConnection())...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		after := PageToken(make([]byte, size))
		if _, err := c.Search(t.Context(), "ix", "*", &SearchOptions{After: after}); err != nil {
			t.Fatalf("a token of %d bytes, %d options: %v", size, len(tc.opts), err)
		}
		if !slices.Equal(fake.after, []int{size, size}) {
			t.Fatalf("a token of %d bytes, %d options: the calls had %v", size, len(tc.opts), fake.after)
		}
	}
}

// A pod that begins every answer and dies gets no more calls than the client may try.
func TestABrokenAnswerCountsAsATry(t *testing.T) {
	for _, kind := range []string{"HashGet", "HashIncrement"} {
		var calls atomic.Int32
		server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			calls.Add(1)
			if err := stream.SendHeader(metadata.Pairs("begun", "1")); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, "gone")
		}))
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = server.Serve(listener) }()
		c, err := New(context.Background(), listener.Addr().String(), WithMaxAttempts(3))
		if err != nil {
			t.Fatal(err)
		}
		want := int32(3)
		if kind == "HashGet" {
			_, _, err = c.HashGet(context.Background(), "k", "f")
		} else {
			// It may have been carried out.
			want = 1
			_, err = c.HashIncrement(context.Background(), "k", "f", 1)
		}
		if n := calls.Load(); n != want || !IsUnavailable(err) {
			t.Errorf("%s: %d calls, want %d, and %v", kind, n, want, err)
		}
		_ = c.Close()
		server.Stop()
	}
}
