package client_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zinde-ai/rations/go/client"
)

const (
	// diesDocs documents of diesValue bytes each make an answer of many packets.
	diesDocs  = 300
	diesValue = 1000
)

// oneRetry connects to the pods with at most two tries for a call, and waits until all of them
// are connected: a call then goes to each pod in turn.
func oneRetry(t *testing.T, addrs ...string) *client.Client {
	t.Helper()
	c := connect(t, "dns:///"+strings.Join(addrs, ","), client.WithMaxAttempts(2),
		client.WithTimeout(10*time.Second))
	time.Sleep(300 * time.Millisecond)
	return c
}

func seedDies(t *testing.T, c *client.Client) {
	t.Helper()
	ctx := context.Background()
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name:     "ix",
		Prefixes: []string{"d:"},
		Fields:   []client.IndexField{{Name: "n", Type: client.NumericField, Sortable: true}},
	}))
	text := []byte(strings.Repeat("x", diesValue))
	for i := 0; i < diesDocs; i++ {
		must(c.HashSet(ctx, fmt.Sprintf("d:%d", i),
			client.Field{Name: "n", Value: []byte(fmt.Sprint(i))},
			client.Field{Name: "text", Value: text}))
	}
}

// diesReads are the kinds of read; each returns what is wrong with its answer, or nil.
var diesReads = map[string]func(c *client.Client) error{
	"Search": func(c *client.Client) error {
		found, err := c.Search(context.Background(), "ix", "*", &client.SearchOptions{
			SortBy: &client.SortKey{Field: "n"}, Limit: &client.Limit{Count: diesDocs},
		})
		if err != nil {
			return err
		}
		if found.Total != diesDocs || len(found.Documents) != diesDocs {
			return fmt.Errorf("found %d, %d documents", found.Total, len(found.Documents))
		}
		for i, d := range found.Documents {
			if d.Key != fmt.Sprintf("d:%d", i) {
				return fmt.Errorf("document %d is %s", i, d.Key)
			}
		}
		return nil
	},
	"Aggregate": func(c *client.Client) error {
		sum := client.Reducer{Function: "SUM", Args: []string{"@n"}, Alias: "sum"}
		got, err := c.Aggregate(context.Background(), "ix", "*", &client.AggregateOptions{
			Steps: []client.Step{client.GroupBy(nil, sum)},
		})
		if err != nil {
			return err
		}
		want := fmt.Sprint(diesDocs * (diesDocs - 1) / 2)
		if len(got.Rows) != 1 || !strings.Contains(fmt.Sprintf("%s", got.Rows[0]), want) {
			return fmt.Errorf("the sum is %s, want %s", got.Rows, want)
		}
		return nil
	},
	"HashGet": func(c *client.Client) error {
		value, found, err := c.HashGet(context.Background(), "d:7", "n")
		if err == nil && (!found || string(value) != "7") {
			err = fmt.Errorf("the value is %q", value)
		}
		return err
	},
}

// dyingProxy is a TCP proxy before a pod that dies in the middle of an answer: once a number of
// bytes of its answers have passed, its connections break and it refuses new ones.
type dyingProxy struct {
	addr string
	// left is how many bytes may still pass; negative means that it lives on.
	left atomic.Int64
	dead atomic.Bool
}

func newDyingProxy(t *testing.T, backend string) *dyingProxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &dyingProxy{addr: l.Addr().String()}
	p.left.Store(-1)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			down, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", backend)
			if err != nil {
				_ = down.Close()
				continue
			}
			go func() { _, _ = io.Copy(up, down); _ = up.Close() }()
			go func() {
				defer func() { _ = down.Close(); _ = up.Close() }()
				piece := make([]byte, 4096)
				for {
					n, err := up.Read(piece)
					left := p.left.Load()
					dies := left >= 0 && int64(n) > left
					if dies {
						n = int(left)
					}
					if _, writeErr := down.Write(piece[:n]); writeErr != nil || err != nil {
						return
					}
					if dies {
						p.dead.Store(true)
						_ = l.Close()
						return
					}
					if left >= 0 {
						p.left.Add(-int64(n))
					}
				}
			}()
		}
	}()
	return p
}

// A read whose pod dies before or during the call gets its answer from the other pod, with one
// retry.
func TestOneRetryIsEnoughWhenAPodDies(t *testing.T) {
	t.Run("between calls and under load", func(t *testing.T) {
		cl := startReplicated(t, 1)
		seedDies(t, connect(t, cl.pods[0].addr))
		c := oneRetry(t, cl.addrs()...)
		var wg sync.WaitGroup
		var stop atomic.Bool
		var calls atomic.Int64
		for i := 0; i < 4; i++ {
			for name, read := range diesReads {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for !stop.Load() {
						calls.Add(1)
						if err := read(c); err != nil {
							t.Errorf("%s while a pod dies: %v", name, err)
							return
						}
					}
				}()
			}
		}
		time.Sleep(300 * time.Millisecond)
		before := calls.Load()
		// The replica, which sends every read to the master.
		cl.pods[1].stop()
		time.Sleep(500 * time.Millisecond)
		stop.Store(true)
		wg.Wait()
		if before == 0 || calls.Load() == before {
			t.Fatalf("%d calls before the pod died, %d in all", before, calls.Load())
		}
		for name, read := range diesReads {
			if err := read(c); err != nil {
				t.Errorf("%s after a pod died: %v", name, err)
			}
		}
	})

	cl := startPartitions(t, 1)
	seedDies(t, connect(t, cl.target()))
	pod := cl.pods[0].addr
	for name, read := range diesReads {
		t.Run(name+" before the answer", func(t *testing.T) {
			proxy := newFlakyProxy(t, pod)
			c := oneRetry(t, proxy.addr, pod)
			proxy.dropNext(1)
			// The calls take the pods in turn, so one of these goes to the pod that dies.
			for i := 0; i < 4; i++ {
				if err := read(c); err != nil {
					t.Fatalf("call %d: %v", i, err)
				}
			}
			if n := proxy.dropped.Load(); n != 1 {
				t.Fatalf("%d requests were dropped, want 1", n)
			}
		})
	}
	for _, bytes := range []int64{0, 50, 20_000, 200_000} {
		t.Run(fmt.Sprintf("Search after %d bytes of the answer", bytes), func(t *testing.T) {
			proxy := newDyingProxy(t, pod)
			c := oneRetry(t, proxy.addr, pod)
			proxy.left.Store(bytes)
			for i := 0; i < 4; i++ {
				if err := diesReads["Search"](c); err != nil {
					t.Fatalf("call %d: %v", i, err)
				}
			}
			if !proxy.dead.Load() {
				t.Fatal("no answer went through the pod that dies")
			}
		})
	}
}
