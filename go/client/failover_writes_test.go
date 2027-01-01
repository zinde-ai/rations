package client_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zinde-ai/rations/go/client"
)

// TestNoWriteFailsWhileTheMasterIsAway kills the master under writers that do not pause. A master is
// back on its address about 3 seconds later, as after a failover. The client has its default settings.
func TestNoWriteFailsWhileTheMasterIsAway(t *testing.T) {
	const away = 3 * time.Second
	addrs := freeAddrs(t, 2)
	peers := strings.Join(addrs, ",")
	startMaster := func() *pod {
		return startPod(t, addrs[0], "--node-name", "n0", "--partitions", "1", "--partition-peers", peers)
	}
	master := startMaster()
	startPod(t, addrs[1], "--node-name", "n1", "--partitions", "1", "--partition-peers", peers, "--replica-of", addrs[0])

	ctx := context.Background()
	c, err := client.New(ctx, "dns:///"+peers, client.WithWaitForConnection())
	ok(t, err)
	t.Cleanup(func() { _ = c.Close() })
	// Until a write passes: the pods have just started.
	must(c.HashSet(ctx, "first", client.Field{Name: "f", Value: []byte("v")}))

	type write struct {
		key        string
		begin, end time.Time
		err        error
	}
	const writers = 4
	var (
		stop atomic.Bool
		wg   sync.WaitGroup
		done [writers][]write
	)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				one := write{key: fmt.Sprintf("w%d:%d", w, i), begin: time.Now()}
				_, one.err = c.HashSet(ctx, one.key, client.Field{Name: "k", Value: []byte(one.key)})
				one.end = time.Now()
				done[w] = append(done[w], one)
			}
		}()
	}
	// Also when the test ends early.
	defer wg.Wait()
	defer stop.Store(true)

	time.Sleep(300 * time.Millisecond)
	master.stop()
	killed := time.Now()
	time.Sleep(away)
	restarted := time.Now()
	startMaster()
	// The writes go over to the new master.
	time.Sleep(1500 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	var (
		count, failed, spans int
		slowest              time.Duration
	)
	for w := range done {
		for _, one := range done[w] {
			count++
			slowest = max(slowest, one.end.Sub(one.begin))
			if one.err != nil {
				if failed++; failed <= 10 {
					t.Errorf("HashSet %v after the kill, in %v: %v", one.begin.Sub(killed), one.end.Sub(one.begin), one.err)
				}
				continue
			}
			if one.begin.Before(killed.Add(away/10)) && one.end.After(restarted) {
				spans++
			}
		}
		// What the new master confirmed last is there.
		last := done[w][len(done[w])-1]
		if last.err != nil {
			continue
		}
		value, found, err := c.HashGet(ctx, last.key, "k")
		if err != nil || !found || string(value) != last.key {
			t.Errorf("HashGet %s = %q, %v, %v", last.key, value, found, err)
		}
	}
	t.Logf("the slowest of %d writes took %v; %d spanned the time without a master", count, slowest, spans)
	if failed > 0 {
		t.Errorf("%d of %d writes failed", failed, count)
	}
	if spans == 0 {
		t.Error("no write spanned the time without a master")
	}
}
