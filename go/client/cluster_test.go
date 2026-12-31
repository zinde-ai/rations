package client_test

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// pod is one running rations-server process.
type pod struct {
	addr string
	cmd  *exec.Cmd
	done chan struct{}
}

// stop kills the pod and waits until it is gone.
func (p *pod) stop() {
	if p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	<-p.done
}

// cluster is a set of real rations-server processes on loopback ports.
type cluster struct {
	pods []*pod
}

// addrs are the host:port of every pod.
func (c *cluster) addrs() []string {
	out := make([]string, 0, len(c.pods))
	for _, p := range c.pods {
		out = append(out, p.addr)
	}
	return out
}

// target lists every pod, as a headless Service would resolve to them.
func (c *cluster) target() string { return "dns:///" + strings.Join(c.addrs(), ",") }

// serverBinary is the rations-server executable `make go-client-test` builds; the tests are
// skipped without it so a plain `go test` still works.
func serverBinary(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("RATIONS_SERVER_BIN")
	if bin == "" {
		t.Skip("RATIONS_SERVER_BIN is not set: run `make go-client-test`, which builds rations-server")
	}
	return bin
}

// freeAddrs reserves n loopback addresses.
func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var listeners []net.Listener
	var addrs []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		addrs = append(addrs, l.Addr().String())
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	return addrs
}

// startPartitions starts one master for each of n partitions; every pod answers any call.
func startPartitions(t *testing.T, n int) *cluster {
	t.Helper()
	addrs := freeAddrs(t, n)
	peers := strings.Join(addrs, ";")
	c := &cluster{}
	for i, addr := range addrs {
		c.pods = append(c.pods, startPod(t, addr,
			"--node-name", fmt.Sprintf("p%d", i),
			"--partition", fmt.Sprint(i),
			"--partitions", fmt.Sprint(n),
			"--partition-peers", peers))
	}
	return c
}

// startReplicated starts one partition with a master (pod 0) and replicas of it; every pod
// answers any call and sends writes to the master.
func startReplicated(t *testing.T, replicas int) *cluster {
	t.Helper()
	addrs := freeAddrs(t, 1+replicas)
	peers := strings.Join(addrs, ",")
	c := &cluster{}
	for i, addr := range addrs {
		args := []string{"--node-name", fmt.Sprintf("n%d", i), "--partitions", "1", "--partition-peers", peers}
		if i > 0 {
			args = append(args, "--replica-of", addrs[0])
		}
		c.pods = append(c.pods, startPod(t, addr, args...))
	}
	return c
}

// startPod runs rations-server on addr and waits until it accepts connections.
func startPod(t *testing.T, addr string, args ...string) *pod {
	t.Helper()
	cmd := exec.Command(serverBinary(t), append([]string{"--listen", addr}, args...)...)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start rations-server: %v", err)
	}
	p := &pod{addr: addr, cmd: cmd, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		p.stop()
		if t.Failed() {
			t.Logf("rations-server %s output:\n%s", addr, output.String())
		}
	})
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-p.done:
			t.Fatalf("rations-server %s exited at start:\n%s", addr, output.String())
		default:
		}
		if conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
			_ = conn.Close()
			return p
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("rations-server %s did not start:\n%s", addr, output.String())
	return nil
}
