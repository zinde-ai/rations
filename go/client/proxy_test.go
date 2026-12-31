package client_test

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
)

// flakyProxy is a TCP proxy in front of a pod that can break a connection after a request was
// sent through it: the request leaves the client and no answer comes back.
type flakyProxy struct {
	addr     string
	listener net.Listener
	// armed is how many requests are still to be dropped.
	armed atomic.Int32
	// dropped is how many requests were dropped.
	dropped atomic.Int32
	mu      sync.Mutex
	conns   []net.Conn
}

func newFlakyProxy(t *testing.T, backend string) *flakyProxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &flakyProxy{addr: l.Addr().String(), listener: l}
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", backend)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, server)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
			go p.fromClient(client, server)
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, c := range p.conns {
			_ = c.Close()
		}
	})
	return p
}

// dropNext breaks the connection that carries the next n requests, after the request was read.
func (p *flakyProxy) dropNext(n int32) { p.armed.Store(n) }

// fromClient copies the client's bytes to the pod, reading them as HTTP/2 frames so that it
// can drop a connection when a request (a HEADERS frame) comes while the proxy is armed.
func (p *flakyProxy) fromClient(client, server net.Conn) {
	defer func() { _ = client.Close(); _ = server.Close() }()
	const preface = 24
	head := make([]byte, preface)
	if _, err := io.ReadFull(client, head); err != nil {
		return
	}
	if _, err := server.Write(head); err != nil {
		return
	}
	for {
		frame := make([]byte, 9)
		if _, err := io.ReadFull(client, frame); err != nil {
			return
		}
		length := int(frame[0])<<16 | int(frame[1])<<8 | int(frame[2])
		payload := make([]byte, length)
		if _, err := io.ReadFull(client, payload); err != nil {
			return
		}
		const headers = 0x1
		if frame[3] == headers && p.armed.Load() > 0 && p.armed.Add(-1) >= 0 {
			p.dropped.Add(1)
			return // closes both sides: the request left and no answer comes
		}
		if _, err := server.Write(append(frame, payload...)); err != nil {
			return
		}
	}
}
