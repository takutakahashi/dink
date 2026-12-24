package engine

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// tcpPair returns two connected TCP sockets. It uses real sockets rather than
// net.Pipe because half-close (CloseWrite) is part of the behavior under test.
func tcpPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	accepted := make(chan *net.TCPConn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- conn.(*net.TCPConn)
	}()
	dialed, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server := <-accepted
	if server == nil {
		dialed.Close()
		t.Fatal("accept failed")
	}
	t.Cleanup(func() {
		_ = server.Close()
		_ = dialed.Close()
	})
	return server, dialed.(*net.TCPConn)
}

func waitClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not finish")
	}
}

// A client that half-closes its write side must still receive the upstream
// response. This is the HTTP request/response pattern used through a published
// port and the failure mode that the old proxy could truncate.
func TestBridgeConnsPreservesHalfCloseBeforeUpstreamResponse(t *testing.T) {
	client, bridgeLeft := tcpPair(t)
	bridgeRight, upstream := tcpPair(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		bridgeConns(ctx, bridgeLeft, bridgeRight)
		close(done)
	}()

	const request = "request-body"
	const response = "response-after-eof"

	upstreamResult := make(chan string, 1)
	go func() {
		payload, _ := io.ReadAll(upstream)
		upstreamResult <- string(payload)
		_, _ = upstream.Write([]byte(response))
		_ = upstream.CloseWrite()
	}()

	if _, err := client.Write([]byte(request)); err != nil {
		t.Fatalf("client write: %v", err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatalf("client close write: %v", err)
	}
	got, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if string(got) != response {
		t.Fatalf("client read %q, want %q", got, response)
	}
	select {
	case payload := <-upstreamResult:
		if payload != request {
			t.Fatalf("upstream read %q, want %q", payload, request)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("upstream did not observe client half-close")
	}
	waitClosed(t, done)
}

func TestBridgeConnsCancellationUnblocksCopies(t *testing.T) {
	left, leftPeer := tcpPair(t)
	right, rightPeer := tcpPair(t)
	defer leftPeer.Close()
	defer rightPeer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		bridgeConns(ctx, left, right)
		close(done)
	}()

	// No traffic is in flight: both copies are blocked on reads. Cancellation
	// must close both sockets so neither goroutine is stranded.
	cancel()
	waitClosed(t, done)
}

// The original bug closed a shared completion channel from both copy
// goroutines. Repeated teardown with concurrent peer closes exercises that
// path; a double close panics the process and fails this test even without
// -race.
func TestBridgeConnsRepeatedShutdownDoesNotDoubleClose(t *testing.T) {
	for i := 0; i < 50; i++ {
		left, leftPeer := tcpPair(t)
		right, rightPeer := tcpPair(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			bridgeConns(ctx, left, right)
			close(done)
		}()
		_ = leftPeer.Close()
		_ = rightPeer.Close()
		cancel()
		waitClosed(t, done)
	}
}
