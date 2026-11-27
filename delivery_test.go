package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingListener counts accepted connections.
type countingListener struct {
	net.Listener
	n atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.n.Add(1)
	}
	return c, err
}

// startMX runs a local bsmtp as the remote MX and returns a Deliverer
// pointed at it.
func startMX(t *testing.T, cfg Config, h Handler, maxPerConn int, idle time.Duration) (*Deliverer, *countingListener) {
	t.Helper()
	cfg.Hostname = "mx.test"
	mx := NewServer(cfg, h)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cl := &countingListener{Listener: ln}
	go mx.Serve(cl)
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	d := &Deliverer{
		Hostname: "sender.test", Port: port,
		Resolver:    fakeResolver{mx: "127.0.0.1"},
		DialTimeout: time.Second, Timeout: 5 * time.Second,
		MaxPerConn: maxPerConn, IdleTimeout: idle,
	}
	t.Cleanup(func() {
		d.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		mx.Shutdown(ctx)
	})
	return d, cl
}

func item(to string) *Item {
	return &Item{ID: "x", From: "news@x.it", To: to, Domain: domainOf(to)}
}

func TestConnectionReuse(t *testing.T) {
	var got atomic.Int32
	d, ln := startMX(t, Config{}, func(*Message) error { got.Add(1); return nil }, 3, time.Second)
	for i := 0; i < 5; i++ {
		if err := d.Deliver(context.Background(), item(fmt.Sprintf("u%d@example.com", i)), []byte("Subject: x\r\n\r\nhi\r\n")); err != nil {
			t.Fatal(err)
		}
	}
	if got.Load() != 5 {
		t.Errorf("MX received %d messages, want 5", got.Load())
	}
	// 3 messages on the first connection, then QUIT; 2 on the second
	if n := ln.n.Load(); n != 2 {
		t.Errorf("%d connections, want 2", n)
	}
	if r := d.reuses.Load(); r != 3 {
		t.Errorf("%d reuses, want 3", r)
	}
}

func TestNoReuseWhenDisabled(t *testing.T) {
	d, ln := startMX(t, Config{}, nil, 1, time.Second)
	for i := 0; i < 3; i++ {
		if err := d.Deliver(context.Background(), item("a@example.com"), []byte("x\r\n")); err != nil {
			t.Fatal(err)
		}
	}
	if n := ln.n.Load(); n != 3 {
		t.Errorf("%d connections, want 3", n)
	}
}

func TestIdleConnectionClosed(t *testing.T) {
	d, ln := startMX(t, Config{}, nil, 50, 50*time.Millisecond)
	d.Deliver(context.Background(), item("a@example.com"), []byte("x\r\n"))
	waitFor(t, time.Second, func() bool { return len(d.OpenConns()) == 0 }) // reaped
	d.Deliver(context.Background(), item("b@example.com"), []byte("x\r\n"))
	if n := ln.n.Load(); n != 2 {
		t.Errorf("%d connections, want 2", n)
	}
}

// The MX drops the idle connection; the next delivery notices with RSET
// and opens a new one without failing.
func TestDeadConnectionReplaced(t *testing.T) {
	d, ln := startMX(t, Config{ReadTimeout: 50 * time.Millisecond}, nil, 50, time.Minute)
	if err := d.Deliver(context.Background(), item("a@example.com"), []byte("x\r\n")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond) // server times out the idle session
	if err := d.Deliver(context.Background(), item("b@example.com"), []byte("x\r\n")); err != nil {
		t.Fatalf("delivery over replaced connection: %v", err)
	}
	if n := ln.n.Load(); n != 2 {
		t.Errorf("%d connections, want 2", n)
	}
}

// A rejected message does not cost the connection.
func TestRejectionKeepsConnection(t *testing.T) {
	d, ln := startMX(t, Config{}, func(m *Message) error {
		if m.To[0] == "nobody@example.com" {
			return &SMTPError{Code: 550, Msg: "5.1.1 User unknown"}
		}
		return nil
	}, 50, time.Second)
	err := d.Deliver(context.Background(), item("nobody@example.com"), []byte("x\r\n"))
	if !isPermanent(err) {
		t.Fatalf("want permanent error, got %v", err)
	}
	if err := d.Deliver(context.Background(), item("ok@example.com"), []byte("x\r\n")); err != nil {
		t.Fatal(err)
	}
	if n := ln.n.Load(); n != 1 {
		t.Errorf("%d connections, want 1", n)
	}
}

func TestThrottleReplyClosesConnection(t *testing.T) {
	var calls atomic.Int32
	d, ln := startMX(t, Config{}, func(*Message) error {
		if calls.Add(1) == 1 {
			return &SMTPError{Code: 421, Msg: "4.7.0 Too many messages, slow down"}
		}
		return nil
	}, 50, time.Second)
	err := d.Deliver(context.Background(), item("a@example.com"), []byte("x\r\n"))
	var de *DeliveryError
	if !errors.As(err, &de) || !de.Throttle || de.Permanent || de.Code != 421 {
		t.Fatalf("want a 421 throttle error, got %#v", err)
	}
	if err := d.Deliver(context.Background(), item("a@example.com"), []byte("x\r\n")); err != nil {
		t.Fatal(err)
	}
	if n := ln.n.Load(); n != 2 {
		t.Errorf("%d connections, want 2 (421 must close the session)", n)
	}
}

func TestUnreachableMXIsThrottle(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	ln.Close() // nothing listens there now
	d := &Deliverer{Hostname: "s", Port: port, Resolver: fakeResolver{mx: "127.0.0.1"}, DialTimeout: time.Second, Timeout: time.Second}
	err := d.Deliver(context.Background(), item("a@example.com"), []byte("x\r\n"))
	if !isThrottle(err) || isPermanent(err) {
		t.Errorf("want temporary throttle error, got %v", err)
	}
}

// Through the queue: deliveries per domain never exceed max_connections
// and connections are reused across queue items.
func TestQueueUsesPooledConnections(t *testing.T) {
	var mu sync.Mutex
	active, peak := 0, 0
	d, ln := startMX(t, Config{}, func(*Message) error {
		mu.Lock()
		active++
		peak = max(peak, active)
		mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	}, 100, time.Second)
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, Workers: 10, DomainConns: 2, DomainLookahead: 300 * time.Millisecond}, d.Deliver)
	q.Enqueue("news@x.it", recipients(60, "example.com"), []byte("x\r\n"))
	waitFor(t, 5*time.Second, func() bool { return queueEmpty(dir) })

	mu.Lock()
	defer mu.Unlock()
	if peak > 2 {
		t.Errorf("%d simultaneous deliveries, max_connections is 2", peak)
	}
	if n := ln.n.Load(); n > 2 {
		t.Errorf("%d connections opened for 60 emails, want at most 2", n)
	}
}
