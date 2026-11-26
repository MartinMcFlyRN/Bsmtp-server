package main

import (
	"context"
	"errors"
	"net"
	"net/smtp"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sendRecord struct {
	to string
	at time.Time
}

// fakeDeliver records each attempt and returns whatever fn decides.
type fakeDeliver struct {
	mu    sync.Mutex
	sends []sendRecord
	fn    func(it *Item) error
}

func (f *fakeDeliver) deliver(_ context.Context, it *Item, _ []byte) error {
	f.mu.Lock()
	f.sends = append(f.sends, sendRecord{it.To, time.Now()})
	f.mu.Unlock()
	if f.fn != nil {
		return f.fn(it)
	}
	return nil
}

func (f *fakeDeliver) records() []sendRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sendRecord(nil), f.sends...)
}

func runQueue(t *testing.T, cfg QueueConfig, d DeliverFunc) *Queue {
	t.Helper()
	if cfg.Dir == "" {
		cfg.Dir = t.TempDir()
	}
	q, err := NewQueue(cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { q.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done; q.Close() })
	return q
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for condition")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDomainRateLimit(t *testing.T) {
	f := &fakeDeliver{}
	// 36000/h = one every 100ms for example.com; other.com unlimited
	q := runQueue(t, QueueConfig{DomainRates: map[string]int{"example.com": 36000}}, f.deliver)

	q.Enqueue("s@x.it", []string{"a@example.com", "b@example.com", "c@example.com", "d@other.com", "e@other.com"}, []byte("x"))
	waitFor(t, 2*time.Second, func() bool { return len(f.records()) == 5 })

	var ex []time.Time
	for _, r := range f.records() {
		if strings.HasSuffix(r.to, "@example.com") {
			ex = append(ex, r.at)
		}
	}
	for i := 1; i < len(ex); i++ {
		if gap := ex[i].Sub(ex[i-1]); gap < 90*time.Millisecond {
			t.Errorf("example.com sends %d and %d only %v apart", i-1, i, gap)
		}
	}
}

func TestGlobalRateLimit(t *testing.T) {
	f := &fakeDeliver{}
	q := runQueue(t, QueueConfig{GlobalPerHour: 36000}, f.deliver) // one every 100ms
	q.Enqueue("s@x.it", []string{"a@d1.com", "b@d2.com", "c@d3.com", "d@d4.com"}, []byte("x"))
	waitFor(t, 2*time.Second, func() bool { return len(f.records()) == 4 })

	r := f.records()
	if total := r[3].at.Sub(r[0].at); total < 270*time.Millisecond {
		t.Errorf("4 sends took %v, expected >= 300ms with global limit", total)
	}
}

func TestRetryThenSuccess(t *testing.T) {
	var calls atomic.Int32
	f := &fakeDeliver{fn: func(*Item) error {
		if calls.Add(1) <= 2 {
			return &DeliveryError{Code: 451, Msg: "try again later"}
		}
		return nil
	}}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, MaxRetries: 3, RetryDelay: 20 * time.Millisecond}, f.deliver)
	q.Enqueue("s@x.it", []string{"a@example.com"}, []byte("x"))

	waitFor(t, 2*time.Second, func() bool { return queueEmpty(dir) })
	if n := len(f.records()); n != 3 {
		t.Errorf("got %d attempts, want 3", n)
	}
	assertLog(t, dir, `"status":"deferred"`, `"status":"sent"`)
}

func TestRetriesExhausted(t *testing.T) {
	f := &fakeDeliver{fn: func(*Item) error { return &DeliveryError{Code: 421, Msg: "busy"} }}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, MaxRetries: 2, RetryDelay: 10 * time.Millisecond}, f.deliver)
	q.Enqueue("s@x.it", []string{"a@example.com"}, []byte("x"))

	waitFor(t, 2*time.Second, func() bool { return queueEmpty(dir) })
	if n := len(f.records()); n != 3 { // 1 attempt + 2 retries
		t.Errorf("got %d attempts, want 3", n)
	}
	assertLog(t, dir, `"status":"bounced"`, "giving up after 3 attempts")
}

func TestPermanentFailureNoRetry(t *testing.T) {
	f := &fakeDeliver{fn: func(*Item) error { return &DeliveryError{Permanent: true, Code: 550, Msg: "no such user"} }}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, MaxRetries: 5, RetryDelay: 10 * time.Millisecond}, f.deliver)
	q.Enqueue("s@x.it", []string{"a@example.com"}, []byte("x"))

	waitFor(t, 2*time.Second, func() bool { return queueEmpty(dir) })
	if n := len(f.records()); n != 1 {
		t.Errorf("got %d attempts, want 1", n)
	}
	assertLog(t, dir, `"status":"bounced"`, `"code":550`)
}

func TestQueueSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	q1, err := NewQueue(QueueConfig{Dir: dir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	q1.Enqueue("s@x.it", []string{"a@example.com", "b@example.com"}, []byte("hello"))
	q1.Close() // never ran

	f := &fakeDeliver{}
	runQueue(t, QueueConfig{Dir: dir}, f.deliver)
	waitFor(t, 2*time.Second, func() bool { return len(f.records()) == 2 && queueEmpty(dir) })
}

// End-to-end: real Deliverer against a local bsmtp acting as the remote MX.
func TestDelivererAgainstLocalMX(t *testing.T) {
	var greylisted atomic.Bool
	var got []*Message
	var mu sync.Mutex
	mx := NewServer(Config{Hostname: "mx.test"}, func(m *Message) error {
		switch {
		case m.To[0] == "nobody@example.com":
			return &SMTPError{Code: 550, Msg: "5.1.1 User unknown"}
		case greylisted.CompareAndSwap(false, true): // first attempt for mario
			return &SMTPError{Code: 451, Msg: "4.7.1 Greylisted, try later"}
		}
		mu.Lock()
		got = append(got, m)
		mu.Unlock()
		return nil
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go mx.Serve(ln)
	t.Cleanup(func() { mx.Shutdown(context.Background()) })
	_, port, _ := net.SplitHostPort(ln.Addr().String())

	d := &Deliverer{
		Hostname: "sender.test", Port: port,
		Resolver:    fakeResolver{mx: "127.0.0.1"},
		DialTimeout: time.Second, Timeout: 5 * time.Second,
	}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, MaxRetries: 3, RetryDelay: 20 * time.Millisecond}, d.Deliver)

	// submit through our own SMTP front-end, like a real client would
	front := NewServer(Config{}, func(m *Message) error { return q.Enqueue(m.From, m.To, m.Data) })
	fln, _ := net.Listen("tcp", "127.0.0.1:0")
	go front.Serve(fln)
	t.Cleanup(func() { front.Shutdown(context.Background()) })

	body := "Subject: DEM\r\n\r\nOfferta!\r\n"
	if err := smtp.SendMail(fln.Addr().String(), nil, "news@x.it", []string{"mario@example.com"}, []byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := smtp.SendMail(fln.Addr().String(), nil, "news@x.it", []string{"nobody@example.com"}, []byte(body)); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 3*time.Second, func() bool { return queueEmpty(dir) })
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0].To[0] != "mario@example.com" || !strings.HasSuffix(string(got[0].Data), body) {
		t.Fatalf("unexpected delivered messages: %+v", got)
	}
	assertLog(t, dir, "Greylisted", `"code":451`, `"code":550`, "User unknown", `"status":"sent"`)
}

type fakeResolver struct{ mx string }

func (r fakeResolver) LookupMX(context.Context, string) ([]*net.MX, error) {
	return []*net.MX{{Host: r.mx + ".", Pref: 10}}, nil
}
func (r fakeResolver) LookupHost(context.Context, string) ([]string, error) {
	return nil, errors.New("unused")
}

func queueEmpty(dir string) bool {
	items, _ := filepath.Glob(filepath.Join(dir, "items", "*.json"))
	msgs, _ := filepath.Glob(filepath.Join(dir, "msgs", "*.eml"))
	return len(items) == 0 && len(msgs) == 0
}

func assertLog(t *testing.T, dir string, wants ...string) {
	t.Helper()
	var b []byte
	waitFor(t, time.Second, func() bool {
		b, _ = os.ReadFile(filepath.Join(dir, "delivery.log"))
		for _, w := range wants {
			if !strings.Contains(string(b), w) {
				return false
			}
		}
		return true
	})
}
