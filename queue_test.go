package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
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

func testQueueConfig(cfg QueueConfig, t *testing.T) QueueConfig {
	if cfg.Dir == "" {
		cfg.Dir = t.TempDir()
	}
	if cfg.BucketSize == 0 {
		cfg.BucketSize = 10 * time.Millisecond
	}
	return cfg
}

func runQueue(t *testing.T, cfg QueueConfig, d DeliverFunc) *Queue {
	t.Helper()
	q, err := NewQueue(testQueueConfig(cfg, t), d)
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

func recipients(n int, domain string) []string {
	r := make([]string, n)
	for i := range r {
		r[i] = fmt.Sprintf("user%d@%s", i, domain)
	}
	return r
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

func TestRoundRobinAcrossDomains(t *testing.T) {
	f := &fakeDeliver{}
	q := runQueue(t, QueueConfig{GlobalPerHour: 36000 * 2, Workers: 1}, f.deliver)
	q.Enqueue("s@x.it", append(recipients(5, "big.com"), "only@small.com"), []byte("x"))
	waitFor(t, 3*time.Second, func() bool { return len(f.records()) == 6 })
	for i, r := range f.records() {
		if r.to == "only@small.com" && i > 2 {
			t.Errorf("small.com was served at position %d, after big.com's backlog", i)
		}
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

func TestRetryKeepsAttemptsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	f1 := &fakeDeliver{fn: func(*Item) error { return &DeliveryError{Code: 451, Msg: "later"} }}
	cfg := QueueConfig{Dir: dir, MaxRetries: 1, RetryDelay: 50 * time.Millisecond}
	q1, err := NewQueue(testQueueConfig(cfg, t), f1.deliver)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { q1.Run(ctx); close(done) }()
	q1.Enqueue("s@x.it", []string{"a@example.com"}, []byte("x"))
	waitFor(t, time.Second, func() bool { return q1.Stats().Deferred == 1 })
	cancel()
	<-done
	q1.Close()

	// after restart the entry still counts its first attempt: one more
	// failure exhausts max_retries = 1
	f2 := &fakeDeliver{fn: f1.fn}
	runQueue(t, cfg, f2.deliver)
	waitFor(t, 2*time.Second, func() bool { return queueEmpty(dir) })
	if n := len(f2.records()); n != 1 {
		t.Errorf("got %d attempts after restart, want 1", n)
	}
	assertLog(t, dir, "giving up after 2 attempts")
}

func TestQueueSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	q1, err := NewQueue(testQueueConfig(QueueConfig{Dir: dir}, t), nil)
	if err != nil {
		t.Fatal(err)
	}
	q1.Enqueue("s@x.it", []string{"a@example.com", "b@example.com", "c@example.com"}, []byte("hello"))
	q1.Close() // never ran

	// simulate a crash while one entry was active
	moved := false
	filepath.WalkDir(filepath.Join(dir, "incoming"), func(p string, d fs.DirEntry, _ error) error {
		if !moved && !d.IsDir() {
			os.Rename(p, filepath.Join(dir, "active", filepath.Base(filepath.Dir(p)), d.Name()))
			moved = true
		}
		return nil
	})
	if !moved {
		t.Fatal("no incoming entry found")
	}

	f := &fakeDeliver{}
	runQueue(t, QueueConfig{Dir: dir}, f.deliver)
	waitFor(t, 2*time.Second, func() bool { return len(f.records()) == 3 && queueEmpty(dir) })
}

func TestActiveLimitBoundsMemory(t *testing.T) {
	var q *Queue
	var maxActive atomic.Int32
	f := &fakeDeliver{fn: func(*Item) error {
		if a := int32(q.Stats().Active); a > maxActive.Load() {
			maxActive.Store(a)
		}
		time.Sleep(5 * time.Millisecond)
		return nil
	}}
	dir := t.TempDir()
	q = runQueue(t, QueueConfig{Dir: dir, ActiveLimit: 4, Workers: 10}, f.deliver)
	for i := 0; i < 10; i++ {
		q.Enqueue("s@x.it", recipients(5, fmt.Sprintf("d%d.com", i)), []byte("x"))
	}
	waitFor(t, 5*time.Second, func() bool { return len(f.records()) == 50 && queueEmpty(dir) })
	if m := maxActive.Load(); m > 4 {
		t.Errorf("active queue reached %d entries, limit is 4", m)
	}
}

// A rate-limited domain with a large backlog is parked in deferred/ at its
// future send time, instead of filling the active queue.
func TestRateLimitedDomainIsParked(t *testing.T) {
	var q *Queue
	var maxDeferred atomic.Int32
	f := &fakeDeliver{fn: func(*Item) error {
		if d := int32(q.Stats().Deferred); d > maxDeferred.Load() {
			maxDeferred.Store(d)
		}
		return nil
	}}
	dir := t.TempDir()
	q = runQueue(t, QueueConfig{
		Dir:             dir,
		DomainRates:     map[string]int{"slow.com": 36000}, // one every 100ms
		DomainLookahead: 300 * time.Millisecond,            // => at most 3 active
		ActiveLimit:     100,
	}, f.deliver)

	q.Enqueue("s@x.it", recipients(8, "slow.com"), []byte("x"))
	q.Enqueue("s@x.it", recipients(5, "fast.com"), []byte("x"))
	waitFor(t, 5*time.Second, func() bool { return len(f.records()) == 13 && queueEmpty(dir) })

	if maxDeferred.Load() == 0 {
		t.Error("expected slow.com entries to be parked in deferred/")
	}
	var slow []time.Time
	fastDone := 0
	for i, r := range f.records() {
		if strings.HasSuffix(r.to, "@slow.com") {
			slow = append(slow, r.at)
		} else if i < 8 {
			fastDone++
		}
	}
	if fastDone != 5 {
		t.Errorf("fast.com should not wait behind slow.com (only %d of 5 in the first 8 sends)", fastDone)
	}
	for i := 1; i < len(slow); i++ {
		if gap := slow[i].Sub(slow[i-1]); gap < 90*time.Millisecond {
			t.Errorf("slow.com sends %d and %d only %v apart", i-1, i, gap)
		}
	}
}

func TestQueueLayout(t *testing.T) {
	dir := t.TempDir()
	q, err := NewQueue(testQueueConfig(QueueConfig{Dir: dir}, t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	q.Enqueue("s@x.it", []string{"a@example.com"}, []byte("Subject: hi\r\n\r\nbody\r\n"))

	var files []string
	filepath.WalkDir(filepath.Join(dir, "incoming"), func(p string, d fs.DirEntry, _ error) error {
		if !d.IsDir() {
			files = append(files, p)
		}
		return nil
	})
	if len(files) != 1 {
		t.Fatalf("got %d incoming files, want 1", len(files))
	}
	name := filepath.Base(files[0])
	if !strings.HasSuffix(name, ".0") || filepath.Base(filepath.Dir(files[0])) != hashDir(name) {
		t.Errorf("unexpected entry path %s", files[0])
	}
	hdr, err := readHeader(files[0])
	if err != nil || hdr.From != "s@x.it" || hdr.To != "a@example.com" {
		t.Errorf("bad header %+v: %v", hdr, err)
	}
	body, _ := readBody(files[0])
	if string(body) != "Subject: hi\r\n\r\nbody\r\n" {
		t.Errorf("bad body %q", body)
	}
	if s := q.Stats(); s.Incoming != 1 {
		t.Errorf("stats %+v, want 1 incoming", s)
	}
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

// queueEmpty reports whether no entry is left in any queue state. Entries
// move between directories while we scan, so it takes several clean scans.
func queueEmpty(dir string) bool {
	for i := 0; i < 3; i++ {
		if !queueEmptyOnce(dir) {
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

func queueEmptyOnce(dir string) bool {
	empty := true
	for _, state := range []string{"incoming", "active", "deferred"} {
		filepath.WalkDir(filepath.Join(dir, state), func(_ string, d fs.DirEntry, _ error) error {
			if d != nil && !d.IsDir() {
				empty = false
			}
			return nil
		})
	}
	return empty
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

func TestDomainConnectionLimit(t *testing.T) {
	var mu sync.Mutex
	cur := map[string]int{}
	peak := map[string]int{}
	total, totalPeak := 0, 0
	f := &fakeDeliver{fn: func(it *Item) error {
		mu.Lock()
		cur[it.Domain]++
		total++
		peak[it.Domain] = max(peak[it.Domain], cur[it.Domain])
		totalPeak = max(totalPeak, total)
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		cur[it.Domain]--
		total--
		mu.Unlock()
		return nil
	}}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{
		Dir: dir, Workers: 10,
		DomainConns:   2,
		DomainConnMax: map[string]int{"strict.com": 1},
	}, f.deliver)
	q.Enqueue("s@x.it", recipients(10, "a.com"), []byte("x"))
	q.Enqueue("s@x.it", recipients(10, "b.com"), []byte("x"))
	q.Enqueue("s@x.it", recipients(5, "strict.com"), []byte("x"))
	waitFor(t, 5*time.Second, func() bool { return len(f.records()) == 25 && queueEmpty(dir) })

	mu.Lock()
	defer mu.Unlock()
	if peak["a.com"] > 2 || peak["b.com"] > 2 || peak["strict.com"] > 1 {
		t.Errorf("per-domain peaks %v exceed limits (2, 2, 1)", peak)
	}
	if totalPeak < 4 {
		t.Errorf("total concurrency peaked at %d: other domains should not wait", totalPeak)
	}
}

func TestThrottlePausesDomain(t *testing.T) {
	var first atomic.Bool
	f := &fakeDeliver{fn: func(it *Item) error {
		if it.Domain == "busy.com" && first.CompareAndSwap(false, true) {
			return &DeliveryError{Code: 421, Throttle: true, Msg: "4.7.0 slow down"}
		}
		return nil
	}}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{
		Dir: dir, Workers: 1, MaxRetries: 3,
		RetryDelay: 10 * time.Millisecond, ThrottlePause: 300 * time.Millisecond,
	}, f.deliver)
	q.Enqueue("s@x.it", recipients(3, "busy.com"), []byte("x"))
	waitFor(t, time.Second, func() bool { return len(f.records()) >= 1 })
	q.Enqueue("s@x.it", []string{"a@other.com"}, []byte("x"))
	waitFor(t, 3*time.Second, func() bool { return len(f.records()) == 5 && queueEmpty(dir) })

	recs := f.records()
	throttledAt := recs[0].at
	for _, r := range recs[1:] {
		gap := r.at.Sub(throttledAt)
		switch {
		case r.to == "a@other.com" && gap > 200*time.Millisecond:
			t.Errorf("other.com waited %v: only busy.com should pause", gap)
		case strings.HasSuffix(r.to, "@busy.com") && gap < 280*time.Millisecond:
			t.Errorf("busy.com sent %v after the 421, during the pause", gap)
		}
	}
	// only the email that got the 421 used an attempt
	assertLog(t, dir, `"status":"deferred"`)
	b, _ := os.ReadFile(filepath.Join(dir, "delivery.log"))
	if n := strings.Count(string(b), `"status":"deferred"`); n != 1 {
		t.Errorf("%d deferred entries, want 1", n)
	}
}

func TestFlushResumesPausedDomain(t *testing.T) {
	var first atomic.Bool
	f := &fakeDeliver{fn: func(it *Item) error {
		if first.CompareAndSwap(false, true) {
			return &DeliveryError{Code: 421, Throttle: true, Msg: "slow down"}
		}
		return nil
	}}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, Workers: 1, MaxRetries: 3, RetryDelay: 10 * time.Millisecond, ThrottlePause: time.Hour}, f.deliver)
	q.Enqueue("s@x.it", recipients(2, "busy.com"), []byte("x"))
	waitFor(t, time.Second, func() bool { return len(q.AdminStats(false).Paused) == 1 })
	if p := q.AdminStats(false).Paused[0]; p.Domain != "busy.com" || time.Until(p.Until) < 50*time.Minute {
		t.Errorf("unexpected pause %+v", p)
	}
	q.Flush(QueueFilter{Domain: "busy.com"})
	waitFor(t, 2*time.Second, func() bool { return queueEmpty(dir) })
	if len(q.AdminStats(false).Paused) != 0 {
		t.Error("domain still paused after flush")
	}
}

// A domain limited only by connections must not take over the active
// queue: the excess is parked using its measured throughput.
func TestConnectionLimitedDomainIsParked(t *testing.T) {
	var q *Queue
	var maxDeferred atomic.Int32
	f := &fakeDeliver{fn: func(it *Item) error {
		if d := int32(q.Stats().Deferred); d > maxDeferred.Load() {
			maxDeferred.Store(d)
		}
		if it.Domain == "big.com" {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}}
	dir := t.TempDir()
	q = runQueue(t, QueueConfig{
		Dir: dir, Workers: 4, ActiveLimit: 20,
		DomainConns:     1,
		DomainLookahead: 100 * time.Millisecond, // ~5 big.com emails in memory once measured
	}, f.deliver)
	q.Enqueue("s@x.it", recipients(40, "big.com"), []byte("x"))
	q.Enqueue("s@x.it", recipients(3, "small.com"), []byte("x"))
	deadline := time.Now().Add(5 * time.Second)
	for !(len(f.records()) == 43 && queueEmpty(dir)) {
		if time.Now().After(deadline) {
			t.Fatalf("stuck: %d sent, stats %+v, buckets %v", len(f.records()), q.Stats(), q.buckets.h)
		}
		time.Sleep(10 * time.Millisecond)
	}

	smallDone := 0
	for i, r := range f.records() {
		if strings.HasSuffix(r.to, "@small.com") && i < 20 {
			smallDone++
		}
	}
	if smallDone != 3 {
		t.Errorf("small.com waited behind big.com's backlog (%d of 3 in the first 20 sends)", smallDone)
	}
}
