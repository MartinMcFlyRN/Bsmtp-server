package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestGroupCommit(t *testing.T) {
	dir := t.TempDir()
	q, err := NewQueue(testQueueConfig(QueueConfig{Dir: dir, Fsync: true}, t), nil)
	if err != nil {
		t.Fatal(err)
	}
	const sessions, perSession = 20, 25
	var wg sync.WaitGroup
	for s := 0; s < sessions; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			for i := 0; i < perSession; i++ {
				if err := q.Enqueue("s@x.it", []string{fmt.Sprintf("u%d-%d@example.com", s, i)}, []byte("x")); err != nil {
					t.Error(err)
				}
			}
		}(s)
	}
	wg.Wait()
	batches := q.commit.batches.Load()
	q.Close()

	n := 0
	q.walkIncoming(func(path string) bool { n++; return true })
	if n != sessions*perSession {
		t.Errorf("got %d entries, want %d", n, sessions*perSession)
	}
	if batches >= int64(n) {
		t.Errorf("%d commits for %d entries: no grouping", batches, n)
	}
	t.Logf("%d entries in %d commits", n, batches)
	// no temporary files left behind
	filepath.WalkDir(filepath.Join(dir, "incoming"), func(p string, d os.DirEntry, _ error) error {
		if strings.HasPrefix(d.Name(), ".") && !d.IsDir() {
			t.Errorf("leftover temp file %s", p)
		}
		return nil
	})
}

func TestQueueDirLock(t *testing.T) {
	dir := t.TempDir()
	q1, err := NewQueue(testQueueConfig(QueueConfig{Dir: dir}, t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewQueue(testQueueConfig(QueueConfig{Dir: dir}, t), nil); !errors.Is(err, errQueueLocked) {
		t.Errorf("second open: got %v, want errQueueLocked", err)
	}
	q1.Close()
	q2, err := NewQueue(testQueueConfig(QueueConfig{Dir: dir}, t), nil)
	if err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	q2.Close()
}

func TestFlush(t *testing.T) {
	failFirst := sync.Map{}
	f := &fakeDeliver{fn: func(it *Item) error {
		if _, seen := failFirst.LoadOrStore(it.To, true); !seen {
			return &DeliveryError{Code: 451, Msg: "later"}
		}
		return nil
	}}
	dir := t.TempDir()
	q := runQueue(t, QueueConfig{Dir: dir, MaxRetries: 3, RetryDelay: time.Hour}, f.deliver)
	q.Enqueue("s@x.it", []string{"a@one.com", "b@two.com"}, []byte("x"))
	waitFor(t, time.Second, func() bool { return q.Stats().Deferred == 2 })

	n, err := q.Flush(QueueFilter{Domain: "one.com"})
	if err != nil || n != 1 {
		t.Fatalf("flush one.com: moved %d, err %v", n, err)
	}
	waitFor(t, time.Second, func() bool { return len(f.records()) == 3 })
	time.Sleep(50 * time.Millisecond)
	if s := q.Stats(); s.Deferred != 1 {
		t.Errorf("two.com should still be deferred: %+v", s)
	}

	if n, _ := q.Flush(QueueFilter{}); n != 1 {
		t.Errorf("flush all moved %d, want 1", n)
	}
	waitFor(t, time.Second, func() bool { return queueEmpty(dir) })
}

func TestRemoveCampaign(t *testing.T) {
	f := &fakeDeliver{}
	dir := t.TempDir()
	// slow.com: one send every 200ms, so most entries stay queued
	q := runQueue(t, QueueConfig{
		Dir:             dir,
		DomainRates:     map[string]int{"slow.com": 18000},
		DomainLookahead: 600 * time.Millisecond, // 3 active, the rest parked
	}, f.deliver)

	q.Enqueue("promo@x.it", recipients(10, "slow.com"), []byte("x"))
	q.Enqueue("news@x.it", []string{"keep@slow.com"}, []byte("x"))
	waitFor(t, time.Second, func() bool { s := q.Stats(); return s.Active > 0 && s.Deferred > 0 })

	removed, inflight := q.Remove(QueueFilter{From: "PROMO@x.it"})
	sentBefore := 0
	for _, r := range f.records() {
		if r.to != "keep@slow.com" {
			sentBefore++
		}
	}
	if removed+inflight+sentBefore != 10 {
		t.Errorf("removed %d + in flight %d + already sent %d != 10", removed, inflight, sentBefore)
	}

	waitFor(t, 5*time.Second, func() bool { return queueEmpty(dir) })
	promo := 0
	for _, r := range f.records() {
		if r.to != "keep@slow.com" {
			promo++
		}
	}
	if promo != sentBefore+inflight {
		t.Errorf("%d promo emails sent after removal", promo-sentBefore-inflight)
	}
	assertLog(t, dir, `"status":"removed"`, `"to":"keep@slow.com"`)
}

func TestControlSocketAndCLI(t *testing.T) {
	// short path: Unix socket paths are limited to ~104 bytes
	dir, err := os.MkdirTemp("/tmp", "bsmtp")
	if err != nil {
		t.Skip("no /tmp:", err)
	}
	defer os.RemoveAll(dir)
	qdir := filepath.Join(dir, "q")
	conf := filepath.Join(dir, "bsmtp.toml")
	os.WriteFile(conf, []byte(fmt.Sprintf("[queue]\ndir = %q\n", qdir)), 0o644)

	run := func(args ...string) (string, string, int) {
		var out, errb bytes.Buffer
		code := queueCommand(append(args, "-config", conf), &out, &errb)
		return out.String(), errb.String(), code
	}

	// server not running: queue opened directly
	q0, _ := NewQueue(testQueueConfig(QueueConfig{Dir: qdir}, t), nil)
	q0.Enqueue("s@x.it", []string{"a@one.com", "b@one.com", "c@two.com"}, []byte("x"))
	q0.Close()
	out, errs, code := run("stats", "-domains")
	if code != 0 || !strings.Contains(out, "incoming           3") || !strings.Contains(out, "one.com") || !strings.Contains(errs, "opened directly") {
		t.Fatalf("offline stats (code %d):\n%s%s", code, out, errs)
	}

	// server running: through the control socket
	block := make(chan struct{})
	q := runQueue(t, QueueConfig{Dir: qdir, Workers: 1}, func(context.Context, *Item, []byte) error { <-block; return nil })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.ServeControl(ctx)
	waitFor(t, time.Second, func() bool { _, err := os.Stat(controlSocketPath(qdir)); return err == nil })

	out, errs, code = run("remove", "-domain", "one.com")
	if code != 0 || !strings.Contains(errs, "running server") {
		t.Fatalf("remove via server (code %d):\n%s%s", code, out, errs)
	}
	// one email is being delivered (worker blocked): if it is for one.com
	// it is reported as in flight instead of removed
	var removed, inflight int
	fmt.Sscanf(out, "%d emails removed\n%d matching", &removed, &inflight)
	if removed+inflight != 2 {
		t.Errorf("removed %d + in flight %d, want 2:\n%s", removed, inflight, out)
	}
	out, _, _ = run("stats")
	if want := fmt.Sprintf("total %14d", 3-removed); !strings.Contains(out, want) {
		t.Errorf("stats output missing %q:\n%s", want, out)
	}
	close(block)

	if _, errs, code := run("remove"); code != 2 || !strings.Contains(errs, "needs a filter") {
		t.Errorf("remove without filter: code %d, %s", code, errs)
	}
}
