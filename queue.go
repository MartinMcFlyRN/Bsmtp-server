package main

// The queue is split by state into directories, in the style of Postfix:
//
//	incoming/<hh>/<id>.<n>   accepted, not yet scheduled
//	active/<hh>/<id>.<n>     loaded in memory: waiting for a send slot or being delivered
//	deferred/<ms>/<id>.<n>   waiting for a retry or for a rate-limited domain, by due time
//	corrupt/<id>.<n>         unreadable entries, set aside for inspection
//
// Each entry is one file per recipient: a JSON header line followed by the
// raw message. Its content never changes after it is written. Moving between
// states is a rename. <hh> is one of 256 hash buckets that keep directories
// small. <n> is the number of delivery attempts made so far. <ms> is the
// bucket's due time in Unix milliseconds.
//
// Only the active queue is held in memory, bounded by ActiveLimit. A loader
// goroutine refills it from due deferred buckets first, then from incoming.

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"log"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const hashBuckets = 256

// QueueConfig controls storage, rate limits and retries.
type QueueConfig struct {
	Dir           string
	GlobalPerHour int            // total sends per hour, 0 = unlimited
	DomainPerHour int            // default sends per hour per destination domain, 0 = unlimited
	DomainRates   map[string]int // per-domain overrides of DomainPerHour
	MaxRetries    int            // retries after the first attempt on temporary (4xx) failures
	RetryDelay    time.Duration  // delay before the first retry; doubles at each retry
	MaxRetryDelay time.Duration  // cap for the retry delay
	Workers       int            // concurrent deliveries
	ActiveLimit   int            // max entries held in memory (queued + in flight)
	DomainConns   int            // default max concurrent deliveries per domain, 0 = unlimited
	DomainConnMax map[string]int // per-domain overrides of DomainConns
	ThrottlePause time.Duration  // pause a domain after 421 or unreachable MX, 0 = never
	Fsync         bool           // fsync each entry on enqueue (durable, slower)

	// Tuning; the defaults suit production, tests shorten them.
	BucketSize      time.Duration // granularity of deferred time buckets (default 1m)
	DomainLookahead time.Duration // sending time a rate-limited domain may hold in memory (default 5m)
}

// Item is one recipient of one message.
type Item struct {
	ID       string
	From     string
	To       string
	Domain   string
	Attempts int
	Created  time.Time
}

// entryHeader is the first line of every queue file.
type entryHeader struct {
	From    string    `json:"from"`
	To      string    `json:"to"`
	Created time.Time `json:"created"`
}

// DeliverFunc delivers one item. A *DeliveryError with Permanent set
// stops retries; any other error is treated as temporary.
type DeliverFunc func(ctx context.Context, it *Item, data []byte) error

// QueueStats is a snapshot of the queue sizes.
type QueueStats struct {
	Incoming int // on disk, not yet scheduled
	Active   int // in memory (queued + in flight)
	Deferred int // on disk, waiting for their due time
	Domains  int // domains with state in memory
}

type domainQueue struct {
	items         []*Item       // FIFO of items ready to send
	lim           *limiter      // per-domain hourly rate
	maxConns      int           // max concurrent deliveries, 0 = unlimited
	inflight      int           // deliveries in progress
	pausedUntil   time.Time     // no new deliveries before this (throttling)
	avgDur        time.Duration // moving average of delivery time
	count         int           // items in the active queue (queued + in flight)
	reservedUntil time.Time     // next free slot for entries parked in deferred/
	seq           uint64        // when it was last served: round-robin among equals
	index         int           // position in Queue.ready, -1 if not there
}

// readyAt is when the domain may start its next delivery.
func (dq *domainQueue) readyAt() time.Time {
	if dq.pausedUntil.After(dq.lim.next) {
		return dq.pausedUntil
	}
	return dq.lim.next
}

func (dq *domainQueue) canDispatch() bool {
	return len(dq.items) > 0 && (dq.maxConns == 0 || dq.inflight < dq.maxConns)
}

// interval estimates the time between two sends of this domain: its rate
// limit or, for a domain limited by connections, the average delivery
// time divided by the connections, whichever is slower. 0 = no limit.
// known is false for a connection-limited domain not yet measured.
func (dq *domainQueue) interval() (iv time.Duration, known bool) {
	iv = dq.lim.interval
	if dq.maxConns > 0 {
		if dq.avgDur == 0 {
			return iv, iv > 0 // the rate is the best guess we have
		}
		iv = max(iv, dq.avgDur/time.Duration(dq.maxConns))
	}
	return iv, true
}

// capacity is how many items the domain may hold in the active queue:
// DomainLookahead worth of sends, or a small batch until measured.
func (dq *domainQueue) capacity(lookahead time.Duration, activeLimit int) int {
	iv, known := dq.interval()
	switch {
	case !known:
		return max(1, min(dq.maxConns*20, activeLimit))
	case iv == 0:
		return activeLimit
	}
	return max(1, min(int(math.Ceil(float64(lookahead)/float64(iv))), activeLimit))
}

// reschedule puts the domain in the ready heap if it can dispatch, or
// takes it out. Caller holds q.mu.
func (q *Queue) reschedule(dq *domainQueue) {
	want := dq.canDispatch()
	switch {
	case want && dq.index < 0:
		heap.Push(&q.ready, dq)
	case want:
		heap.Fix(&q.ready, dq.index)
	case dq.index >= 0:
		heap.Remove(&q.ready, dq.index)
	}
}

// Queue is a persistent, rate-limited outbound queue.
type Queue struct {
	cfg     QueueConfig
	deliver DeliverFunc
	dlog    *deliveryLog

	mu       sync.Mutex
	domains  map[string]*domainQueue
	ready    domainHeap // domains with queued items, by next allowed send
	global   *limiter
	seq      uint64
	active   int
	incoming int
	deferred int
	buckets  bucketSet

	inflight map[*Item]struct{} // items handed to a worker

	wake     chan struct{} // dispatcher: new item in the active queue
	loadWake chan struct{} // loader: new incoming entry or free room
	wg       sync.WaitGroup

	lock   *os.File   // exclusive lock on the queue directory
	commit *committer // group fsync, nil when Fsync is off

	adminCh       chan func() // admin operations run on the loader goroutine
	loaderRunning atomic.Bool
	loaderExit    chan struct{}

	// owned by the loader goroutine
	inDir    int      // next incoming hash bucket to list
	inNames  []string // listed, not yet admitted
	defDir   int64    // deferred bucket being drained, 0 = none
	defNames []string
}

func NewQueue(cfg QueueConfig, deliver DeliverFunc) (*Queue, error) {
	if cfg.Workers <= 0 {
		cfg.Workers = 10
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 10 * time.Minute
	}
	if cfg.MaxRetryDelay <= 0 {
		cfg.MaxRetryDelay = 4 * time.Hour
	}
	if cfg.ActiveLimit <= 0 {
		cfg.ActiveLimit = 10000
	}
	if cfg.BucketSize < time.Millisecond {
		cfg.BucketSize = time.Minute
	}
	if cfg.DomainLookahead <= 0 {
		cfg.DomainLookahead = 5 * time.Minute
	}
	q := &Queue{
		cfg:        cfg,
		deliver:    deliver,
		domains:    make(map[string]*domainQueue),
		global:     newLimiter(cfg.GlobalPerHour),
		buckets:    bucketSet{set: make(map[int64]bool)},
		inflight:   make(map[*Item]struct{}),
		wake:       make(chan struct{}, 1),
		loadWake:   make(chan struct{}, 1),
		adminCh:    make(chan func()),
		loaderExit: make(chan struct{}),
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	q.lock = lock
	if err := q.open(); err != nil {
		lock.Close()
		return nil, err
	}
	dlog, err := openDeliveryLog(filepath.Join(cfg.Dir, "delivery.log"))
	if err != nil {
		lock.Close()
		return nil, err
	}
	q.dlog = dlog
	if cfg.Fsync {
		q.commit = newCommitter()
	}
	return q, nil
}

// errQueueLocked means another bsmtp process is using the queue directory.
var errQueueLocked = errors.New("queue directory is in use by another bsmtp process")

// open creates the directory layout, recovers entries left active by a
// crash and counts what is on disk. It reads file names only, never
// file contents, so it stays fast with millions of entries.
func (q *Queue) open() error {
	for _, state := range []string{"incoming", "active"} {
		for i := 0; i < hashBuckets; i++ {
			if err := os.MkdirAll(filepath.Join(q.cfg.Dir, state, hex2(i)), 0o755); err != nil {
				return err
			}
		}
	}
	for _, d := range []string{"deferred", "corrupt"} {
		if err := os.MkdirAll(filepath.Join(q.cfg.Dir, d), 0o755); err != nil {
			return err
		}
	}
	if _, err := os.Stat(filepath.Join(q.cfg.Dir, "items")); err == nil {
		log.Printf("queue: %s contains items/ and msgs/ from the old queue format; they are ignored", q.cfg.Dir)
	}

	recovered := 0
	for i := 0; i < hashBuckets; i++ {
		dir := hex2(i)
		for _, name := range listEntries(filepath.Join(q.cfg.Dir, "active", dir)) {
			if err := os.Rename(q.statePath("active", name), q.statePath("incoming", name)); err != nil {
				return err
			}
			recovered++
		}
		entries, err := os.ReadDir(filepath.Join(q.cfg.Dir, "incoming", dir))
		if err != nil {
			return err
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".") { // interrupted enqueue
				os.Remove(filepath.Join(q.cfg.Dir, "incoming", dir, e.Name()))
				continue
			}
			q.incoming++
		}
	}

	entries, err := os.ReadDir(filepath.Join(q.cfg.Dir, "deferred"))
	if err != nil {
		return err
	}
	for _, e := range entries {
		b, err := strconv.ParseInt(e.Name(), 10, 64)
		if err != nil || !e.IsDir() {
			continue
		}
		n := len(listEntries(q.deferredDir(b)))
		if n == 0 {
			os.Remove(q.deferredDir(b))
			continue
		}
		q.deferred += n
		q.buckets.add(b)
	}

	if recovered+q.incoming+q.deferred > 0 {
		log.Printf("queue: restored %d incoming (%d recovered from active), %d deferred",
			q.incoming, recovered, q.deferred)
	}
	return nil
}

func (q *Queue) statePath(state, name string) string {
	return filepath.Join(q.cfg.Dir, state, hashDir(name), name)
}

func (q *Queue) deferredDir(bucket int64) string {
	return filepath.Join(q.cfg.Dir, "deferred", strconv.FormatInt(bucket, 10))
}

// bucketFor rounds t up to the next deferred bucket boundary.
func (q *Queue) bucketFor(t time.Time) int64 {
	bs := q.cfg.BucketSize.Milliseconds()
	return (t.UnixMilli() + bs - 1) / bs * bs
}

// Enqueue stores one entry per recipient in incoming/. It returns once
// the entries are durable (with Fsync) and visible to the loader.
func (q *Queue) Enqueue(from string, to []string, data []byte) error {
	now := time.Now()
	files := make([]*pendingFile, 0, len(to))
	fail := func(err error) error {
		for _, p := range files {
			p.f.Close()
		}
		removeTmp(files)
		return err
	}
	// Everything is written under temporary names first, so a failure
	// leaves no recipient visible to the loader.
	for _, rcpt := range to {
		hdr, err := json.Marshal(entryHeader{From: from, To: rcpt, Created: now})
		if err != nil {
			return fail(err)
		}
		final := q.statePath("incoming", entryName(newID(), 0))
		tmp := filepath.Join(filepath.Dir(final), "."+filepath.Base(final)+".tmp")
		f, err := writeEntry(tmp, hdr, data)
		if err != nil {
			return fail(err)
		}
		files = append(files, &pendingFile{f: f, tmp: tmp, final: final})
	}

	if q.commit != nil {
		if err := q.commit.commit(files); err != nil {
			return err
		}
		q.addIncoming(len(files))
		return nil
	}
	for _, p := range files {
		p.f.Close()
	}
	for i, p := range files {
		if err := os.Rename(p.tmp, p.final); err != nil {
			removeTmp(files[i:])
			q.addIncoming(i)
			return err
		}
	}
	q.addIncoming(len(files))
	return nil
}

func (q *Queue) addIncoming(n int) {
	if n == 0 {
		return
	}
	q.mu.Lock()
	q.incoming += n
	q.mu.Unlock()
	notify(q.loadWake)
}

// writeEntry writes header and data to path and returns the open file.
func writeEntry(path string, hdr, data []byte) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	w := bufio.NewWriterSize(f, 64<<10)
	w.Write(hdr)
	w.WriteByte('\n')
	w.Write(data)
	if err := w.Flush(); err != nil {
		f.Close()
		os.Remove(path)
		return nil, err
	}
	return f, nil
}

// Run dispatches deliveries until ctx is cancelled, then waits for
// in-flight deliveries to finish. Entries still active on disk are
// recovered into incoming/ at the next start.
func (q *Queue) Run(ctx context.Context) {
	q.loaderRunning.Store(true)
	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		defer close(q.loaderExit)
		q.loader(ctx)
	}()

	sem := make(chan struct{}, q.cfg.Workers)
	stats := time.NewTicker(time.Minute)
	defer stats.Stop()
	defer q.wg.Wait()

	for {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		it, wait := q.next(time.Now())
		for it == nil {
			var timer *time.Timer
			var tc <-chan time.Time
			if wait >= 0 {
				timer = time.NewTimer(wait)
				tc = timer.C
			}
			select {
			case <-tc:
			case <-q.wake:
			case <-stats.C:
				q.logStats()
				q.gcDomains()
			case <-ctx.Done():
				return
			}
			if timer != nil {
				timer.Stop()
			}
			it, wait = q.next(time.Now())
		}
		q.wg.Add(1)
		go func() {
			defer q.wg.Done()
			defer func() { <-sem }()
			q.process(it)
		}()
	}
}

// next returns an item allowed to be sent now, or how long to wait
// (negative = nothing queued, wait for a signal).
func (q *Queue) next(now time.Time) (*Item, time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if !q.global.ready(now) {
		return nil, q.global.next.Sub(now)
	}
	if len(q.ready) == 0 {
		return nil, -1
	}
	dq := q.ready[0]
	if at := dq.readyAt(); at.After(now) {
		return nil, at.Sub(now)
	}
	it := dq.items[0]
	dq.items[0] = nil
	dq.items = dq.items[1:]
	dq.lim.take(now)
	q.global.take(now)
	q.seq++
	dq.seq = q.seq
	dq.inflight++
	q.inflight[it] = struct{}{}
	q.reschedule(dq)
	return it, 0
}

// ---- loader: refills the active queue from disk ----

func (q *Queue) loader(ctx context.Context) {
	for {
		q.fill()
		var timer *time.Timer
		var tc <-chan time.Time
		q.mu.Lock()
		b, ok := q.buckets.min()
		room := q.active < q.cfg.ActiveLimit
		q.mu.Unlock()
		if ok && room {
			timer = time.NewTimer(time.Until(time.UnixMilli(b)))
			tc = timer.C
		}
		select {
		case <-q.loadWake:
		case <-tc:
		case fn := <-q.adminCh:
			fn()
		case <-ctx.Done():
			return
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (q *Queue) fill() {
	for {
		select { // don't make admin commands wait for a long fill
		case fn := <-q.adminCh:
			fn()
		default:
		}
		q.mu.Lock()
		room := q.active < q.cfg.ActiveLimit
		q.mu.Unlock()
		if !room {
			return
		}
		if name, ok := q.nextDeferred(); ok {
			q.admit(filepath.Join(q.deferredDir(q.defDir), name), true, name)
		} else if name, ok := q.nextIncoming(); ok {
			q.admit(q.statePath("incoming", name), false, name)
		} else {
			return
		}
	}
}

// nextDeferred returns the next entry from a deferred bucket that is due.
func (q *Queue) nextDeferred() (string, bool) {
	for len(q.defNames) == 0 {
		if q.defDir != 0 {
			// drained. New entries always go to future buckets, so this
			// one stays empty.
			os.Remove(q.deferredDir(q.defDir))
			q.mu.Lock()
			q.buckets.remove(q.defDir)
			q.mu.Unlock()
			q.defDir = 0
		}
		q.mu.Lock()
		b, ok := q.buckets.min()
		q.mu.Unlock()
		if !ok || time.UnixMilli(b).After(time.Now()) {
			return "", false
		}
		q.defDir = b
		q.defNames = listEntries(q.deferredDir(b))
	}
	name := q.defNames[0]
	q.defNames = q.defNames[1:]
	return name, true
}

// nextIncoming returns the next incoming entry, visiting hash buckets
// round-robin.
func (q *Queue) nextIncoming() (string, bool) {
	for scanned := 0; len(q.inNames) == 0; scanned++ {
		q.mu.Lock()
		n := q.incoming
		q.mu.Unlock()
		if n <= 0 || scanned == hashBuckets {
			return "", false
		}
		q.inNames = listEntries(filepath.Join(q.cfg.Dir, "incoming", hex2(q.inDir)))
		q.inDir = (q.inDir + 1) % hashBuckets
	}
	name := q.inNames[0]
	q.inNames = q.inNames[1:]
	return name, true
}

// admit moves an entry into the active queue. If its domain already
// holds its share of the active queue, the entry is parked in deferred/
// at the time the domain's rate will leave room for it.
func (q *Queue) admit(src string, fromDeferred bool, name string) {
	id, attempts, err := parseName(name)
	var hdr entryHeader
	if err == nil {
		hdr, err = readHeader(src)
	}
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log.Printf("queue: moving unreadable entry %s to corrupt/: %v", name, err)
			os.Rename(src, filepath.Join(q.cfg.Dir, "corrupt", name))
		}
		q.mu.Lock()
		q.dropSource(fromDeferred)
		q.mu.Unlock()
		return
	}
	it := &Item{ID: id, From: hdr.From, To: hdr.To, Domain: domainOf(hdr.To), Attempts: attempts, Created: hdr.Created}

	q.mu.Lock()
	dq := q.domainQueue(it.Domain)
	if dq.count >= dq.capacity(q.cfg.DomainLookahead, q.cfg.ActiveLimit) {
		recheck := min(5*time.Second, q.cfg.DomainLookahead)
		b := q.bucketFor(dq.reserveSlot(time.Now(), q.cfg.BucketSize, recheck))
		q.buckets.add(b)
		q.mu.Unlock()
		if err := q.moveToDeferred(src, b, name); err != nil {
			log.Printf("queue: parking %s: %v", name, err)
			return
		}
		if !fromDeferred {
			q.mu.Lock()
			q.incoming--
			q.deferred++
			q.mu.Unlock()
		}
		return
	}
	dq.count++
	q.active++
	q.mu.Unlock()

	if err := os.Rename(src, q.statePath("active", name)); err != nil {
		log.Printf("queue: activating %s: %v", name, err)
		q.mu.Lock()
		dq.count--
		q.active--
		q.mu.Unlock()
		return
	}
	q.mu.Lock()
	q.dropSource(fromDeferred)
	dq.items = append(dq.items, it)
	q.reschedule(dq)
	q.mu.Unlock()
	notify(q.wake)
}

// dropSource decrements the counter of the state an entry left. Caller holds q.mu.
func (q *Queue) dropSource(fromDeferred bool) {
	if fromDeferred {
		q.deferred--
	} else {
		q.incoming--
	}
}

func (q *Queue) moveToDeferred(src string, bucket int64, name string) error {
	dir := q.deferredDir(bucket)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.Rename(src, filepath.Join(dir, name))
}

// domainQueue returns the state for a domain, creating it. Caller holds q.mu.
func (q *Queue) domainQueue(name string) *domainQueue {
	dq := q.domains[name]
	if dq != nil {
		return dq
	}
	rate, ok := q.cfg.DomainRates[name]
	if !ok {
		rate = q.cfg.DomainPerHour
	}
	conns, ok := q.cfg.DomainConnMax[name]
	if !ok {
		conns = q.cfg.DomainConns
	}
	dq = &domainQueue{lim: newLimiter(rate), maxConns: conns, index: -1}
	q.domains[name] = dq
	return dq
}

// reserveSlot returns when a parked entry should come back: after the
// items already active for the domain and those parked before it. A
// domain whose speed is not measured yet gets its entries back after
// recheck, when it is.
func (dq *domainQueue) reserveSlot(now time.Time, minDelay, recheck time.Duration) time.Time {
	iv, known := dq.interval()
	if !known {
		return now.Add(max(minDelay, recheck))
	}
	slot := dq.lim.next
	if slot.Before(now) {
		slot = now
	}
	slot = slot.Add(time.Duration(dq.count) * iv)
	if slot.Before(dq.reservedUntil) {
		slot = dq.reservedUntil
	}
	if earliest := now.Add(minDelay); slot.Before(earliest) {
		slot = earliest
	}
	dq.reservedUntil = slot.Add(iv)
	return slot
}

// gcDomains forgets idle domains whose limiter state no longer matters.
func (q *Queue) gcDomains() {
	now := time.Now()
	q.mu.Lock()
	defer q.mu.Unlock()
	for name, dq := range q.domains {
		if dq.count == 0 && dq.index < 0 && dq.lim.ready(now) && !dq.reservedUntil.After(now) && !dq.pausedUntil.After(now) {
			delete(q.domains, name)
		}
	}
}

// ---- delivery ----

func (q *Queue) process(it *Item) {
	path := q.statePath("active", entryName(it.ID, it.Attempts))
	data, err := readBody(path)
	if err != nil {
		q.finish(it, path, "bounced", &DeliveryError{Permanent: true, Msg: "queue entry unreadable: " + err.Error()})
		return
	}

	it.Attempts++
	// Deliveries are not cancelled on shutdown: each has its own timeouts.
	start := time.Now()
	err = q.deliver(context.Background(), it, data)
	q.recordDuration(it.Domain, time.Since(start))
	if err != nil && !isPermanent(err) && isThrottle(err) {
		q.pauseDomain(it.Domain, err)
	}
	switch {
	case err == nil:
		q.finish(it, path, "sent", nil)
	case isPermanent(err):
		q.finish(it, path, "bounced", err)
	case it.Attempts > q.cfg.MaxRetries:
		q.finish(it, path, "bounced", fmt.Errorf("giving up after %d attempts: %w", it.Attempts, err))
	default:
		q.retry(it, path, err)
	}
}

// recordDuration updates the domain's average delivery time.
func (q *Queue) recordDuration(domain string, d time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if dq := q.domains[domain]; dq != nil {
		if dq.avgDur == 0 {
			dq.avgDur = d
		} else {
			dq.avgDur = (dq.avgDur*4 + d) / 5
		}
	}
}

// pauseDomain stops new deliveries to a domain for ThrottlePause, after
// it signalled throttling (421) or none of its MX hosts could be reached.
func (q *Queue) pauseDomain(domain string, err error) {
	if q.cfg.ThrottlePause <= 0 {
		return
	}
	until := time.Now().Add(q.cfg.ThrottlePause)
	q.mu.Lock()
	dq := q.domains[domain]
	extended := dq != nil && until.After(dq.pausedUntil)
	if extended {
		first := !dq.pausedUntil.After(time.Now())
		dq.pausedUntil = until
		q.reschedule(dq)
		q.mu.Unlock()
		if first {
			log.Printf("queue: pausing %s until %s: %v", domain, until.Format(time.TimeOnly), err)
		}
		return
	}
	q.mu.Unlock()
}

func (q *Queue) retryDelay(attempts int) time.Duration {
	d := q.cfg.RetryDelay
	for i := 1; i < attempts && d < q.cfg.MaxRetryDelay; i++ {
		d *= 2
	}
	return min(d, q.cfg.MaxRetryDelay)
}

// retry moves the entry to the deferred bucket of its next attempt.
func (q *Queue) retry(it *Item, path string, err error) {
	at := time.Now().Add(q.retryDelay(it.Attempts))
	b := q.bucketFor(at)
	q.mu.Lock()
	q.buckets.add(b)
	q.mu.Unlock()

	if merr := q.moveToDeferred(path, b, entryName(it.ID, it.Attempts)); merr != nil {
		log.Printf("queue: deferring %s: %v (entry stays active until restart)", it.ID, merr)
	} else {
		q.mu.Lock()
		q.deferred++
		q.mu.Unlock()
	}
	q.dlog.write(it, "deferred", err)
	log.Printf("queue: deferred %s -> %s (attempt %d, retry at %s): %v",
		it.From, it.To, it.Attempts, time.UnixMilli(b).Format(time.TimeOnly), err)
	q.release(it)
}

// finish records the final outcome and removes the entry.
func (q *Queue) finish(it *Item, path, status string, err error) {
	q.dlog.write(it, status, err)
	if err != nil {
		log.Printf("queue: %s %s -> %s: %v", status, it.From, it.To, err)
	} else {
		log.Printf("queue: %s %s -> %s (attempt %d)", status, it.From, it.To, it.Attempts)
	}
	os.Remove(path)
	q.release(it)
}

// release frees the item's place in the active queue.
func (q *Queue) release(it *Item) {
	q.mu.Lock()
	if dq := q.domains[it.Domain]; dq != nil {
		dq.count--
		dq.inflight--
		q.reschedule(dq)
	}
	delete(q.inflight, it)
	q.active--
	q.mu.Unlock()
	notify(q.wake) // the domain may be below its connection limit again
	notify(q.loadWake)
}

// Stats returns the current queue sizes.
func (q *Queue) Stats() QueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return QueueStats{Incoming: q.incoming, Active: q.active, Deferred: q.deferred, Domains: len(q.domains)}
}

func (q *Queue) logStats() {
	s := q.Stats()
	if s.Incoming+s.Active+s.Deferred > 0 {
		log.Printf("queue: %d incoming, %d active, %d deferred, %d domains", s.Incoming, s.Active, s.Deferred, s.Domains)
	}
}

// Close stops group commit and releases the queue directory. Call it
// after Run has returned and no more Enqueue calls can happen.
func (q *Queue) Close() error {
	if q.commit != nil {
		q.commit.close()
	}
	err := q.dlog.close()
	q.lock.Close()
	return err
}

// ---- entry files ----

func entryName(id string, attempts int) string { return id + "." + strconv.Itoa(attempts) }

func parseName(name string) (id string, attempts int, err error) {
	i := strings.LastIndexByte(name, '.')
	if i <= 0 {
		return "", 0, fmt.Errorf("invalid entry name %q", name)
	}
	attempts, err = strconv.Atoi(name[i+1:])
	if err != nil || attempts < 0 {
		return "", 0, fmt.Errorf("invalid entry name %q", name)
	}
	return name[:i], attempts, nil
}

// hashDir maps an entry to one of the 256 hash buckets by its id.
func hashDir(name string) string {
	id, _, _ := strings.Cut(name, ".")
	h := fnv.New32a()
	h.Write([]byte(id))
	return hex2(int(h.Sum32() % hashBuckets))
}

func hex2(i int) string { return fmt.Sprintf("%02x", i) }

func readHeader(path string) (entryHeader, error) {
	var hdr entryHeader
	f, err := os.Open(path)
	if err != nil {
		return hdr, err
	}
	defer f.Close()
	line, err := bufio.NewReaderSize(f, 4096).ReadSlice('\n')
	if err != nil {
		return hdr, fmt.Errorf("reading header: %w", err)
	}
	return hdr, json.Unmarshal(line, &hdr)
}

func readBody(path string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	i := bytes.IndexByte(b, '\n')
	if i < 0 {
		return nil, errors.New("missing header")
	}
	return b[i+1:], nil
}

// listEntries returns the entry names in dir, skipping temporary files.
func listEntries(dir string) []string {
	entries, _ := os.ReadDir(dir)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".") && !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names
}

// ---- helpers ----

func notify(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func isPermanent(err error) bool {
	var de *DeliveryError
	return errors.As(err, &de) && de.Permanent
}

func isThrottle(err error) bool {
	var de *DeliveryError
	return errors.As(err, &de) && de.Throttle
}

func domainOf(addr string) string {
	return strings.ToLower(addr[strings.LastIndexByte(addr, '@')+1:])
}

func newID() string {
	var b [8]byte
	rand.Read(b[:])
	return time.Now().UTC().Format("20060102T150405") + "-" + hex.EncodeToString(b[:])
}

// domainHeap orders domains by when they may send next (rate limit and
// pause); ties go to the domain served least recently. It only holds
// domains that have items and a free connection.
type domainHeap []*domainQueue

func (h domainHeap) Len() int { return len(h) }
func (h domainHeap) Less(i, j int) bool {
	a, b := h[i].readyAt(), h[j].readyAt()
	if !a.Equal(b) {
		return a.Before(b)
	}
	return h[i].seq < h[j].seq
}
func (h domainHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *domainHeap) Push(x any) {
	dq := x.(*domainQueue)
	dq.index = len(*h)
	*h = append(*h, dq)
}
func (h *domainHeap) Pop() any {
	old := *h
	dq := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	dq.index = -1
	return dq
}

// bucketSet tracks deferred buckets with fast access to the earliest.
type bucketSet struct {
	set map[int64]bool
	h   int64Heap
}

func (s *bucketSet) add(b int64) {
	if !s.set[b] {
		s.set[b] = true
		heap.Push(&s.h, b)
	}
}

func (s *bucketSet) min() (int64, bool) {
	if len(s.h) == 0 {
		return 0, false
	}
	return s.h[0], true
}

func (s *bucketSet) remove(b int64) {
	if !s.set[b] {
		return
	}
	delete(s.set, b)
	for i, v := range s.h {
		if v == b {
			heap.Remove(&s.h, i)
			return
		}
	}
}

type int64Heap []int64

func (h int64Heap) Len() int           { return len(h) }
func (h int64Heap) Less(i, j int) bool { return h[i] < h[j] }
func (h int64Heap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *int64Heap) Push(x any)        { *h = append(*h, x.(int64)) }
func (h *int64Heap) Pop() any {
	old := *h
	v := old[len(old)-1]
	*h = old[:len(old)-1]
	return v
}

// ---- delivery log (JSON lines) ----

type deliveryLog struct {
	mu sync.Mutex
	f  *os.File
}

func openDeliveryLog(path string) (*deliveryLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &deliveryLog{f: f}, nil
}

func (l *deliveryLog) write(it *Item, status string, err error) {
	entry := struct {
		Time     time.Time `json:"time"`
		Status   string    `json:"status"`
		ID       string    `json:"id"`
		From     string    `json:"from"`
		To       string    `json:"to"`
		Attempts int       `json:"attempts"`
		Code     int       `json:"code,omitempty"`
		MX       string    `json:"mx,omitempty"`
		Error    string    `json:"error,omitempty"`
	}{Time: time.Now(), Status: status, ID: it.ID, From: it.From, To: it.To, Attempts: it.Attempts}
	if err != nil {
		entry.Error = err.Error()
		var de *DeliveryError
		if errors.As(err, &de) {
			entry.Code, entry.MX = de.Code, de.MX
		}
	}
	b, _ := json.Marshal(entry)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.f.Write(append(b, '\n'))
}

func (l *deliveryLog) close() error { return l.f.Close() }
