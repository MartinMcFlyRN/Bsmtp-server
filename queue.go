package main

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// QueueConfig controls rate limits and retries.
type QueueConfig struct {
	Dir           string
	GlobalPerHour int            // total sends per hour, 0 = unlimited
	DomainPerHour int            // default sends per hour per destination domain, 0 = unlimited
	DomainRates   map[string]int // per-domain overrides of DomainPerHour
	MaxRetries    int            // retries after the first attempt on temporary (4xx) failures
	RetryDelay    time.Duration  // delay before the first retry; doubles at each retry
	MaxRetryDelay time.Duration  // cap for the retry delay
	Workers       int            // concurrent deliveries
}

// Item is one (message, recipient) pair waiting for delivery.
type Item struct {
	ID          string    `json:"id"`
	MsgID       string    `json:"msg_id"`
	From        string    `json:"from"`
	To          string    `json:"to"`
	Domain      string    `json:"domain"`
	Attempts    int       `json:"attempts"`
	NextAttempt time.Time `json:"next_attempt"`
	LastError   string    `json:"last_error,omitempty"`
	Created     time.Time `json:"created"`

	index int // position in the domain heap
}

// DeliverFunc delivers one item. A *DeliveryError with Permanent set
// stops retries; any other error is treated as temporary.
type DeliverFunc func(ctx context.Context, it *Item, data []byte) error

type domainQueue struct {
	items itemHeap
	lim   *limiter
}

// Queue is a persistent, rate-limited outbound queue.
type Queue struct {
	cfg     QueueConfig
	deliver DeliverFunc

	mu      sync.Mutex
	domains map[string]*domainQueue
	global  *limiter
	refs    map[string]int // msgID -> pending items
	pending int
	active  int

	wake chan struct{}
	wg   sync.WaitGroup
	dlog *deliveryLog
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
	for _, d := range []string{"msgs", "items"} {
		if err := os.MkdirAll(filepath.Join(cfg.Dir, d), 0o755); err != nil {
			return nil, err
		}
	}
	dlog, err := openDeliveryLog(filepath.Join(cfg.Dir, "delivery.log"))
	if err != nil {
		return nil, err
	}
	q := &Queue{
		cfg:     cfg,
		deliver: deliver,
		domains: make(map[string]*domainQueue),
		global:  newLimiter(cfg.GlobalPerHour),
		refs:    make(map[string]int),
		wake:    make(chan struct{}, 1),
		dlog:    dlog,
	}
	if err := q.load(); err != nil {
		return nil, err
	}
	return q, nil
}

func (q *Queue) msgPath(id string) string  { return filepath.Join(q.cfg.Dir, "msgs", id+".eml") }
func (q *Queue) itemPath(id string) string { return filepath.Join(q.cfg.Dir, "items", id+".json") }

// load restores pending items from disk and removes orphaned messages.
func (q *Queue) load() error {
	files, err := filepath.Glob(filepath.Join(q.cfg.Dir, "items", "*.json"))
	if err != nil {
		return err
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		it := &Item{}
		if err := json.Unmarshal(b, it); err != nil {
			log.Printf("queue: skipping corrupt item %s: %v", f, err)
			continue
		}
		q.refs[it.MsgID]++
		q.push(it)
	}
	msgs, _ := filepath.Glob(filepath.Join(q.cfg.Dir, "msgs", "*.eml"))
	for _, m := range msgs {
		id := strings.TrimSuffix(filepath.Base(m), ".eml")
		if q.refs[id] == 0 {
			os.Remove(m)
		}
	}
	if q.pending > 0 {
		log.Printf("queue: restored %d pending items", q.pending)
	}
	return nil
}

// Enqueue stores a message and schedules one item per recipient.
func (q *Queue) Enqueue(from string, to []string, data []byte) error {
	msgID := newID()
	if err := writeFileAtomic(q.msgPath(msgID), data); err != nil {
		return err
	}
	now := time.Now()
	items := make([]*Item, 0, len(to))
	for _, rcpt := range to {
		it := &Item{
			ID:          newID(),
			MsgID:       msgID,
			From:        from,
			To:          rcpt,
			Domain:      domainOf(rcpt),
			NextAttempt: now,
			Created:     now,
		}
		if err := q.saveItem(it); err != nil {
			for _, done := range items {
				os.Remove(q.itemPath(done.ID))
			}
			os.Remove(q.msgPath(msgID))
			return err
		}
		items = append(items, it)
	}

	q.mu.Lock()
	q.refs[msgID] += len(items)
	for _, it := range items {
		q.push(it)
	}
	q.mu.Unlock()
	q.signal()
	return nil
}

// push adds an item to its domain heap. Caller must hold q.mu.
func (q *Queue) push(it *Item) {
	dq := q.domains[it.Domain]
	if dq == nil {
		rate, ok := q.cfg.DomainRates[it.Domain]
		if !ok {
			rate = q.cfg.DomainPerHour
		}
		dq = &domainQueue{lim: newLimiter(rate)}
		q.domains[it.Domain] = dq
	}
	heap.Push(&dq.items, it)
	q.pending++
}

func (q *Queue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// next returns an item ready to send now, or how long to wait
// (negative = nothing scheduled, wait for a signal).
func (q *Queue) next(now time.Time) (*Item, time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if !q.global.ready(now) {
		return nil, q.global.next.Sub(now)
	}
	var earliest time.Time
	for name, dq := range q.domains { // map order is random: fair across domains
		if dq.items.Len() == 0 {
			// keep the limiter state until its slot expires, so a domain
			// that empties and refills cannot exceed its rate
			if dq.lim.ready(now) {
				delete(q.domains, name)
			}
			continue
		}
		t := dq.items[0].NextAttempt
		if dq.lim.next.After(t) {
			t = dq.lim.next
		}
		if !t.After(now) {
			it := heap.Pop(&dq.items).(*Item)
			dq.lim.take(now)
			q.global.take(now)
			q.pending--
			q.active++
			return it, 0
		}
		if earliest.IsZero() || t.Before(earliest) {
			earliest = t
		}
	}
	if earliest.IsZero() {
		return nil, -1
	}
	return nil, earliest.Sub(now)
}

// Run dispatches deliveries until ctx is cancelled, then waits for
// in-flight deliveries to finish.
func (q *Queue) Run(ctx context.Context) {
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

func (q *Queue) logStats() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pending+q.active > 0 {
		log.Printf("queue: %d pending, %d in flight, %d domains", q.pending, q.active, len(q.domains))
	}
}

func (q *Queue) process(it *Item) {
	defer func() {
		q.mu.Lock()
		q.active--
		q.mu.Unlock()
	}()

	data, err := os.ReadFile(q.msgPath(it.MsgID))
	if err != nil {
		q.finish(it, "bounced", &DeliveryError{Permanent: true, Msg: "message data missing: " + err.Error()})
		return
	}

	it.Attempts++
	// Deliveries are not cancelled on shutdown: each has its own timeouts.
	err = q.deliver(context.Background(), it, data)
	switch {
	case err == nil:
		q.finish(it, "sent", nil)
	case isPermanent(err):
		q.finish(it, "bounced", err)
	case it.Attempts > q.cfg.MaxRetries:
		q.finish(it, "bounced", fmt.Errorf("giving up after %d attempts: %w", it.Attempts, err))
	default:
		it.LastError = err.Error()
		it.NextAttempt = time.Now().Add(q.retryDelay(it.Attempts))
		if serr := q.saveItem(it); serr != nil {
			log.Printf("queue: saving item %s: %v", it.ID, serr)
		}
		q.dlog.write(it, "deferred", err)
		log.Printf("queue: deferred %s -> %s (attempt %d, retry at %s): %v",
			it.From, it.To, it.Attempts, it.NextAttempt.Format(time.TimeOnly), err)
		q.mu.Lock()
		q.push(it)
		q.mu.Unlock()
		q.signal()
	}
}

func (q *Queue) retryDelay(attempts int) time.Duration {
	d := q.cfg.RetryDelay
	for i := 1; i < attempts && d < q.cfg.MaxRetryDelay; i++ {
		d *= 2
	}
	return min(d, q.cfg.MaxRetryDelay)
}

// finish records the final outcome and removes the item from disk.
func (q *Queue) finish(it *Item, status string, err error) {
	q.dlog.write(it, status, err)
	if err != nil {
		log.Printf("queue: %s %s -> %s: %v", status, it.From, it.To, err)
	} else {
		log.Printf("queue: %s %s -> %s (attempt %d)", status, it.From, it.To, it.Attempts)
	}
	os.Remove(q.itemPath(it.ID))

	q.mu.Lock()
	q.refs[it.MsgID]--
	last := q.refs[it.MsgID] <= 0
	if last {
		delete(q.refs, it.MsgID)
	}
	q.mu.Unlock()
	if last {
		os.Remove(q.msgPath(it.MsgID))
	}
}

func (q *Queue) saveItem(it *Item) error {
	b, err := json.Marshal(it)
	if err != nil {
		return err
	}
	return writeFileAtomic(q.itemPath(it.ID), b)
}

func (q *Queue) Close() error { return q.dlog.close() }

// ---- helpers ----

func isPermanent(err error) bool {
	var de *DeliveryError
	return errors.As(err, &de) && de.Permanent
}

func domainOf(addr string) string {
	return strings.ToLower(addr[strings.LastIndexByte(addr, '@')+1:])
}

func newID() string {
	var b [8]byte
	rand.Read(b[:])
	return time.Now().UTC().Format("20060102T150405") + "-" + hex.EncodeToString(b[:])
}

func writeFileAtomic(path string, data []byte) error {
	tmp := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// itemHeap orders items by NextAttempt.
type itemHeap []*Item

func (h itemHeap) Len() int { return len(h) }
func (h itemHeap) Less(i, j int) bool {
	if h[i].NextAttempt.Equal(h[j].NextAttempt) {
		return h[i].Created.Before(h[j].Created)
	}
	return h[i].NextAttempt.Before(h[j].NextAttempt)
}
func (h itemHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *itemHeap) Push(x any)   { it := x.(*Item); it.index = len(*h); *h = append(*h, it) }
func (h *itemHeap) Pop() any {
	old := *h
	it := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return it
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
