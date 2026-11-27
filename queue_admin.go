package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Admin operations on the queue. In a running server they execute on the
// loader goroutine, the only one that moves entries out of incoming/ and
// deferred/, so they never race with it. The `bsmtp queue` command
// reaches them through a Unix socket, or opens the queue directly when no
// server is running.

// QueueFilter selects entries. Empty fields match everything; matching is
// case-insensitive.
type QueueFilter struct {
	From   string `json:"from,omitempty"`
	To     string `json:"to,omitempty"`
	Domain string `json:"domain,omitempty"`
}

func (f QueueFilter) empty() bool { return f.From == "" && f.To == "" && f.Domain == "" }

func (f QueueFilter) match(from, to string) bool {
	return (f.From == "" || strings.EqualFold(f.From, from)) &&
		(f.To == "" || strings.EqualFold(f.To, to)) &&
		(f.Domain == "" || strings.EqualFold(f.Domain, domainOf(to)))
}

// AdminStats is the result of a stats command.
type AdminStats struct {
	Incoming int            `json:"incoming"`
	Active   int            `json:"active"`
	InFlight int            `json:"in_flight"`
	Deferred int            `json:"deferred"`
	Corrupt  int            `json:"corrupt"`
	Paused   []PausedDomain `json:"paused,omitempty"`
	Domains  []DomainStats  `json:"domains,omitempty"`
}

type PausedDomain struct {
	Domain string    `json:"domain"`
	Until  time.Time `json:"until"`
}

type DomainStats struct {
	Domain   string `json:"domain"`
	Incoming int    `json:"incoming"`
	Active   int    `json:"active"`
	Deferred int    `json:"deferred"`
}

func (d DomainStats) Total() int { return d.Incoming + d.Active + d.Deferred }

// inLoader runs fn on the loader goroutine if it is running, else directly.
func (q *Queue) inLoader(fn func()) {
	if q.loaderRunning.Load() {
		done := make(chan struct{})
		select {
		case q.adminCh <- func() { fn(); close(done) }:
			<-done
			return
		case <-q.loaderExit:
		}
	}
	fn()
}

// resetLoaderCache drops directory listings the admin operation may have
// made stale. Must run on the loader goroutine (or with no loader).
func (q *Queue) resetLoaderCache() {
	q.inNames = nil
	q.defNames = nil
	q.defDir = 0
}

// AdminStats counts entries per state and, if byDomain, per domain.
// Per-domain counts read every entry header on disk: slow on huge queues.
func (q *Queue) AdminStats(byDomain bool) AdminStats {
	q.mu.Lock()
	st := AdminStats{Incoming: q.incoming, Active: q.active, InFlight: len(q.inflight), Deferred: q.deferred}
	now := time.Now()
	for name, dq := range q.domains {
		if dq.pausedUntil.After(now) {
			st.Paused = append(st.Paused, PausedDomain{Domain: name, Until: dq.pausedUntil})
		}
	}
	sort.Slice(st.Paused, func(i, j int) bool { return st.Paused[i].Domain < st.Paused[j].Domain })
	var active map[string]int
	if byDomain {
		active = make(map[string]int)
		for name, dq := range q.domains {
			if dq.count > 0 {
				active[name] = dq.count
			}
		}
	}
	q.mu.Unlock()
	st.Corrupt = len(listEntries(filepath.Join(q.cfg.Dir, "corrupt")))
	if !byDomain {
		return st
	}

	doms := make(map[string]*DomainStats)
	get := func(d string) *DomainStats {
		if doms[d] == nil {
			doms[d] = &DomainStats{Domain: d}
		}
		return doms[d]
	}
	for d, n := range active {
		get(d).Active = n
	}
	q.walkIncoming(func(path string) bool {
		if hdr, err := readHeader(path); err == nil {
			get(domainOf(hdr.To)).Incoming++
		}
		return true
	})
	q.walkDeferred(func(int64) bool { return true }, func(path string) bool {
		if hdr, err := readHeader(path); err == nil {
			get(domainOf(hdr.To)).Deferred++
		}
		return true
	})
	for _, d := range doms {
		st.Domains = append(st.Domains, *d)
	}
	sort.Slice(st.Domains, func(i, j int) bool {
		a, b := st.Domains[i], st.Domains[j]
		if a.Total() != b.Total() {
			return a.Total() > b.Total()
		}
		return a.Domain < b.Domain
	})
	return st
}

// Flush makes matching deferred entries due now and resumes paused
// domains. Rate limits still apply: entries parked for a rate-limited
// domain are parked again in order.
func (q *Queue) Flush(f QueueFilter) (int, error) {
	moved := 0
	var err error
	q.inLoader(func() {
		target := time.Now().UnixMilli()
		dst := q.deferredDir(target)
		if err = os.MkdirAll(dst, 0o755); err != nil {
			return
		}
		q.mu.Lock()
		q.buckets.add(target)
		for name, dq := range q.domains {
			if f.Domain == "" || strings.EqualFold(f.Domain, name) {
				dq.reservedUntil = time.Time{} // re-park from the front
				dq.pausedUntil = time.Time{}   // and resume a paused domain
				q.reschedule(dq)
			}
		}
		q.mu.Unlock()

		future := func(b int64) bool { return b > target }
		q.walkDeferred(future, func(path string) bool {
			if !f.empty() {
				hdr, err := readHeader(path)
				if err != nil || !f.match(hdr.From, hdr.To) {
					return true
				}
			}
			if os.Rename(path, filepath.Join(dst, filepath.Base(path))) == nil {
				moved++
			}
			return true
		})
		q.resetLoaderCache()
	})
	notify(q.loadWake)
	return moved, err
}

// Remove deletes matching entries from incoming, deferred and the active
// queue. Entries being delivered at this moment are not touched; their
// number is returned as inFlight.
func (q *Queue) Remove(f QueueFilter) (removed, inFlight int) {
	q.inLoader(func() {
		// active queue: not yet handed to a worker
		var gone []*Item
		q.mu.Lock()
		for _, dq := range q.domains {
			kept := dq.items[:0]
			for _, it := range dq.items {
				if f.match(it.From, it.To) {
					gone = append(gone, it)
				} else {
					kept = append(kept, it)
				}
			}
			n := len(dq.items) - len(kept)
			clear(dq.items[len(kept):])
			dq.items = kept
			dq.count -= n
			q.active -= n
			q.reschedule(dq)
		}
		for it := range q.inflight {
			if f.match(it.From, it.To) {
				inFlight++
			}
		}
		q.mu.Unlock()
		for _, it := range gone {
			os.Remove(q.statePath("active", entryName(it.ID, it.Attempts)))
			q.dlog.write(it, "removed", nil)
		}
		removed += len(gone)

		removeFile := func(path string, fromDeferred bool) {
			hdr, err := readHeader(path)
			if err != nil || !f.match(hdr.From, hdr.To) {
				return
			}
			if os.Remove(path) != nil {
				return
			}
			id, attempts, _ := parseName(filepath.Base(path))
			q.dlog.write(&Item{ID: id, From: hdr.From, To: hdr.To, Attempts: attempts}, "removed", nil)
			q.mu.Lock()
			q.dropSource(fromDeferred)
			q.mu.Unlock()
			removed++
		}
		q.walkIncoming(func(path string) bool { removeFile(path, false); return true })
		q.walkDeferred(func(int64) bool { return true }, func(path string) bool { removeFile(path, true); return true })
		q.resetLoaderCache()
	})
	notify(q.loadWake)
	return removed, inFlight
}

func (q *Queue) walkIncoming(fn func(path string) bool) {
	for i := 0; i < hashBuckets; i++ {
		dir := filepath.Join(q.cfg.Dir, "incoming", hex2(i))
		for _, name := range listEntries(dir) {
			if !fn(filepath.Join(dir, name)) {
				return
			}
		}
	}
}

func (q *Queue) walkDeferred(bucketOK func(int64) bool, fn func(path string) bool) {
	entries, _ := os.ReadDir(filepath.Join(q.cfg.Dir, "deferred"))
	for _, e := range entries {
		b, err := strconv.ParseInt(e.Name(), 10, 64)
		if err != nil || !e.IsDir() || !bucketOK(b) {
			continue
		}
		dir := q.deferredDir(b)
		for _, name := range listEntries(dir) {
			if !fn(filepath.Join(dir, name)) {
				return
			}
		}
	}
}

// ---- control socket ----

type adminRequest struct {
	Cmd      string      `json:"cmd"` // stats, flush, remove
	Filter   QueueFilter `json:"filter"`
	ByDomain bool        `json:"by_domain,omitempty"`
}

type adminResponse struct {
	Stats    *AdminStats `json:"stats,omitempty"`
	Count    int         `json:"count"`
	InFlight int         `json:"in_flight"`
	Error    string      `json:"error,omitempty"`
}

// Admin executes one admin request.
func (q *Queue) Admin(req adminRequest) adminResponse {
	switch req.Cmd {
	case "stats":
		st := q.AdminStats(req.ByDomain)
		return adminResponse{Stats: &st}
	case "flush":
		n, err := q.Flush(req.Filter)
		if err != nil {
			return adminResponse{Error: err.Error()}
		}
		return adminResponse{Count: n}
	case "remove":
		n, inflight := q.Remove(req.Filter)
		return adminResponse{Count: n, InFlight: inflight}
	}
	return adminResponse{Error: fmt.Sprintf("unknown command %q", req.Cmd)}
}

func controlSocketPath(queueDir string) string { return filepath.Join(queueDir, "control.sock") }

// ServeControl accepts admin requests on queue/control.sock until ctx is
// cancelled. The socket is readable and writable by its owner only.
func (q *Queue) ServeControl(ctx context.Context) error {
	path := controlSocketPath(q.cfg.Dir)
	os.Remove(path) // stale socket: we hold the queue lock, so it's ours
	ln, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer os.Remove(path)
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return err
	}
	go func() { <-ctx.Done(); ln.Close() }()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go q.handleControl(c)
	}
}

func (q *Queue) handleControl(c net.Conn) {
	defer c.Close()
	c.SetDeadline(time.Now().Add(30 * time.Minute))
	var req adminRequest
	resp := adminResponse{}
	if err := json.NewDecoder(c).Decode(&req); err != nil {
		resp.Error = "bad request: " + err.Error()
	} else {
		resp = q.Admin(req)
	}
	json.NewEncoder(c).Encode(resp)
}

// sendAdmin runs req against the queue in dir: through the running
// server's control socket if the queue is locked, else directly.
func sendAdmin(cfg QueueConfig, req adminRequest) (adminResponse, bool, error) {
	q, err := NewQueue(cfg, nil)
	if err == nil {
		defer q.Close()
		return q.Admin(req), false, nil
	}
	if !errors.Is(err, errQueueLocked) {
		return adminResponse{}, false, err
	}
	c, err := net.Dial("unix", controlSocketPath(cfg.Dir))
	if err != nil {
		return adminResponse{}, true, fmt.Errorf("server is running but its control socket is unreachable: %w", err)
	}
	defer c.Close()
	if err := json.NewEncoder(c).Encode(req); err != nil {
		return adminResponse{}, true, err
	}
	var resp adminResponse
	if err := json.NewDecoder(c).Decode(&resp); err != nil {
		return adminResponse{}, true, err
	}
	return resp, true, nil
}
