package main

import (
	"os"
	"path/filepath"
	"sync/atomic"
)

// Group commit: entries written by concurrent SMTP sessions are made
// durable together. Each batch costs two disk barriers (file data, then
// the directory entries created by rename) instead of two per entry.

const maxBatchFiles = 2048

// pendingFile is an entry written under a temporary name, still open.
type pendingFile struct {
	f     *os.File
	tmp   string
	final string
}

type commitReq struct {
	files []*pendingFile
	err   error
	done  chan struct{}
}

type committer struct {
	reqs    chan *commitReq
	exited  chan struct{}
	batches atomic.Int64 // number of disk barriers pairs, for tests and stats
}

func newCommitter() *committer {
	c := &committer{reqs: make(chan *commitReq, 256), exited: make(chan struct{})}
	go c.run()
	return c
}

// commit makes files durable under their final names. On error none of
// the request's temporary files remain.
func (c *committer) commit(files []*pendingFile) error {
	r := &commitReq{files: files, done: make(chan struct{})}
	c.reqs <- r
	<-r.done
	return r.err
}

func (c *committer) close() {
	close(c.reqs)
	<-c.exited
}

func (c *committer) run() {
	defer close(c.exited)
	for r := range c.reqs {
		// Whatever queued up while the previous batch was syncing joins
		// this one: the busier the server, the bigger the batches.
		batch := []*commitReq{r}
		n := len(r.files)
	gather:
		for n < maxBatchFiles {
			select {
			case more, ok := <-c.reqs:
				if !ok {
					break gather
				}
				batch = append(batch, more)
				n += len(more.files)
			default:
				break gather
			}
		}
		c.commitBatch(batch)
		c.batches.Add(1)
		for _, r := range batch {
			close(r.done)
		}
	}
}

func (c *committer) commitBatch(batch []*commitReq) {
	var all []*os.File
	for _, r := range batch {
		for _, p := range r.files {
			all = append(all, p.f)
		}
	}

	// 1. file contents on stable storage
	err := syncData(all)
	for _, f := range all {
		f.Close()
	}
	if err != nil {
		for _, r := range batch {
			r.err = err
			removeTmp(r.files)
		}
		return
	}

	// 2. publish under final names
	dirs := make(map[string]bool)
	for _, r := range batch {
		for i, p := range r.files {
			if err := os.Rename(p.tmp, p.final); err != nil {
				r.err = err
				removeTmp(r.files[i:])
				break
			}
			dirs[filepath.Dir(p.final)] = true
		}
	}

	// 3. directory entries on stable storage
	list := make([]string, 0, len(dirs))
	for d := range dirs {
		list = append(list, d)
	}
	if err := syncDirs(list); err != nil {
		for _, r := range batch {
			if r.err == nil {
				r.err = err
			}
		}
	}
}

func removeTmp(files []*pendingFile) {
	for _, p := range files {
		os.Remove(p.tmp)
	}
}
