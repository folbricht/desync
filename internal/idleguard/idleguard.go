// Package idleguard cancels transfers that stop making progress.
package idleguard

import (
	"io"
	"sync/atomic"
	"time"
)

// Guard calls cancel once nothing has moved for the timeout. Progress is an
// atomic store rather than a timer reset, keeping reads cheap; the timer re-arms
// for the remainder when it fires on a transfer that did move.
type Guard struct {
	timeout time.Duration
	cancel  func()
	last    atomic.Int64
	timer   *time.Timer
}

// New starts a guard that calls cancel after timeout without progress.
func New(timeout time.Duration, cancel func()) *Guard {
	g := &Guard{timeout: timeout, cancel: cancel}
	g.Progress()
	g.timer = time.AfterFunc(timeout, g.check)
	return g
}

// Progress records that the transfer moved.
func (g *Guard) Progress() { g.last.Store(time.Now().UnixNano()) }

func (g *Guard) check() {
	if idle := time.Since(time.Unix(0, g.last.Load())); idle < g.timeout {
		g.timer.Reset(g.timeout - idle)
		return
	}
	g.cancel()
}

// Stop stops the guard without calling cancel.
func (g *Guard) Stop() { g.timer.Stop() }

// Reader reports every read that returns data to its guard. If Cancel is set,
// closing the reader stops the guard and calls it.
type Reader struct {
	io.ReadCloser
	Guard  *Guard
	Cancel func()
}

func (r *Reader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.Guard.Progress()
	}
	return n, err
}

func (r *Reader) Close() error {
	if r.Cancel != nil {
		r.Guard.Stop()
		defer r.Cancel()
	}
	return r.ReadCloser.Close()
}
