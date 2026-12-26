// Copyright 2010 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package deadline

import (
	"sync"
	"time"
)

// PipeDeadline is an abstraction for handling timeouts.
type PipeDeadline struct {
	mu     sync.Mutex // Guards timer and cancel
	timer  *time.Timer
	cancel chan struct{} // Must be non-nil
}

func MakePipeDeadline() PipeDeadline {
	return PipeDeadline{cancel: make(chan struct{})}
}

// Set sets the point in time when the deadline will time out.
// A timeout event is signaled by closing the channel returned by waiter.
// Once a timeout has occurred, the deadline can be refreshed by specifying a
// t value in the future.
//
// A zero value for t prevents timeout.
func (d *PipeDeadline) Set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.timer != nil && !d.timer.Stop() {
		<-d.cancel // Wait for the timer callback to finish and close cancel
	}
	d.timer = nil

	// Time is zero, then there is no deadline.
	closed := isClosedChan(d.cancel)
	if t.IsZero() {
		if closed {
			d.cancel = make(chan struct{})
		}
		return
	}

	// Time in the future, setup a timer to cancel in the future.
	if dur := time.Until(t); dur > 0 {
		if closed {
			d.cancel = make(chan struct{})
		}
		d.timer = time.AfterFunc(dur, func() {
			close(d.cancel)
		})
		return
	}

	// Time in the past, so close immediately.
	if !closed {
		close(d.cancel)
	}
}

// Wait returns a channel that is closed when the deadline is exceeded.
func (d *PipeDeadline) Wait() chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cancel
}

func isClosedChan(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func makeFilledChan() chan struct{} {
	ch := make(chan struct{}, 1)
	ch <- struct{}{}
	return ch
}

// Register direct reads under the same lock as deadline changes. Otherwise
// a deadline can be set after the read chose the direct path but before it
// advertised itself, leaving the underlying read without a deadline.
type readDeadline struct {
	mu          sync.Mutex
	timer       PipeDeadline
	timed       bool
	directReads int
	native      bool
}

func (d *readDeadline) beginRead() (pipe bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timed {
		return true
	}
	d.directReads++
	return false
}

func (d *readDeadline) endRead() {
	d.mu.Lock()
	d.directReads--
	d.mu.Unlock()
}

func (d *readDeadline) set(t time.Time) (native bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.native || d.directReads > 0 {
		d.native = true
		return true
	}
	d.timed = !t.IsZero()
	d.timer.Set(t)
	return false
}

func (d *readDeadline) replaceable() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.timed
}
