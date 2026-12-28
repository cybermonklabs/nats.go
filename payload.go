// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Added in github.com/cybermonklabs/nats.go, a fork of
// github.com/nats-io/nats.go. NOTICE lists the files that the fork changes.

package nats

import (
	"context"
	"sync"
)

// connMutex hands queued context reads and status-listener registrations the
// writer's committed state before releasing the write lock. readMu may nest
// under that lock; a reader holding readMu may only try the connection lock
// without blocking, never wait for it.
type connMutex struct {
	sync.RWMutex
	readMu sync.Mutex
	head   *connRead
	tail   *connRead
}

type connRead struct {
	prev, next *connRead
	ready      chan struct{}
	serve      func()
}

type connSnapshot struct {
	maxPayload int64
	status     Status
}

func (mu *connMutex) Unlock() {
	mu.readMu.Lock()
	for r := mu.head; r != nil; r = r.next {
		r.serve()
		close(r.ready)
	}
	mu.head, mu.tail = nil, nil
	// Registration must see either a writer that will serve it or a mutex
	// already available for reading.
	mu.RWMutex.Unlock()
	mu.readMu.Unlock()
}

func (mu *connMutex) enqueueLocked(r *connRead) *connRead {
	r.prev = mu.tail
	if mu.tail == nil {
		mu.head = r
	} else {
		mu.tail.next = r
	}
	mu.tail = r
	return r
}

// withLock runs serve once under the connection lock and returns nil, or
// returns ctx's error, and then serve has not run and never will. serve runs
// either on the caller's goroutine, which then holds the read lock and readMu,
// or inside a writer's Unlock, which holds the write lock and readMu. When
// TryRLock fails under readMu, the caller queues its entry for the next
// writer's Unlock, and ctx wins only when the caller unlinks the entry before
// that writer reaches it. serve may wait only for locks ordered after readMu,
// such as statMu, never for the connection lock or readMu.
func (mu *connMutex) withLock(ctx context.Context, serve func()) error {
	mu.readMu.Lock()
	// The writer may have left between a caller's first try, if any, and
	// readMu acquisition.
	if mu.TryRLock() {
		serve()
		mu.RUnlock()
		mu.readMu.Unlock()
		return nil
	}
	r := mu.enqueueLocked(&connRead{ready: make(chan struct{}), serve: serve})
	mu.readMu.Unlock()
	return mu.await(ctx, r)
}

func (mu *connMutex) await(ctx context.Context, r *connRead) error {
	select {
	case <-r.ready:
		return nil
	case <-ctx.Done():
		mu.readMu.Lock()
		// Unlock has already detached a served entry from the queue, and its
		// stale links must not be written back.
		select {
		case <-r.ready:
			mu.readMu.Unlock()
			return nil
		default:
		}
		if r.prev == nil {
			mu.head = r.next
		} else {
			r.prev.next = r.next
		}
		if r.next == nil {
			mu.tail = r.prev
		} else {
			r.next.prev = r.prev
		}
		mu.readMu.Unlock()
		return ctx.Err()
	}
}

// MaxPayloadWithContext returns the server's current message payload size
// limit, or the context error if the connection lock stays unavailable until
// the context ends. A nil context returns ErrInvalidContext. A limit that a
// writer handed over before the call gave up is returned without an error.
func (nc *Conn) MaxPayloadWithContext(ctx context.Context) (int64, error) {
	s, err := nc.readWithContext(ctx)
	return s.maxPayload, err
}

// StatusWithContext returns the current state of the connection, or the
// context error if the connection lock stays unavailable until the context
// ends. A nil context returns ErrInvalidContext. A state that a writer handed
// over before the call gave up is returned without an error.
func (nc *Conn) StatusWithContext(ctx context.Context) (Status, error) {
	s, err := nc.readWithContext(ctx)
	return s.status, err
}

// StatusChangedWithContext registers a channel for the given connection status
// changes, or returns the context error if the connection lock stays
// unavailable until the context ends. If no statuses are provided, defaults
// are used: CONNECTED, RECONNECTING, DISCONNECTED, CLOSED. A nil context
// returns ErrInvalidContext. A listener that a releasing writer registered
// before the call gave up is returned without an error. As with StatusChanged,
// the channel buffers up to 10 events; further events are dropped while it is
// full. It stays registered, and is not closed when the connection closes,
// until it is removed with RemoveStatusListener.
func (nc *Conn) StatusChangedWithContext(ctx context.Context, statuses ...Status) (chan Status, error) {
	if ctx == nil {
		return nil, ErrInvalidContext
	}
	if nc == nil {
		return nil, ErrInvalidConnection
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	statuses, ch := newStatusListener(statuses)
	if err := nc.mu.withLock(ctx, func() { nc.registerStatusListeners(statuses, ch) }); err != nil {
		return nil, err
	}
	return ch, nil
}

func (nc *Conn) readWithContext(ctx context.Context) (connSnapshot, error) {
	if ctx == nil {
		return connSnapshot{}, ErrInvalidContext
	}
	if nc == nil {
		return connSnapshot{}, ErrInvalidConnection
	}
	if err := ctx.Err(); err != nil {
		return connSnapshot{}, err
	}
	if nc.mu.TryRLock() {
		s := nc.snapshotLocked()
		nc.mu.RUnlock()
		return s, nil
	}
	var s connSnapshot
	if err := nc.mu.withLock(ctx, func() { s = nc.snapshotLocked() }); err != nil {
		return connSnapshot{}, err
	}
	return s, nil
}

func (nc *Conn) snapshotLocked() connSnapshot {
	return connSnapshot{maxPayload: nc.info.MaxPayload, status: nc.status}
}
