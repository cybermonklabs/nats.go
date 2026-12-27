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

package nats

import (
	"context"
	"sync"
)

type connMutex struct {
	sync.RWMutex
	readMu sync.Mutex
	head   *connRead
	tail   *connRead
}

type connRead struct {
	prev, next *connRead
	nc         *Conn
	ready      chan struct{}
	snapshot   connSnapshot
}

type connSnapshot struct {
	maxPayload int64
	status     Status
}

func (mu *connMutex) Unlock() {
	mu.readMu.Lock()
	for r := mu.head; r != nil; r = r.next {
		r.snapshot = r.nc.snapshotLocked()
		close(r.ready)
	}
	mu.head, mu.tail = nil, nil
	// Registration must see either a writer that will serve it or a mutex
	// already available for reading.
	mu.RWMutex.Unlock()
	mu.readMu.Unlock()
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
	return nc.waitForSnapshot(ctx)
}

func (nc *Conn) snapshotLocked() connSnapshot {
	return connSnapshot{maxPayload: nc.info.MaxPayload, status: nc.status}
}

func (nc *Conn) waitForSnapshot(ctx context.Context) (connSnapshot, error) {
	mu := &nc.mu
	mu.readMu.Lock()
	if mu.TryRLock() {
		s := nc.snapshotLocked()
		mu.RUnlock()
		mu.readMu.Unlock()
		return s, nil
	}
	r := &connRead{prev: mu.tail, nc: nc, ready: make(chan struct{})}
	if mu.tail == nil {
		mu.head = r
	} else {
		mu.tail.next = r
	}
	mu.tail = r
	mu.readMu.Unlock()

	select {
	case <-r.ready:
		return r.snapshot, nil
	case <-ctx.Done():
		mu.readMu.Lock()
		// Unlock has already detached a served read from the queue, and its
		// stale links must not be written back.
		select {
		case <-r.ready:
			mu.readMu.Unlock()
			return r.snapshot, nil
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
		return connSnapshot{}, ctx.Err()
	}
}
