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
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type readResult[T any] struct {
	value T
	err   error
}

func startRead[T any](ctx context.Context, nc *Conn, read func(*Conn, context.Context) (T, error)) <-chan readResult[T] {
	result := make(chan readResult[T], 1)
	go func() {
		value, err := read(nc, ctx)
		result <- readResult[T]{value, err}
	}()
	return result
}

func awaitRead[T any](t *testing.T, result <-chan readResult[T]) readResult[T] {
	t.Helper()
	select {
	case r := <-result:
		return r
	case <-time.After(5 * time.Second):
	}
	t.Fatal("the context-bounded read did not return within 5s")
	return readResult[T]{}
}

func queuedReads(nc *Conn) int {
	nc.mu.readMu.Lock()
	defer nc.mu.readMu.Unlock()
	n := 0
	for r := nc.mu.head; r != nil; r = r.next {
		n++
	}
	return n
}

// awaitQueuedReads returns once n calls wait in the queue, and fails the test
// if timeout fires first. timeout is a channel because the clock of a synctest
// bubble stands still while the bubble's goroutine polls, so a test in a
// bubble passes a timer made outside it.
func awaitQueuedReads(t *testing.T, nc *Conn, n int, timeout <-chan time.Time) {
	t.Helper()
	for queuedReads(nc) != n {
		select {
		case <-timeout:
			t.Fatalf("%d context-bounded reads queued when the wait timed out, want %d", queuedReads(nc), n)
		default:
			runtime.Gosched()
		}
	}
}

// awaitBlocked returns once a goroutine whose stack holds fn waits in one of
// the calls in waits.
func awaitBlocked(t *testing.T, fn string, waits ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	stack := make([]byte, 64<<10)
	for {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, 2*len(stack))
			continue
		}
		for _, trace := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(trace, fn) && slices.ContainsFunc(waits, func(wait string) bool { return strings.Contains(trace, wait) }) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no goroutine in %s waited in %s within 5s", fn, strings.Join(waits, " or "))
		}
		runtime.Gosched()
	}
}

// awaitAtConnectionLock returns once a goroutine whose stack holds fn waits
// for the connection lock.
func awaitAtConnectionLock(t *testing.T, fn string) {
	t.Helper()
	awaitBlocked(t, fn, "(*RWMutex).Lock(", "(*RWMutex).RLock(")
}

func awaitPendingWriter(t *testing.T, nc *Conn) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for nc.mu.TryRLock() {
		nc.mu.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("no writer asked for the connection lock within 5s")
		}
		runtime.Gosched()
	}
}

func writeLockedConn(t *testing.T, limit int64) (*Conn, func()) {
	t.Helper()
	nc := &Conn{}
	nc.info.MaxPayload = limit
	nc.status = CONNECTED
	nc.mu.Lock()
	unlock := sync.OnceFunc(nc.mu.Unlock)
	t.Cleanup(unlock)
	return nc, unlock
}

func setMaxPayload(nc *Conn, limit int64) {
	nc.info.MaxPayload = limit
}

type heldContext struct {
	context.Context
	release <-chan struct{}
}

func (c heldContext) Done() <-chan struct{} {
	<-c.release
	return c.Context.Done()
}

// holdContext returns parent with a Done that blocks until release is called.
func holdContext(t *testing.T, parent context.Context) (ctx context.Context, release func()) {
	t.Helper()
	ch := make(chan struct{})
	release = sync.OnceFunc(func() { close(ch) })
	t.Cleanup(release)
	return heldContext{Context: parent, release: ch}, release
}

func testReadServedAtWriterUnlock[T comparable](t *testing.T, read func(*Conn, context.Context) (T, error), set func(*Conn, T), served, next T) {
	nc, unlockFirst := writeLockedConn(t, 1024)
	result := startRead(t.Context(), nc, read)
	awaitQueuedReads(t, nc, 1, time.After(5*time.Second))
	set(nc, served)
	select {
	case r := <-result:
		t.Fatalf("read returned (%v, %v) while the writer held the lock", r.value, r.err)
	default:
	}

	nextLocked, release, nextDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseNext := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseNext)
	go func() {
		defer close(nextDone)
		nc.mu.Lock()
		set(nc, next)
		close(nextLocked)
		<-release
		nc.mu.Unlock()
	}()
	unlockFirst()

	select {
	case <-nextLocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the next writer did not get the lock after the first writer let go")
	}
	if r := awaitRead(t, result); r.err != nil || r.value != served {
		t.Fatalf("read returned (%v, %v), want (%v, nil)", r.value, r.err, served)
	}
	releaseNext()
	select {
	case <-nextDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the next writer did not finish")
	}
	if value, err := read(nc, t.Context()); err != nil || value != next {
		t.Fatalf("read after both writers returned (%v, %v), want (%v, nil)", value, err, next)
	}
	if n := queuedReads(nc); n != 0 {
		t.Fatalf("%d context-bounded reads still queued, want 0", n)
	}
}

func testReadServedBeforeContextEnded[T comparable](t *testing.T, read func(*Conn, context.Context) (T, error), set func(*Conn, T), want T) {
	// The call's context holds it in its wait until the writer has served it and
	// the context has ended, so the wait's select finds both of its cases ready
	// and picks one at random; 64 calls make it near-certain that both cases run.
	for run := range 64 {
		nc, unlock := writeLockedConn(t, 1024)
		ctx, cancel := context.WithCancel(t.Context())
		held, release := holdContext(t, ctx)
		result := startRead(held, nc, read)
		awaitQueuedReads(t, nc, 1, time.After(5*time.Second))
		set(nc, want)
		unlock()
		cancel()
		release()
		if r := awaitRead(t, result); r.err != nil || r.value != want {
			t.Fatalf("call %d returned (%v, %v) after the writer served it, want (%v, nil)", run, r.value, r.err, want)
		}
	}
}

func testReadGivesUpWhileWriteLocked[T comparable](t *testing.T, read func(*Conn, context.Context) (T, error), zero T) {
	check := func(t *testing.T, nc *Conn, unlock func(), result <-chan readResult[T], want error) {
		t.Helper()
		if r := awaitRead(t, result); r.err != want || r.value != zero {
			t.Fatalf("read returned (%v, %v), want (%v, %v)", r.value, r.err, zero, want)
		}
		if n := queuedReads(nc); n != 0 {
			t.Fatalf("%d context-bounded reads still queued after the read returned, want 0", n)
		}
		if n := registeredListeners(nc); n != 0 {
			t.Fatalf("%d status listeners registered after the read returned, want 0", n)
		}
		if nc.mu.TryRLock() {
			nc.mu.RUnlock()
			t.Fatal("the connection lock was free before its writer let go")
		}
		unlock()
		if !nc.mu.TryLock() {
			t.Fatal("the connection lock was not free after its writer let go")
		}
		nc.mu.Unlock()
	}

	t.Run("canceled", func(t *testing.T) {
		nc, unlock := writeLockedConn(t, 1024)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := startRead(ctx, nc, read)
		awaitQueuedReads(t, nc, 1, time.After(5*time.Second))
		cancel()
		check(t, nc, unlock, result, context.Canceled)
	})

	t.Run("expired", func(t *testing.T) {
		queueTimeout := time.After(5 * time.Second)
		// The bubble's clock reaches the deadline only after the read waits in
		// the queue.
		synctest.Test(t, func(t *testing.T) {
			nc, unlock := writeLockedConn(t, 1024)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			result := startRead(ctx, nc, read)
			awaitQueuedReads(t, nc, 1, queueTimeout)
			check(t, nc, unlock, result, context.DeadlineExceeded)
		})
	})
}

func testReadInvalidContext[T comparable](t *testing.T, read func(*Conn, context.Context) (T, error), zero T) {
	nc := &Conn{}
	nc.info.MaxPayload = 1024
	nc.status = CONNECTED
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelExpired()
	var noConn *Conn
	for _, test := range []struct {
		name string
		nc   *Conn
		ctx  context.Context
		want error
	}{
		{"nil context", nc, nil, ErrInvalidContext},
		{"nil context and connection", noConn, nil, ErrInvalidContext},
		{"nil connection", noConn, t.Context(), ErrInvalidConnection},
		{"nil connection and canceled context", noConn, canceled, ErrInvalidConnection},
		{"canceled", nc, canceled, context.Canceled},
		{"expired", nc, expired, context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			if value, err := read(test.nc, test.ctx); err != test.want || value != zero {
				t.Fatalf("read returned (%v, %v), want (%v, %v)", value, err, zero, test.want)
			}
		})
	}

	t.Run("canceled while write locked", func(t *testing.T) {
		nc.mu.Lock()
		defer nc.mu.Unlock()
		if r := awaitRead(t, startRead(canceled, nc, read)); r.err != context.Canceled || r.value != zero {
			t.Fatalf("read returned (%v, %v), want (%v, %v)", r.value, r.err, zero, context.Canceled)
		}
		if n := queuedReads(nc); n != 0 {
			t.Fatalf("%d context-bounded reads queued, want 0", n)
		}
	})
}

func testReadNoAllocUncontended[T comparable](t *testing.T, read func(*Conn, context.Context) (T, error), want T) {
	nc := &Conn{}
	nc.info.MaxPayload = 1024
	nc.status = CONNECTED
	ctx := context.Background()
	var value T
	var err error
	allocs := testing.AllocsPerRun(100, func() {
		value, err = read(nc, ctx)
	})
	if allocs != 0 {
		t.Fatalf("read allocated %v times per call, want 0", allocs)
	}
	if err != nil || value != want {
		t.Fatalf("read returned (%v, %v), want (%v, nil)", value, err, want)
	}
}

func testReadWaitsForWriter[T comparable](t *testing.T, read func(*Conn) T, fn string, set func(*Conn, T), want T) {
	nc, unlock := writeLockedConn(t, 1024)
	got := make(chan T, 1)
	go func() { got <- read(nc) }()
	awaitAtConnectionLock(t, fn+"(")
	set(nc, want)
	unlock()
	select {
	case value := <-got:
		if value != want {
			t.Fatalf("%s returned %v, want %v", fn, value, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return after the writer let go", fn)
	}
}

func TestMaxPayloadWithContextServedAtWriterUnlock(t *testing.T) {
	testReadServedAtWriterUnlock(t, (*Conn).MaxPayloadWithContext, setMaxPayload, 4096, 8192)
}

func TestMaxPayloadWithContextServedBeforeContextEnded(t *testing.T) {
	testReadServedBeforeContextEnded(t, (*Conn).MaxPayloadWithContext, setMaxPayload, 4096)
}

func TestMaxPayloadWithContextGivesUpWhileWriteLocked(t *testing.T) {
	testReadGivesUpWhileWriteLocked(t, (*Conn).MaxPayloadWithContext, 0)
}

func TestConnMutexWithLockRetriesAfterWriterLeft(t *testing.T) {
	nc, unlock := writeLockedConn(t, 1024)
	nc.changeConnStatus(RECONNECTING)
	unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// The free lock stands for a writer that let go, queue drained, after
	// the context-bounded read's TryRLock failed and before it registered.
	want := connSnapshot{maxPayload: 1024, status: RECONNECTING}
	var got connSnapshot
	if err := nc.mu.withLock(ctx, func() { got = nc.snapshotLocked() }); err != nil || got != want {
		t.Fatalf("withLock on a free lock served %+v and returned %v, want %+v and nil", got, err, want)
	}
	if n := queuedReads(nc); n != 0 {
		t.Fatalf("%d context-bounded reads queued on a free lock, want 0", n)
	}
}

func TestMaxPayloadWithContextAsyncINFO(t *testing.T) {
	nc := &Conn{Opts: GetDefaultOptions()}
	nc.info.MaxPayload = 1024
	nc.mu.RLock()
	runlock := sync.OnceFunc(nc.mu.RUnlock)
	t.Cleanup(runlock)
	infoDone := make(chan struct{})
	go func() {
		defer close(infoDone)
		nc.processAsyncInfo([]byte(`{"max_payload":2048}`))
	}()
	awaitPendingWriter(t, nc)
	read := startRead(t.Context(), nc, (*Conn).MaxPayloadWithContext)
	awaitQueuedReads(t, nc, 1, time.After(5*time.Second))
	runlock()

	if r := awaitRead(t, read); r.err != nil || r.value != 2048 {
		t.Fatalf("read returned (%d, %v), want (2048, nil)", r.value, r.err)
	}
	select {
	case <-infoDone:
	case <-time.After(5 * time.Second):
		t.Fatal("processAsyncInfo did not return")
	}
}

func TestMaxPayloadWithContextHandshakeRollback(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	nc := &Conn{Opts: GetDefaultOptions(), conn: client}
	// Without a nonce, processExpectedInfo refuses an nkey user after it
	// parsed the INFO, and tls_required makes processConnectInit roll that
	// INFO back.
	nc.Opts.Nkey = "UNKEY"
	nc.info.MaxPayload = 1024
	nc.newReaderWriter()
	nc.bindToNewConn()
	written := make(chan error, 1)
	go func() {
		_, err := server.Write([]byte("INFO {\"max_payload\":8192,\"tls_required\":true}\r\n"))
		written <- err
	}()

	nc.mu.Lock()
	unlock := sync.OnceFunc(nc.mu.Unlock)
	t.Cleanup(unlock)
	read := startRead(t.Context(), nc, (*Conn).MaxPayloadWithContext)
	awaitQueuedReads(t, nc, 1, time.After(5*time.Second))
	err := nc.processConnectInit()
	unlock()
	if !errors.Is(err, ErrNkeysNotSupported) {
		t.Fatalf("processConnectInit returned %v, want %v", err, ErrNkeysNotSupported)
	}
	select {
	case err := <-written:
		if err != nil {
			t.Fatalf("write the INFO: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the INFO was not read")
	}
	if r := awaitRead(t, read); r.err != nil || r.value != 1024 {
		t.Fatalf("read returned (%d, %v), want (1024, nil)", r.value, r.err)
	}
}

func TestMaxPayloadWithContextInvalidContext(t *testing.T) {
	testReadInvalidContext(t, (*Conn).MaxPayloadWithContext, 0)
}

func TestMaxPayloadWithContextNoAllocUncontended(t *testing.T) {
	testReadNoAllocUncontended(t, (*Conn).MaxPayloadWithContext, 1024)
}

func TestMaxPayloadWaitsForWriter(t *testing.T) {
	testReadWaitsForWriter(t, (*Conn).MaxPayload, "(*Conn).MaxPayload", setMaxPayload, 4096)
}

func TestStatusWithContextServedAtWriterUnlock(t *testing.T) {
	testReadServedAtWriterUnlock(t, (*Conn).StatusWithContext, (*Conn).changeConnStatus, RECONNECTING, CLOSED)
}

func TestStatusWithContextServedBeforeContextEnded(t *testing.T) {
	testReadServedBeforeContextEnded(t, (*Conn).StatusWithContext, (*Conn).changeConnStatus, RECONNECTING)
}

func TestStatusWithContextLiveValues(t *testing.T) {
	nc := &Conn{}
	for _, want := range []Status{CONNECTED, RECONNECTING, CLOSED} {
		nc.mu.Lock()
		nc.changeConnStatus(want)
		nc.mu.Unlock()
		if got, err := nc.StatusWithContext(t.Context()); err != nil || got != want {
			t.Fatalf("StatusWithContext returned (%v, %v), want (%v, nil)", got, err, want)
		}
	}
}

func TestStatusWithContextGivesUpWhileWriteLocked(t *testing.T) {
	testReadGivesUpWhileWriteLocked(t, (*Conn).StatusWithContext, DISCONNECTED)
}

func TestStatusWithContextInvalidContext(t *testing.T) {
	testReadInvalidContext(t, (*Conn).StatusWithContext, DISCONNECTED)
}

func TestStatusWithContextNoAllocUncontended(t *testing.T) {
	testReadNoAllocUncontended(t, (*Conn).StatusWithContext, CONNECTED)
}

func TestStatusWaitsForWriter(t *testing.T) {
	testReadWaitsForWriter(t, (*Conn).Status, "(*Conn).Status", (*Conn).changeConnStatus, CLOSED)
}

func receiveStatuses(ch chan Status) (got []Status, closed bool) {
	for {
		select {
		case s, ok := <-ch:
			if !ok {
				return got, true
			}
			got = append(got, s)
		default:
			return got, false
		}
	}
}

func checkStatuses(t *testing.T, name string, ch chan Status, wantClosed bool, want ...Status) {
	t.Helper()
	if got, closed := receiveStatuses(ch); closed != wantClosed || !slices.Equal(got, want) {
		t.Fatalf("%s listener received %v (closed %v), want %v (closed %v)", name, got, closed, want, wantClosed)
	}
}

func registeredListeners(nc *Conn) int {
	nc.statMu.Lock()
	defer nc.statMu.Unlock()
	n := 0
	for _, listeners := range nc.statListeners {
		n += len(listeners)
	}
	return n
}

func TestStatusChangedWaitsForConnectionWriter(t *testing.T) {
	nc, unlock := writeLockedConn(t, 1024)
	registered := make(chan chan Status, 1)
	go func() { registered <- nc.StatusChanged(RECONNECTING, CONNECTED) }()
	awaitAtConnectionLock(t, "(*Conn).StatusChanged(")
	nc.changeConnStatus(RECONNECTING)
	unlock()
	var ch chan Status
	select {
	case ch = <-registered:
	case <-time.After(5 * time.Second):
		t.Fatal("StatusChanged did not register after the connection writer released nc.mu")
	}
	defer nc.RemoveStatusListener(ch)
	checkStatuses(t, "post-unlock", ch, false)
	nc.mu.Lock()
	nc.changeConnStatus(CONNECTED)
	nc.mu.Unlock()
	checkStatuses(t, "after-transition", ch, false, CONNECTED)
}

func TestRemoveStatusListenerDoesNotWaitForConnectionWriter(t *testing.T) {
	nc := &Conn{}
	nc.status = CONNECTED
	ch := nc.StatusChanged(RECONNECTING)
	nc.mu.Lock()
	unlock := sync.OnceFunc(nc.mu.Unlock)
	t.Cleanup(unlock)

	removed := make(chan struct{})
	go func() {
		defer close(removed)
		nc.RemoveStatusListener(ch)
		nc.RemoveStatusListener(ch)
	}()
	select {
	case <-removed:
	case <-time.After(5 * time.Second):
		t.Fatal("RemoveStatusListener did not return while a writer held the connection lock")
	}
	checkStatuses(t, "removed", ch, true)
	if nc.mu.TryRLock() {
		nc.mu.RUnlock()
		t.Fatal("the connection lock was free before its writer let go")
	}
	nc.changeConnStatus(RECONNECTING)
	unlock()
}

func statusChangedWithContext(nc *Conn, ctx context.Context) (chan Status, error) {
	return nc.StatusChangedWithContext(ctx, CLOSED)
}

func TestStatusChangedWithContextGivesUpWhileWriteLocked(t *testing.T) {
	testReadGivesUpWhileWriteLocked(t, statusChangedWithContext, nil)
}

// TestStatusChangedWithContextServedBeforeContextEnded makes 64 registrations
// for the reason that testReadServedBeforeContextEnded gives.
func TestStatusChangedWithContextServedBeforeContextEnded(t *testing.T) {
	for range 64 {
		nc, unlock := writeLockedConn(t, 1024)
		ctx, cancel := context.WithCancel(t.Context())
		held, release := holdContext(t, ctx)
		results := queueRegistrations(t, nc, held)
		unlock()
		cancel()
		release()
		checkServedRegistrations(t, nc, results, 0)
	}
}

// TestStatusChangedWithContextRegistersUnderReadLockOnFreeLock checks that a
// registration on a free connection lock keeps the read lock while it
// registers, so that no writer takes the lock in the middle of it. The test
// holds statMu so that the registration waits inside its serve.
func TestStatusChangedWithContextRegistersUnderReadLockOnFreeLock(t *testing.T) {
	nc := &Conn{}
	nc.status = CONNECTED
	nc.statMu.Lock()
	releaseStatMu := sync.OnceFunc(nc.statMu.Unlock)
	t.Cleanup(releaseStatMu)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	results := []<-chan readResult[chan Status]{startRead(ctx, nc, statusChangedWithContext)}
	awaitBlocked(t, "(*Conn).registerStatusListeners(", "(*Mutex).Lock(")
	if nc.mu.TryLock() {
		// statMu goes first: Unlock takes readMu, which the registration holds while it waits for statMu.
		releaseStatMu()
		nc.mu.Unlock()
		t.Fatal("a writer took the connection lock while a free-lock registration registered")
	}
	releaseStatMu()
	checkServedRegistrations(t, nc, results, 0)
}

// TestStatusChangedWithContextRegistersAtWriterCommitWithoutMidTransitionEvents
// checks that a registration queued behind a writer is registered when that
// writer lets go, so that it gets the next transition's event and none of the
// writer's own. The registration's context holds it in its wait until after
// the next transition, so a registration made when the wait ends would miss
// that event.
func TestStatusChangedWithContextRegistersAtWriterCommitWithoutMidTransitionEvents(t *testing.T) {
	nc, unlock := writeLockedConn(t, 1024)
	ctx, release := holdContext(t, t.Context())
	result := startRead(ctx, nc, func(c *Conn, ctx context.Context) (chan Status, error) {
		return c.StatusChangedWithContext(ctx, RECONNECTING, CONNECTED)
	})
	awaitQueuedReads(t, nc, 1, time.After(5*time.Second))
	nc.changeConnStatus(RECONNECTING)
	unlock()
	nc.mu.Lock()
	nc.changeConnStatus(CONNECTED)
	nc.mu.Unlock()
	release()
	r := awaitRead(t, result)
	if r.err != nil || r.value == nil {
		t.Fatalf("StatusChangedWithContext returned (%v, %v), want non-nil channel and nil error", r.value, r.err)
	}
	defer nc.RemoveStatusListener(r.value)
	checkStatuses(t, "registered", r.value, false, CONNECTED)
}

func queueRegistrations(t *testing.T, nc *Conn, ctxs ...context.Context) []<-chan readResult[chan Status] {
	t.Helper()
	queued := queuedReads(nc)
	results := make([]<-chan readResult[chan Status], len(ctxs))
	for i, ctx := range ctxs {
		results[i] = startRead(ctx, nc, statusChangedWithContext)
		awaitQueuedReads(t, nc, queued+i+1, time.After(5*time.Second))
	}
	return results
}

func checkServedRegistrations(t *testing.T, nc *Conn, results []<-chan readResult[chan Status], live ...int) {
	t.Helper()
	listeners := make([]chan Status, len(live))
	for k, i := range live {
		r := awaitRead(t, results[i])
		if r.err != nil || r.value == nil {
			t.Fatalf("registration %d returned (%v, %v) with %d status listeners registered, want its listener and no error", i, r.value, r.err, registeredListeners(nc))
		}
		listeners[k] = r.value
	}
	if n := queuedReads(nc); n != 0 {
		t.Fatalf("%d context-bounded reads still queued, want 0", n)
	}
	if n := registeredListeners(nc); n != len(live) {
		t.Fatalf("%d status listeners registered, want %d", n, len(live))
	}
	nc.mu.Lock()
	nc.changeConnStatus(CLOSED)
	nc.mu.Unlock()
	for k, ch := range listeners {
		checkStatuses(t, fmt.Sprintf("registration %d", live[k]), ch, false, CLOSED)
	}
}

// TestStatusChangedWithContextCommitWinsOverCancellation checks that a
// registration whose context ends while the releasing writer serves the queue
// returns its listener, wherever it waits in the queue. The context makes its
// Done channel before the registrations start, so that the registration that
// the test finds blocked on a mutex in await waits there for readMu, not
// inside the context's Done.
func TestStatusChangedWithContextCommitWinsOverCancellation(t *testing.T) {
	for _, test := range []struct {
		name     string
		canceled int
	}{
		{"head", 0},
		{"middle", 1},
		{"tail", 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			nc, unlock := writeLockedConn(t, 1024)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx.Done()
			ctxs := []context.Context{t.Context(), t.Context(), t.Context()}
			ctxs[test.canceled] = ctx
			results := queueRegistrations(t, nc, ctxs...)

			nc.statMu.Lock()
			releaseStatMu := sync.OnceFunc(nc.statMu.Unlock)
			t.Cleanup(releaseStatMu)
			unlocked := make(chan struct{})
			go func() {
				defer close(unlocked)
				unlock()
			}()
			deadline := time.Now().Add(5 * time.Second)
			for nc.mu.readMu.TryLock() {
				nc.mu.readMu.Unlock()
				if time.Now().After(deadline) {
					t.Fatal("the writer did not start serving the queued registrations within 5s")
				}
				runtime.Gosched()
			}
			cancel()
			awaitBlocked(t, "(*connMutex).await(", "(*Mutex).Lock(")
			releaseStatMu()
			select {
			case <-unlocked:
			case <-time.After(5 * time.Second):
				t.Fatal("the writer did not release the connection lock")
			}

			checkServedRegistrations(t, nc, results, 0, 1, 2)
		})
	}
}

// TestStatusChangedWithContextCanceledInQueueLeavesNoListener checks that a
// registration whose context ends while it waits behind a writer leaves the
// queue, wherever it waits there, and that the writer then registers exactly
// the registrations still queued, including one queued after the
// cancellations.
func TestStatusChangedWithContextCanceledInQueueLeavesNoListener(t *testing.T) {
	for _, test := range []struct {
		name     string
		canceled []int
		live     []int
	}{
		{"head", []int{0}, []int{1, 2, 3}},
		{"middle", []int{1}, []int{0, 2, 3}},
		{"tail", []int{2}, []int{0, 1, 3}},
		{"head then new head", []int{0, 1}, []int{2, 3}},
		{"middle then new tail", []int{1, 2}, []int{0, 3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			nc, unlock := writeLockedConn(t, 1024)
			ctxs := make([]context.Context, 3)
			cancels := make([]context.CancelFunc, len(ctxs))
			for i := range ctxs {
				ctxs[i], cancels[i] = context.WithCancel(t.Context())
				t.Cleanup(cancels[i])
			}
			results := queueRegistrations(t, nc, ctxs...)

			for k, i := range test.canceled {
				cancels[i]()
				if r := awaitRead(t, results[i]); r.err != context.Canceled || r.value != nil {
					t.Fatalf("registration %d returned (%v, %v) after its context ended, want (<nil>, %v)", i, r.value, r.err, context.Canceled)
				}
				if n, want := queuedReads(nc), len(ctxs)-k-1; n != want {
					t.Fatalf("%d registrations queued after canceling %v, want %d", n, test.canceled[:k+1], want)
				}
			}
			results = append(results, queueRegistrations(t, nc, t.Context())...)
			unlock()

			checkServedRegistrations(t, nc, results, test.live...)
		})
	}
}

func TestStatusChangedWithContextInvalidContext(t *testing.T) {
	testReadInvalidContext(t, statusChangedWithContext, nil)
}

func TestStatusChangedWithContextDefaultStatuses(t *testing.T) {
	nc := &Conn{}
	nc.status = CONNECTED
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ch, err := nc.StatusChangedWithContext(ctx)
	if err != nil || ch == nil {
		t.Fatalf("StatusChangedWithContext returned (%v, %v), want non-nil channel and nil error", ch, err)
	}
	defer nc.RemoveStatusListener(ch)
	if cap(ch) != 10 {
		t.Fatalf("the listener buffers %d events, want 10", cap(ch))
	}
	nc.mu.Lock()
	nc.changeConnStatus(RECONNECTING)
	nc.changeConnStatus(DISCONNECTED)
	nc.changeConnStatus(CONNECTED)
	nc.changeConnStatus(DRAINING_PUBS)
	nc.changeConnStatus(CLOSED)
	nc.mu.Unlock()
	checkStatuses(t, "defaults", ch, false, RECONNECTING, DISCONNECTED, CONNECTED, CLOSED)
}

func TestStatusListenersDuringWriterNotification(t *testing.T) {
	nc := &Conn{}
	nc.status = CONNECTED
	all := nc.StatusChanged()
	selected := nc.StatusChanged(RECONNECTING, CLOSED)
	other := nc.StatusChanged(CLOSED)
	removed := nc.StatusChanged()
	closedByCaller := nc.StatusChanged(RECONNECTING, CLOSED)
	close(closedByCaller)

	nc.mu.Lock()
	unlock := sync.OnceFunc(nc.mu.Unlock)
	t.Cleanup(unlock)
	nc.changeConnStatus(RECONNECTING)
	done := make(chan struct{})
	go func() {
		defer close(done)
		nc.RemoveStatusListener(removed)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RemoveStatusListener did not return while the writer held the connection lock")
	}
	nc.changeConnStatus(CONNECTED)
	nc.changeConnStatus(DRAINING_PUBS)
	nc.changeConnStatus(CLOSED)
	unlock()

	checkStatuses(t, "default", all, false, RECONNECTING, CONNECTED, CLOSED)
	checkStatuses(t, "selected", selected, false, RECONNECTING, CLOSED)
	checkStatuses(t, "other", other, false, CLOSED)
	checkStatuses(t, "removed", removed, true, RECONNECTING)
	nc.RemoveStatusListener(closedByCaller)
}

func TestStatusListenerChurnDuringNotification(t *testing.T) {
	for _, test := range []struct {
		name     string
		register func(*Conn, context.Context, ...Status) (chan Status, error)
	}{
		{"StatusChanged", func(nc *Conn, _ context.Context, statuses ...Status) (chan Status, error) {
			return nc.StatusChanged(statuses...), nil
		}},
		{"StatusChangedWithContext", (*Conn).StatusChangedWithContext},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			nc := &Conn{}
			nc.status = CONNECTED
			stable, err := test.register(nc, ctx, CLOSED)
			if err != nil {
				t.Fatal(err)
			}
			closedByCaller, err := test.register(nc, ctx, RECONNECTING, CONNECTED)
			if err != nil {
				t.Fatal(err)
			}
			close(closedByCaller)

			writerDone := make(chan struct{})
			go func() {
				defer close(writerDone)
				for range 200 {
					nc.mu.Lock()
					nc.changeConnStatus(RECONNECTING)
					nc.changeConnStatus(CONNECTED)
					nc.mu.Unlock()
				}
			}()
			churnDone := make(chan error, 1)
			go func() {
				for range 200 {
					ch, err := test.register(nc, ctx, RECONNECTING)
					if err != nil {
						churnDone <- err
						return
					}
					nc.RemoveStatusListener(ch)
					got, closed := receiveStatuses(ch)
					if !closed {
						churnDone <- errors.New("a removed listener was still open")
						return
					}
					for _, s := range got {
						if s != RECONNECTING {
							churnDone <- fmt.Errorf("a listener for %v received %v", RECONNECTING, s)
							return
						}
					}
				}
				churnDone <- nil
			}()

			select {
			case <-writerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("the writer did not finish its transitions")
			}
			select {
			case err := <-churnDone:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("listener registration and removal did not finish")
			}
			nc.mu.Lock()
			nc.changeConnStatus(CLOSED)
			nc.mu.Unlock()
			checkStatuses(t, "stable", stable, false, CLOSED)
			nc.RemoveStatusListener(closedByCaller)
		})
	}
}

func TestStatusListenerFullBufferDoesNotBlockWriter(t *testing.T) {
	nc := &Conn{}
	ch := nc.StatusChanged(RECONNECTING)
	done := make(chan struct{})
	go func() {
		defer close(done)
		nc.mu.Lock()
		defer nc.mu.Unlock()
		for range 12 {
			nc.changeConnStatus(RECONNECTING)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer blocked on a full status listener")
	}
	checkStatuses(t, "full", ch, false,
		RECONNECTING, RECONNECTING, RECONNECTING, RECONNECTING, RECONNECTING,
		RECONNECTING, RECONNECTING, RECONNECTING, RECONNECTING, RECONNECTING)
}
