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
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func ownershipConn(t *testing.T) *Conn {
	t.Helper()
	nc := &Conn{Opts: GetDefaultOptions(), status: CONNECTED,
		info: ServerInfo{Headers: true, MaxPayload: 16},
		bw:   &natsWriter{w: io.Discard, limit: 1 << 20}}
	nc.setup()
	t.Cleanup(func() {
		nc.mu.Lock()
		for _, sub := range nc.subs {
			nc.removeSub(sub)
		}
		nc.mu.Unlock()
	})
	return nc
}

type ownershipWriter struct {
	published chan string
}

func (w ownershipWriter) Write(p []byte) (int, error) {
	for _, line := range strings.Split(string(p), "\r\n") {
		fields := strings.Fields(line)
		if len(fields) == 4 && fields[0] == "PUB" && fields[1] == "ownership.request" {
			w.published <- fields[2]
		}
	}
	return len(p), nil
}

func ownershipResponder(t *testing.T, nc *Conn, answer bool) <-chan string {
	t.Helper()
	published := make(chan string, 8)
	nc.bw.w = ownershipWriter{published: published}
	nc.bw.limit = 1
	if !answer {
		return published
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for reply := range published {
			nc.respHandler(&Msg{Subject: reply, Data: []byte("answered")})
		}
	}()
	t.Cleanup(func() {
		close(published)
		<-done
	})
	return published
}

type ownershipContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *ownershipContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.entered) })
	return err
}

func TestRequestOwnershipRefusals(t *testing.T) {
	forms := []struct {
		name string
		call func(*Conn, []byte) error
	}{
		{"Request", func(nc *Conn, data []byte) error {
			_, err := nc.Request("ownership.request", data, time.Second)
			return err
		}},
		{"RequestMsg", func(nc *Conn, data []byte) error {
			_, err := nc.RequestMsg(&Msg{Subject: "ownership.request", Data: data}, time.Second)
			return err
		}},
		{"RequestWithContext", func(nc *Conn, data []byte) error {
			_, err := nc.RequestWithContext(t.Context(), "ownership.request", data)
			return err
		}},
		{"RequestMsgWithContext", func(nc *Conn, data []byte) error {
			_, err := nc.RequestMsgWithContext(t.Context(), &Msg{Subject: "ownership.request", Data: data})
			return err
		}},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			for _, refusal := range []struct {
				name   string
				status Status
				data   []byte
				want   error
			}{
				{"publish", CONNECTED, make([]byte, 17), ErrMaxPayload},
				{"subscription_closed", CLOSED, nil, ErrConnectionClosed},
				{"subscription_draining", DRAINING_SUBS, nil, ErrConnectionDraining},
			} {
				t.Run(refusal.name, func(t *testing.T) {
					nc := ownershipConn(t)
					nc.changeConnStatus(refusal.status)
					for range 3 {
						if err := form.call(nc, refusal.data); !errors.Is(err, refusal.want) {
							t.Fatalf("request returned %v, want %v", err, refusal.want)
						}
						if len(nc.respMap) != 0 {
							t.Fatalf("returned refusal retained %d response owners", len(nc.respMap))
						}
					}
					nc.changeConnStatus(CONNECTED)
					ownershipResponder(t, nc, true)
					if err := form.call(nc, nil); err != nil {
						t.Fatalf("successful request after refusal: %v", err)
					}
					if nc.respMap != nil {
						t.Fatal("answered request retained response storage")
					}
				})
			}
		})
	}
}

func TestRequestOwnershipCancellationDoesNotTakeTransportLock(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancellation", true: "timeout"}[timeout], func(t *testing.T) {
			nc := ownershipConn(t)
			published := ownershipResponder(t, nc, false)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				var err error
				if timeout {
					_, err = nc.Request("ownership.request", nil, 200*time.Millisecond)
				} else {
					_, err = nc.RequestWithContext(ctx, "ownership.request", nil)
				}
				done <- err
			}()
			select {
			case <-published:
			case <-time.After(time.Second):
				t.Fatal("request did not reach the transport")
			}
			nc.mu.Lock()
			defer nc.mu.Unlock()
			select {
			case err := <-done:
				t.Fatalf("request ended before the held-lock control: %v", err)
			default:
			}
			cancel()
			want := error(context.Canceled)
			if timeout {
				want = ErrTimeout
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatalf("request returned %v, want %v", err, want)
				}
			case <-time.After(time.Second):
				t.Fatal("terminal response owner waited for the transport lock")
			}
			if nc.respMap != nil {
				t.Fatal("empty response registry retained its allocation")
			}
		})
	}
}

func TestRequestOwnershipLateAndRewrittenResponses(t *testing.T) {
	nc := ownershipConn(t)
	old, token, err := nc.createNewRequestAndSend("ownership.request", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldSubject := nc.respSubPrefix + token
	nc.cancelResponse(token, old)
	current, currentToken, err := nc.createNewRequestAndSend("ownership.request", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	nc.cancelResponse(currentToken, old)
	nc.respHandler(&Msg{Subject: oldSubject, Data: []byte("late")})
	select {
	case msg := <-current:
		t.Fatalf("old reply or cleanup settled the next request: %+v", msg)
	default:
	}
	nc.respHandler(&Msg{Subject: "rewritten.reply", Data: []byte("current")})
	select {
	case msg := <-current:
		if string(msg.Data) != "current" {
			t.Fatalf("rewritten response = %q", msg.Data)
		}
	default:
		t.Fatal("single-owner rewritten response was not delivered")
	}
	if nc.respMap != nil {
		t.Fatal("answered registry retained its allocation")
	}
}

func TestSubscriptionOwnershipDetachBeforeTransportUnlock(t *testing.T) {
	nc := ownershipConn(t)
	ch := make(chan *Msg, 4)
	sub, err := nc.ChanSubscribe("ownership.reply", ch)
	if err != nil {
		t.Fatal(err)
	}
	nc.mu.Lock()
	defer nc.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- sub.Unsubscribe() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("unsubscribe did not release local ownership while the transport lock was held")
	}
	if nc.NumSubscriptions() != 0 || sub.IsValid() || sub.mch != nil {
		t.Fatal("detached subscription retained its local registry or channel owner")
	}
	var wire bytes.Buffer
	nc.bw.bufs = nil
	nc.bw.w = &wire
	if err := nc.flushUnsubscribes(); err != nil {
		t.Fatal(err)
	}
	if err := nc.bw.flush(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(wire.String(), "UNSUB ") {
		t.Fatal("local detach discarded its server-interest cleanup")
	}
}

func TestRequestOwnershipSetupCancellationIsUnsent(t *testing.T) {
	nc := ownershipConn(t)
	nc.mu.Lock()
	parent, cancel := context.WithCancel(t.Context())
	ctx := &ownershipContext{Context: parent, entered: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := nc.RequestWithContext(ctx, "ownership.request", nil)
		done <- err
	}()
	<-ctx.entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("canceled setup returned %v", err)
		}
	case <-time.After(time.Second):
		t.Error("canceled request waited for transport setup")
	}
	nc.mu.Unlock()
	if nc.OutMsgs != 0 || len(nc.respMap) != 0 {
		t.Fatal("canceled setup sent or retained a request")
	}
}

func TestRegistryOwnershipChurnReleasesStorage(t *testing.T) {
	var registry map[int]int
	var inserts int
	for i := range 10000 {
		registry = registryInsert(registry, &inserts, i, i)
		registry = registryInsert(registry, &inserts, -1, -1)
		registry = registryRemove(registry, &inserts, i)
		if inserts-len(registry) > len(registry) {
			t.Fatalf("one live owner retained %d historical insertions", inserts)
		}
	}
	previous := registry
	for i := range 4 {
		registry = registryInsert(registry, &inserts, i, i)
		registry = registryRemove(registry, &inserts, i)
	}
	previous[-1] = 1
	if registry[-1] != -1 {
		t.Fatal("churn counter changed without replacing the retained backing map")
	}
	registry = registryRemove(registry, &inserts, -1)
	if registry != nil || inserts != 0 {
		t.Fatal("last owner left registry storage behind")
	}
}

func TestSubscriptionRegistryOwnershipChurn(t *testing.T) {
	nc := ownershipConn(t)
	keeper, err := nc.ChanSubscribe("ownership.keeper", make(chan *Msg, 1))
	if err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		sub, err := nc.ChanSubscribe("ownership.reply", make(chan *Msg, 4))
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Unsubscribe(); err != nil {
			t.Fatal(err)
		}
		nc.subsMu.RLock()
		pending := 0
		for p := nc.unsubHead; p != nil; p = p.next {
			pending++
		}
		bounded := nc.subInserts-len(nc.subs) <= len(nc.subs)
		nc.subsMu.RUnlock()
		if pending > 1 || !bounded {
			t.Fatalf("subscription churn retained history: pending=%d rebased=%v", pending, bounded)
		}
	}
	if err := keeper.Unsubscribe(); err != nil {
		t.Fatal(err)
	}
	if nc.subs != nil {
		t.Fatal("last detached subscription retained registry storage")
	}
	nc.changeConnStatus(RECONNECTING)
	if nc.unsubHead != nil || nc.unsubTail != nil {
		t.Fatal("lost connection retained obsolete server-interest cleanup")
	}
}

func TestStatusOwnershipRemovalDoesNotTakeTransportLock(t *testing.T) {
	nc := ownershipConn(t)
	nc.mu.Lock()
	defer nc.mu.Unlock()
	done := make(chan struct{})
	go func() {
		for range 1000 {
			listener := nc.StatusChanged(CONNECTED, RECONNECTING, CLOSED)
			nc.RemoveStatusListener(listener)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("status-listener ownership waited for the transport lock")
	}
	if nc.statListeners != nil {
		t.Fatal("removed status listeners retained registry storage")
	}
}

func TestRequestOwnershipClearReleasesWaitersAndStorage(t *testing.T) {
	nc := ownershipConn(t)
	for range 3 {
		var waiters []chan *Msg
		for range 8 {
			waiter, _, err := nc.createNewRequestAndSend("ownership.request", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			waiters = append(waiters, waiter)
		}
		nc.clearPendingRequestCalls()
		for _, waiter := range waiters {
			select {
			case _, open := <-waiter:
				if open {
					t.Fatal("connection clear left a waiter open")
				}
			default:
				t.Fatal("connection clear did not wake a waiter")
			}
		}
		if nc.respMap != nil || nc.respInserts != 0 {
			t.Fatal("connection clear retained response-registry storage")
		}
	}
}

type ownershipFailedWriter struct {
	err error
}

func (w ownershipFailedWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestSubscriptionOwnershipFailedWireCleanupIsRetained(t *testing.T) {
	for _, path := range []struct {
		name  string
		limit int
	}{{"append", 1}, {"flush", 1 << 20}} {
		t.Run(path.name, func(t *testing.T) {
			nc := ownershipConn(t)
			sub, err := nc.ChanSubscribe("ownership.reply", make(chan *Msg, 1))
			if err != nil {
				t.Fatal(err)
			}
			if err := nc.bw.flush(); err != nil {
				t.Fatal(err)
			}
			if err := sub.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
			want := errors.New("owned cleanup write failed")
			nc.bw.w, nc.bw.limit = ownershipFailedWriter{err: want}, path.limit
			if err := nc.FlushTimeout(time.Second); !errors.Is(err, want) {
				t.Fatalf("flush passed failed server-interest cleanup: %v", err)
			}
			if nc.unsubHead == nil {
				t.Fatal("failed cleanup discarded its wire owner")
			}
			var wire bytes.Buffer
			nc.bw.w = &wire
			nc.mu.Lock()
			err = nc.flushUnsubscribes()
			if err == nil {
				err = nc.bw.flush()
			}
			nc.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if nc.unsubHead != nil || nc.unsubFlight != nil || !strings.Contains(wire.String(), "UNSUB ") {
				t.Fatal("subsequent writable transport did not take the retained cleanup")
			}
		})
	}
}

func TestRequestOwnershipContextSetupInterfaces(t *testing.T) {
	for _, form := range []struct {
		name string
		call func(context.Context, *Conn) error
	}{
		{"sync", func(ctx context.Context, nc *Conn) error {
			_, err := nc.SubscribeSyncWithContext(ctx, "ownership.reply")
			return err
		}},
		{"channel", func(ctx context.Context, nc *Conn) error {
			_, err := nc.ChanSubscribeWithContext(ctx, "ownership.reply", make(chan *Msg, 8))
			return err
		}},
		{"publish", func(ctx context.Context, nc *Conn) error {
			return nc.PublishMsgWithContext(ctx, &Msg{Subject: "ownership.request"})
		}},
	} {
		t.Run(form.name, func(t *testing.T) {
			nc := ownershipConn(t)
			if err := form.call(nil, nc); !errors.Is(err, ErrInvalidContext) {
				t.Fatalf("nil setup context returned %v", err)
			}
			nc.mu.Lock()
			parent, cancel := context.WithCancel(t.Context())
			ctx := &ownershipContext{Context: parent, entered: make(chan struct{})}
			done := make(chan error, 1)
			go func() { done <- form.call(ctx, nc) }()
			<-ctx.entered
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("canceled setup returned %v", err)
				}
			case <-time.After(time.Second):
				t.Error("setup cancellation waited for the transport lock")
			}
			nc.mu.Unlock()
			if nc.OutMsgs != 0 || nc.NumSubscriptions() != 0 {
				t.Fatal("canceled setup left a send or local interest behind")
			}
		})
	}
}

func TestSubscriptionOwnershipSetupContextDoesNotEndInterest(t *testing.T) {
	for _, channel := range []bool{false, true} {
		nc := ownershipConn(t)
		ctx, cancel := context.WithCancel(t.Context())
		var sub *Subscription
		var err error
		if channel {
			sub, err = nc.ChanSubscribeWithContext(ctx, "ownership.reply", make(chan *Msg, 8))
		} else {
			sub, err = nc.SubscribeSyncWithContext(ctx, "ownership.reply")
		}
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		if !sub.IsValid() || nc.NumSubscriptions() != 1 {
			t.Fatal("setup context took ownership of a live subscription's lifetime")
		}
		if err := sub.Unsubscribe(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRequestOwnershipInitialConnectRetryClearsTerminalState(t *testing.T) {
	nc := ownershipConn(t)
	nc.close(DISCONNECTED, false, errors.New("first server refused the connection"))
	nc.setup()
	nc.changeConnStatus(CONNECTED)
	ownershipResponder(t, nc, true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	reply, err := nc.RequestWithContext(ctx, "ownership.request", nil)
	if err != nil || reply == nil || string(reply.Data) != "answered" {
		t.Fatalf("request after initial connection retry: reply=%v error=%v", reply, err)
	}
}

func assertContendedLockRequestInBubble(t *testing.T) {
	t.Helper()
	nc := ownershipConn(t)

	nc.mu.Lock()
	locked := true
	defer func() {
		if locked {
			nc.mu.Unlock()
		}
	}()

	cancelCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	canceledDone := make(chan error, 1)
	go func() {
		canceledDone <- nc.lockRequest(cancelCtx)
	}()

	synctest.Wait()
	time.Sleep(3 * time.Millisecond)
	synctest.Wait()
	select {
	case err := <-canceledDone:
		t.Fatalf("contended lockRequest returned while nc.mu was held: %v", err)
	default:
	}

	cancel()
	synctest.Wait()
	select {
	case err := <-canceledDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled lockRequest returned %v, want %v", err, context.Canceled)
		}
	default:
		t.Fatal("canceled lockRequest did not return while nc.mu stayed held")
	}
	if nc.mu.TryLock() {
		nc.mu.Unlock()
		t.Fatal("canceled lockRequest released held nc.mu")
	}

	nc.mu.Unlock()
	locked = false
	time.Sleep(3 * time.Millisecond)
	synctest.Wait()
	if !nc.mu.TryLock() {
		t.Fatal("canceled lockRequest performed a late acquisition after unlock")
	}
	locked = true

	acquireCtx, acquireCancel := context.WithCancel(t.Context())
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseLock := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer func() {
		releaseLock()
		acquireCancel()
		synctest.Wait()
	}()

	acquiredDone := make(chan error, 1)
	go func() {
		err := nc.lockRequest(acquireCtx)
		acquiredDone <- err
		if err == nil {
			<-release
			nc.mu.Unlock()
		}
	}()

	synctest.Wait()
	time.Sleep(2 * time.Millisecond)
	synctest.Wait()
	select {
	case err := <-acquiredDone:
		t.Fatalf("contended lockRequest returned before nc.mu was unlocked: %v", err)
	default:
	}

	nc.mu.Unlock()
	locked = false
	time.Sleep(2 * time.Millisecond)
	synctest.Wait()
	select {
	case err := <-acquiredDone:
		if err != nil {
			t.Fatalf("contended lockRequest after unlock returned %v", err)
		}
	default:
		t.Fatal("contended lockRequest did not acquire nc.mu after unlock")
	}
	if nc.mu.TryLock() {
		nc.mu.Unlock()
		t.Fatal("successful lockRequest returned without holding nc.mu")
	}

	releaseLock()
	synctest.Wait()
	if !nc.mu.TryLock() {
		t.Fatal("released lockRequest retained nc.mu")
	}
	nc.mu.Unlock()
}

func TestRequestOwnershipLockContentionAcrossSynctestBubbles(t *testing.T) {
	prevNew := globalTimerPool.p.New
	// Two GCs clear both primary and victim caches across all Ps without
	// copying sync.Pool or altering GOMAXPROCS/GC settings.
	clearTimerPool := func() {
		runtime.GC()
		runtime.GC()
	}
	t.Cleanup(func() {
		globalTimerPool.p.New = prevNew
		clearTimerPool()
	})

	globalTimerPool.p.New = nil
	clearTimerPool()

	var foreignTimer *time.Timer
	synctest.Test(t, func(t *testing.T) {
		foreignTimer = time.NewTimer(time.Hour)
		foreignTimer.Stop()
		assertContendedLockRequestInBubble(t)
	})

	// Supply bubble 1's actual timer through sync.Pool.New so cross-bubble
	// reuse in bubble 2 is deterministic even under -race.
	clearTimerPool()
	globalTimerPool.p.New = func() any {
		return foreignTimer
	}

	synctest.Test(t, func(t *testing.T) {
		assertContendedLockRequestInBubble(t)
	})
}
