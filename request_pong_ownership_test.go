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
	"errors"
	"strings"
	"testing"
	"time"
)

func completionSendPing(t *testing.T, nc *Conn, ch chan struct{}) {
	t.Helper()
	nc.mu.Lock()
	err := nc.sendPing(ch)
	nc.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

func requireNoCompletionPong(t *testing.T, ch chan struct{}) {
	t.Helper()
	select {
	case <-ch:
		t.Fatal("a PONG answered a waiter before its wire position")
	default:
	}
}

func TestRequestCompletionPongKeepsCanceledAndTimerPositions(t *testing.T) {
	nc := ownershipConn(t)
	a, b, c, d := make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1)
	completionSendPing(t, nc, a)
	nc.ptmr = time.NewTimer(time.Hour)
	defer nc.ptmr.Stop()
	nc.processPingTimer()
	completionSendPing(t, nc, b)
	completionSendPing(t, nc, c)
	nc.processPingTimer()
	completionSendPing(t, nc, d)
	if !nc.removeFlushEntry(a) || !nc.removeFlushEntry(c) {
		t.Fatal("cancellation did not release its live waiter")
	}
	for position := 1; position <= 6; position++ {
		nc.processPong()
		requireNoCompletionPong(t, a)
		requireNoCompletionPong(t, c)
		if position == 3 {
			select {
			case <-b:
			default:
				t.Fatal("the third PONG did not answer B")
			}
		} else {
			requireNoCompletionPong(t, b)
		}
		if position == 6 {
			select {
			case <-d:
			default:
				t.Fatal("the sixth PONG did not answer D")
			}
		} else {
			requireNoCompletionPong(t, d)
		}
	}
	if nc.pongs != nil || nc.pongTail.small != 0 || nc.pongTail.high != nil {
		t.Fatal("answered PINGs retained waiter or skipped-position backing")
	}
}

func TestRequestCompletionPongChurnRetainsOnlyLiveWaiters(t *testing.T) {
	nc := ownershipConn(t)
	anchor := make(chan struct{}, 1)
	completionSendPing(t, nc, anchor)
	for i := range 256 {
		ch := make(chan struct{}, 1)
		completionSendPing(t, nc, ch)
		if !nc.removeFlushEntry(ch) {
			t.Fatal("a canceled flush retained its waiter")
		}
		if i%2 == 0 {
			completionSendPing(t, nc, nil)
		}
	}
	if len(nc.pongs) != 1 || nc.pongs[0].ch != anchor || cap(nc.pongs) > 2*len(nc.pongs) {
		t.Fatal("canceled/timer PING history grew the live-waiter allocation")
	}
	if !nc.removeFlushEntry(anchor) || nc.pongs != nil {
		t.Fatal("the final cancellation retained live-waiter backing")
	}
	next := make(chan struct{}, 1)
	completionSendPing(t, nc, next)
	for range 385 {
		nc.processPong()
		requireNoCompletionPong(t, next)
	}
	nc.processPong()
	select {
	case <-next:
	default:
		t.Fatal("compressed history lost the later live waiter's PONG")
	}
}

func TestRequestCompletionPongRebaseReleasesHistoricalAllocation(t *testing.T) {
	nc := ownershipConn(t)
	var waiters []chan struct{}
	for range 64 {
		ch := make(chan struct{}, 1)
		completionSendPing(t, nc, ch)
		waiters = append(waiters, ch)
	}
	captured := nc.pongs
	for _, ch := range waiters[1:] {
		if !nc.removeFlushEntry(ch) {
			t.Fatal("a historical waiter was not removed")
		}
	}
	if cap(nc.pongs) > 2*len(nc.pongs) {
		t.Fatal("the remaining live waiter retained the historical allocation")
	}
	captured[0].ch = make(chan struct{}, 1)
	nc.processPong()
	select {
	case <-waiters[0]:
	default:
		t.Fatal("a retained old allocation still changed the actual live waiter")
	}
	nc.mu.Lock()
	nc.clearPendingFlushCalls()
	nc.mu.Unlock()
	if nc.pongs != nil || nc.pongTail.high != nil || nc.pongTail.small != 0 {
		t.Fatal("connection clearing retained compressed protocol history")
	}
}

func TestRequestCompletionPongGapCarriesAndReleasesBacking(t *testing.T) {
	gap := pongGap{small: ^uint64(0), high: []uint64{^uint64(0), ^uint64(0)}}
	gap.add(&pongGap{small: 1})
	if gap.small != 0 || len(gap.high) != 3 || gap.high[0] != 0 || gap.high[1] != 0 || gap.high[2] != 1 {
		t.Fatal("skipped-position addition lost a multiword carry")
	}
	if !gap.take() || gap.small != ^uint64(0) || len(gap.high) != 2 || gap.high[0] != ^uint64(0) || gap.high[1] != ^uint64(0) {
		t.Fatal("a PONG lost a multiword borrow")
	}
	gap = pongGap{high: make([]uint64, 2, 128)}
	gap.high[0], gap.high[1] = 1, 1
	if !gap.take() || cap(gap.high) > 2*len(gap.high) {
		t.Fatal("a reduced promoted count retained historical limb capacity")
	}
	gap = pongGap{high: make([]uint64, 1, 128)}
	gap.high[0] = 1
	if !gap.take() || gap.small != ^uint64(0) || gap.high != nil {
		t.Fatal("returning to an inline count retained promoted backing")
	}
	gap = pongGap{}
	if gap.take() {
		t.Fatal("zero protocol debt consumed a PONG")
	}
}

func TestRequestCompletionPongCanceledGapCannotWrapIntoAnAnswer(t *testing.T) {
	nc := ownershipConn(t)
	nc.pongTail.small = ^uint64(0)
	a, b := make(chan struct{}, 1), make(chan struct{}, 1)
	completionSendPing(t, nc, a)
	completionSendPing(t, nc, b)
	if !nc.removeFlushEntry(a) {
		t.Fatal("the canceled waiter was not released")
	}
	nc.processPong()
	requireNoCompletionPong(t, b)
	if nc.pongs[0].before.small != ^uint64(0) || nc.pongs[0].before.high != nil {
		t.Fatal("the canceled position or its overflow was lost")
	}
	nc.mu.Lock()
	nc.clearPendingFlushCalls()
	nc.mu.Unlock()
	if _, open := <-b; open {
		t.Fatal("connection clear certified a pending PONG instead of closing its waiter")
	}
}

type completionPingWriter struct{ sent chan struct{} }

func (w completionPingWriter) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "PING\r\n") {
		w.sent <- struct{}{}
	}
	return len(p), nil
}

func TestRequestCompletionPublicFlushesKeepCanceledWirePositions(t *testing.T) {
	for _, form := range []string{"context", "timeout", "timeout_context"} {
		t.Run(form, func(t *testing.T) {
			nc := ownershipConn(t)
			sent := make(chan struct{}, 2)
			nc.bw.w = completionPingWriter{sent: sent}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				switch form {
				case "context":
					done <- nc.FlushWithContext(ctx)
				case "timeout":
					done <- nc.FlushTimeout(100 * time.Millisecond)
				default:
					done <- nc.FlushTimeoutWithContext(ctx, time.Minute)
				}
			}()
			select {
			case <-sent:
			case <-time.After(time.Second):
				t.Fatal("the actual flush did not write its PING")
			}
			cancel()
			want := error(context.Canceled)
			if form == "timeout" {
				want = ErrTimeout
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatalf("flush returned %v, want %v", err, want)
				}
			case <-time.After(time.Second):
				t.Fatal("the actual flush did not end")
			}
			if nc.pongs != nil {
				t.Fatal("a returned flush retained live-waiter backing")
			}
			next := make(chan struct{}, 1)
			completionSendPing(t, nc, next)
			nc.processPong()
			requireNoCompletionPong(t, next)
			nc.processPong()
			select {
			case <-next:
			default:
				t.Fatal("the next flush lost its own PONG")
			}
		})
	}
}

func TestRequestCompletionPongCancellationAndDispatchRace(t *testing.T) {
	nc := ownershipConn(t)
	for range 64 {
		a, b := make(chan struct{}, 1), make(chan struct{}, 1)
		completionSendPing(t, nc, a)
		completionSendPing(t, nc, b)
		start := make(chan struct{})
		removed := make(chan bool, 1)
		dispatched := make(chan struct{})
		go func() { <-start; removed <- nc.removeFlushEntry(a) }()
		go func() { defer close(dispatched); <-start; nc.processPong() }()
		close(start)
		canceled := <-removed
		<-dispatched
		if canceled {
			requireNoCompletionPong(t, a)
		} else {
			select {
			case <-a:
			default:
				t.Fatal("dispatch took ownership without answering the first waiter")
			}
		}
		requireNoCompletionPong(t, b)
		nc.processPong()
		select {
		case <-b:
		default:
			t.Fatal("the cancellation/dispatch race lost the next wire position")
		}
	}
}
