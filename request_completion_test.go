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

func TestRequestCompletionStateCancellationOwnsNoWorker(t *testing.T) {
	nc := ownershipConn(t)
	if _, err := nc.ConnectionStateWithContext(nil); !errors.Is(err, ErrInvalidContext) {
		t.Fatalf("nil context: %v", err)
	}
	if _, err := (*Conn)(nil).ConnectionStateWithContext(t.Context()); !errors.Is(err, ErrInvalidConnection) {
		t.Fatalf("nil connection: %v", err)
	}
	nc.mu.Lock()
	parent, cancel := context.WithCancel(t.Context())
	ctx := &ownershipContext{Context: parent, entered: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := nc.ConnectionStateWithContext(ctx)
		done <- err
	}()
	<-ctx.entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("canceled read: %v", err)
		}
	case <-time.After(time.Second):
		t.Error("state read did not finish while the transport stayed held")
	}
	nc.Reconnects = 7
	nc.err = ErrSlowConsumer
	nc.mu.Unlock()
	state, err := nc.ConnectionStateWithContext(t.Context())
	if err != nil || state.Status != CONNECTED || state.Reconnects != 7 || state.MaxPayload != 16 || state.LastError != ErrSlowConsumer {
		t.Fatalf("state after cancellation: %+v, %v", state, err)
	}
}

func TestRequestCompletionFlushCancellationBeforeSetupIsUnsent(t *testing.T) {
	nc := ownershipConn(t)
	nc.mu.Lock()
	parent, cancel := context.WithTimeout(t.Context(), time.Minute)
	ctx := &ownershipContext{Context: parent, entered: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- nc.FlushWithContext(ctx) }()
	<-ctx.entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("canceled flush: %v", err)
		}
	case <-time.After(time.Second):
		t.Error("flush setup did not finish while the transport stayed held")
	}
	if len(nc.pongs) != 0 || len(nc.bw.bufs) != 0 {
		t.Error("canceled flush setup retained protocol work")
	}
	nc.mu.Unlock()
}

func TestRequestCompletionFlushRemovalDoesNotTakeTransportLock(t *testing.T) {
	nc := ownershipConn(t)
	ch := make(chan struct{}, 1)
	nc.mu.Lock()
	if err := nc.sendPing(ch); err != nil {
		nc.mu.Unlock()
		t.Fatal(err)
	}
	done := make(chan bool, 1)
	go func() { done <- nc.removeFlushEntry(ch) }()
	select {
	case removed := <-done:
		if !removed {
			t.Error("flush waiter was not removed")
		}
	case <-time.After(time.Second):
		t.Error("flush waiter removal waited for the transport lock")
	}
	nc.mu.Unlock()
}

func TestRequestCompletionUnsubscribeJoinsItsContextAction(t *testing.T) {
	nc := ownershipConn(t)
	sub, err := nc.Subscribe("ownership.watch", func(*Msg) {})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	sub.mu.Lock()
	sub.jsi = &jsSub{cancel: cancel}
	sub.mu.Unlock()
	sub.watchContext(ctx)
	done := sub.jsi.contextDone
	if err := sub.Unsubscribe(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	default:
		t.Fatal("Unsubscribe returned before its subscription-context action completed")
	}
	sub.mu.Lock()
	retained := sub.jsi.contextStop != nil || sub.jsi.contextDone != nil || sub.jsi.contextOwner != nil
	sub.mu.Unlock()
	if retained {
		t.Fatal("the completed action retained its context or completion closure")
	}
	if sub.IsValid() {
		t.Fatal("context completion retained local subscription interest")
	}
}

func TestRequestCompletionPongReleasesWaiterStorage(t *testing.T) {
	nc := ownershipConn(t)
	ch := make(chan struct{}, 1)
	completionSendPing(t, nc, ch)
	nc.processPong()
	select {
	case <-ch:
	default:
		t.Fatal("the actual PONG did not answer its waiter")
	}
	if nc.pongs != nil {
		t.Fatal("the last PONG retained queue backing and its completed waiter")
	}
	nc.processPong()
}

func TestRequestCompletionFlushTimeoutContextRefusals(t *testing.T) {
	nc := ownershipConn(t)
	if err := nc.FlushTimeoutWithContext(nil, time.Second); !errors.Is(err, ErrInvalidContext) {
		t.Fatalf("nil flush context: %v", err)
	}
	if err := nc.FlushTimeoutWithContext(t.Context(), 0); !errors.Is(err, ErrBadTimeout) {
		t.Fatalf("zero flush timeout: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := nc.FlushTimeoutWithContext(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled flush: %v", err)
	}
	if len(nc.pongs) != 0 || len(nc.bw.bufs) != 0 {
		t.Fatal("refused flushes retained protocol work")
	}
}

func TestRequestCompletionCanceledWatchActionStaysConnectionOwned(t *testing.T) {
	nc := ownershipConn(t)
	sub, err := nc.Subscribe("ownership.watch", func(*Msg) {})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	sub.mu.Lock()
	sub.jsi = &jsSub{cancel: cancel}
	sub.mu.Unlock()
	sub.watchContext(ctx)
	sub.unsubscribeMu.Lock()
	cancel()
	wait, end := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer end()
	err = nc.waitSubscriptionCleanup(wait)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("cleanup admission while the existing action is held: %v", err)
	}
	nc.contextMu.Lock()
	owned := nc.contextSubs != nil
	nc.contextMu.Unlock()
	if !owned {
		t.Error("the canceled context action lost its connection owner")
	}
	sub.unsubscribeMu.Unlock()
	if err := nc.waitSubscriptionCleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	nc.contextMu.Lock()
	empty := nc.contextSubs == nil
	nc.contextMu.Unlock()
	if !empty {
		t.Fatal("the completed context action retained registry storage")
	}
}

func TestRequestCompletionUnsubscribeJoinsAnOrderedReset(t *testing.T) {
	nc := ownershipConn(t)
	sub, err := nc.Subscribe("ownership.ordered", func(*Msg) {})
	if err != nil {
		t.Fatal(err)
	}
	nc.mu.Lock()
	sub.mu.Lock()
	sub.jsi = &jsSub{ordered: true}
	sub.resetOrderedConsumer(1)
	sub.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- sub.Unsubscribe() }()
	deadline := time.Now().Add(time.Second)
	for sub.IsValid() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if sub.IsValid() {
		nc.mu.Unlock()
		t.Fatal("the ordered subscription kept local interest behind the transport lock")
	}
	select {
	case err := <-done:
		nc.mu.Unlock()
		t.Fatalf("Unsubscribe returned %v while its ordered reset still owned transport work", err)
	case <-time.After(20 * time.Millisecond):
	}
	nc.mu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Unsubscribe did not join the reset after its transport work could finish")
	}
}

type completionCanceledWriter struct {
	cancel context.CancelFunc
}

func (w completionCanceledWriter) Write([]byte) (int, error) {
	w.cancel()
	return 0, context.Canceled
}

func TestRequestCompletionPublishCancellationKeepsNativeWriteAmbiguity(t *testing.T) {
	nc := ownershipConn(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	msg := &Msg{Subject: "ownership.request"}
	err := nc.PublishMsgWithContext(ctx, msg)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrPublishNotSent) {
		t.Fatalf("canceled acquisition: %v", err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	nc.bw.w, nc.bw.limit = completionCanceledWriter{cancel: cancel}, 1
	err = nc.PublishMsgWithContext(ctx, msg)
	if err != context.Canceled || errors.Is(err, ErrPublishNotSent) {
		t.Fatalf("an in-progress native write was relabeled unsent: %v", err)
	}
}

type completionAPIRequest struct {
	subject string
	reply   string
}

type completionAPIWriter struct {
	requests chan completionAPIRequest
}

func (w completionAPIWriter) Write(p []byte) (int, error) {
	for _, line := range strings.Split(string(p), "\r\n") {
		fields := strings.Fields(line)
		if len(fields) == 4 && fields[0] == "PUB" {
			w.requests <- completionAPIRequest{subject: fields[1], reply: fields[2]}
		}
	}
	return len(p), nil
}

func TestRequestCompletionOrderedResetJoinsBothConsumerDeletes(t *testing.T) {
	for _, first := range []string{"old", "new"} {
		t.Run(first, func(t *testing.T) {
			nc := ownershipConn(t)
			nc.info.MaxPayload = 1 << 20
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			legacy, err := nc.JetStream(Context(ctx))
			if err != nil {
				t.Fatal(err)
			}
			sub, err := nc.Subscribe("ownership.ordered", func(*Msg) {})
			if err != nil {
				t.Fatal(err)
			}
			requests := make(chan completionAPIRequest, 8)
			nc.bw.w, nc.bw.limit = completionAPIWriter{requests: requests}, 1
			sub.mu.Lock()
			sub.jsi = &jsSub{js: legacy.(*js), ordered: true, stream: "ownership", consumer: "old", dc: true,
				ccreq: &createConsumerRequest{Config: &ConsumerConfig{}}}
			sub.resetOrderedConsumer(1)
			sub.mu.Unlock()
			take := func() completionAPIRequest {
				t.Helper()
				select {
				case request := <-requests:
					return request
				case <-time.After(time.Second):
					t.Fatal("the reset did not reach its actual consumer API request")
					return completionAPIRequest{}
				}
			}
			var create, old completionAPIRequest
			for range 2 {
				request := take()
				switch {
				case strings.HasPrefix(request.subject, "$JS.API.CONSUMER.CREATE.ownership"):
					create = request
				case request.subject == "$JS.API.CONSUMER.DELETE.ownership.old":
					old = request
				default:
					t.Fatalf("unexpected reset request: %s", request.subject)
				}
			}
			if create.reply == "" || old.reply == "" {
				t.Fatal("the reset did not own both its create and its old-consumer delete")
			}
			done := make(chan error, 1)
			go func() { done <- sub.Unsubscribe() }()
			deadline := time.Now().Add(time.Second)
			for sub.IsValid() && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if sub.IsValid() {
				t.Fatal("unsubscribe did not detach before the pending create completed")
			}
			nc.respHandler(&Msg{Subject: create.reply, Data: []byte(`{"stream_name":"ownership","name":"new","config":{}}`)})
			fresh := take()
			if fresh.subject != "$JS.API.CONSUMER.DELETE.ownership.new" {
				t.Fatalf("the detached reset did not delete its late consumer: %s", fresh.subject)
			}
			deletes := map[string]completionAPIRequest{"old": old, "new": fresh}
			last := "new"
			if first == "new" {
				last = "old"
			}
			nc.respHandler(&Msg{Subject: deletes[first].reply, Data: []byte(`{"success":true}`)})
			select {
			case err := <-done:
				t.Fatalf("unsubscribe returned %v before the %s consumer delete completed", err, last)
			case <-time.After(20 * time.Millisecond):
			}
			nc.respHandler(&Msg{Subject: deletes[last].reply, Data: []byte(`{"success":true}`)})
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("unsubscribe did not finish after both actual consumer deletes")
			}
			if nc.respMap != nil {
				t.Fatal("the completed reset retained a consumer API response owner")
			}
		})
	}
}
