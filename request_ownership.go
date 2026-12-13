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
	"fmt"
	"time"
)

// Counting insertions since allocation bounds tombstones as well as live keys.
// Rebuilding temporarily owns both backing maps, independently of runtime pruning.
func registryRebase[K comparable, V any](m map[K]V, inserts *int) map[K]V {
	if len(m) == 0 {
		*inserts = 0
		return nil
	}
	if *inserts-len(m) <= len(m) {
		return m
	}
	fresh := make(map[K]V, len(m))
	for k, v := range m {
		fresh[k] = v
	}
	*inserts = len(fresh)
	return fresh
}

func registryInsert[K comparable, V any](m map[K]V, inserts *int, k K, v V) map[K]V {
	if m == nil {
		m = make(map[K]V)
	}
	if _, exists := m[k]; !exists {
		if *inserts == int(^uint(0)>>1) {
			fresh := make(map[K]V, len(m))
			for key, value := range m {
				fresh[key] = value
			}
			m, *inserts = fresh, len(fresh)
		}
		*inserts = *inserts + 1
	}
	m[k] = v
	return registryRebase(m, inserts)
}

func registryRemove[K comparable, V any](m map[K]V, inserts *int, k K) map[K]V {
	delete(m, k)
	return registryRebase(m, inserts)
}

// A canceled lock acquisition never leaves a worker that can send later.
func (nc *Conn) lockRequest(ctx context.Context) error {
	if ctx.Done() == nil {
		nc.mu.Lock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if nc.mu.TryLock() {
		if err := ctx.Err(); err != nil {
			nc.mu.Unlock()
			return err
		}
		return nil
	}
	timer := globalTimerPool.Get(time.Millisecond)
	defer globalTimerPool.Put(timer)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if err := ctx.Err(); err != nil {
				return err
			}
			if nc.mu.TryLock() {
				if err := ctx.Err(); err != nil {
					nc.mu.Unlock()
					return err
				}
				return nil
			}
			timer.Reset(time.Millisecond)
		}
	}
}

func (nc *Conn) cancelResponse(token string, expected chan *Msg) {
	nc.respMu.Lock()
	if nc.respMap[token] == expected {
		nc.respMap = registryRemove(nc.respMap, &nc.respInserts, token)
	}
	nc.respMu.Unlock()
}

func (nc *Conn) responseClosedError() error {
	nc.respMu.Lock()
	closed := nc.respClosed
	nc.respMu.Unlock()
	if closed {
		return ErrConnectionClosed
	}
	return ErrDisconnected
}

type statusListenerSet struct {
	channels map[chan Status]struct{}
	inserts  int
}

type pendingUnsubscribe struct {
	sid  int64
	next *pendingUnsubscribe
}

func (nc *Conn) setRegistryStatus(status Status) {
	nc.subsMu.Lock()
	nc.subsStatus = status
	if status != CONNECTED && status != DRAINING_SUBS && status != DRAINING_PUBS {
		nc.unsubHead, nc.unsubTail = nil, nil
		nc.unsubFlight, nc.unsubFlightTail = nil, nil
	}
	nc.subsMu.Unlock()
}

func (nc *Conn) detachSubscription(sub *Subscription, closed bool) error {
	nc.subsMu.Lock()
	if nc.subsStatus == CLOSED {
		nc.subsMu.Unlock()
		return ErrConnectionClosed
	}
	if closed {
		nc.subsMu.Unlock()
		return ErrBadSubscription
	}
	if nc.subsStatus == DRAINING_SUBS || nc.subsStatus == DRAINING_PUBS {
		nc.subsMu.Unlock()
		return ErrConnectionDraining
	}
	if nc.subs[sub.sid] != sub {
		nc.subsMu.Unlock()
		return nil
	}
	sid := sub.sid
	nc.subs = registryRemove(nc.subs, &nc.subInserts, sid)
	if nc.subsStatus == CONNECTED {
		pending := &pendingUnsubscribe{sid: sid}
		if nc.unsubTail == nil {
			nc.unsubHead = pending
		} else {
			nc.unsubTail.next = pending
		}
		nc.unsubTail = pending
	}
	nc.subsMu.Unlock()
	nc.releaseSubscription(sub)
	select {
	case nc.fch <- struct{}{}:
	default:
	}
	return nil
}

// Transport operations drain this list before admitting another subscription.
// Detachment during a write can therefore add only preexisting subscriptions,
// not an unbounded history of subscriptions created behind the writer.
func (nc *Conn) flushUnsubscribes() error {
	nc.subsMu.RLock()
	inFlight := nc.unsubFlight != nil
	nc.subsMu.RUnlock()
	if inFlight && nc.bw.pending == nil {
		if err := nc.bw.flush(); err != nil {
			return err
		}
	}
	for {
		nc.subsMu.Lock()
		pending, tail := nc.unsubHead, nc.unsubTail
		nc.unsubHead, nc.unsubTail = nil, nil
		nc.subsMu.Unlock()
		if pending == nil {
			return nil
		}
		for pending != nil {
			next := pending.next
			pending.next = nil
			nc.subsMu.Lock()
			if nc.unsubFlightTail == nil {
				nc.unsubFlight = pending
			} else {
				nc.unsubFlightTail.next = pending
			}
			nc.unsubFlightTail = pending
			nc.subsMu.Unlock()
			if err := nc.bw.appendString(fmt.Sprintf(unsubProto, pending.sid, _EMPTY_)); err != nil {
				if next != nil {
					nc.subsMu.Lock()
					tail.next = nc.unsubHead
					nc.unsubHead = next
					if nc.unsubTail == nil {
						nc.unsubTail = tail
					}
					nc.subsMu.Unlock()
				}
				return err
			}
			pending = next
		}
	}
}

// The writer owns serialized SIDs until its write succeeds, not merely until
// their bytes enter its buffer. Retrying an UNSUB cannot recreate interest.
func (nc *Conn) completeUnsubscribes(err error) {
	nc.subsMu.Lock()
	if err != nil && nc.unsubFlight != nil {
		nc.unsubFlightTail.next = nc.unsubHead
		nc.unsubHead = nc.unsubFlight
		if nc.unsubTail == nil {
			nc.unsubTail = nc.unsubFlightTail
		}
	}
	nc.unsubFlight, nc.unsubFlightTail = nil, nil
	nc.subsMu.Unlock()
}

func (nc *Conn) releaseAllSubscriptions() {
	nc.subsMu.Lock()
	subs := nc.subs
	nc.subs, nc.subInserts = nil, 0
	nc.subsMu.Unlock()
	for sid, sub := range subs {
		delete(subs, sid)
		sub.mu.Lock()
		sub.connClosed = true
		sub.mu.Unlock()
		nc.releaseSubscription(sub)
	}
}

// PublishMsgWithContext is PublishMsg with cancellation while waiting to start
// its transport write. An in-progress write retains the connection's write
// timeout and is not abandoned to a worker that could publish after return.
func (nc *Conn) PublishMsgWithContext(ctx context.Context, msg *Msg) error {
	if msg == nil {
		return ErrInvalidMsg
	}
	if ctx == nil {
		return ErrInvalidContext
	}
	hdr, err := msg.headerBytes()
	if err != nil {
		return err
	}
	return nc.publishContext(ctx, msg.Subject, msg.Reply, msg.Reply != _EMPTY_, hdr, msg.Data)
}

// SubscribeSyncWithContext is SubscribeSync with cancellation of setup alone.
// Once returned, the subscription lives until Unsubscribe, Drain, or connection
// close, independently of ctx.
func (nc *Conn) SubscribeSyncWithContext(ctx context.Context, subject string) (*Subscription, error) {
	if ctx == nil {
		return nil, ErrInvalidContext
	}
	if nc == nil {
		return nil, ErrInvalidConnection
	}
	if err := nc.lockRequest(ctx); err != nil {
		return nil, err
	}
	defer nc.mu.Unlock()
	ch := make(chan *Msg, nc.Opts.SubChanLen)
	var errCh chan error
	if nc.Opts.PermissionErrOnSubscribe {
		errCh = make(chan error, 100)
	}
	return nc.subscribeLockedContext(ctx, subject, _EMPTY_, nil, ch, errCh, true, nil)
}

// ChanSubscribeWithContext is ChanSubscribe with cancellation of setup alone.
// Cancellation after success does not unsubscribe or close the caller's channel.
func (nc *Conn) ChanSubscribeWithContext(ctx context.Context, subject string, ch chan *Msg) (*Subscription, error) {
	if ctx == nil {
		return nil, ErrInvalidContext
	}
	if nc == nil {
		return nil, ErrInvalidConnection
	}
	return nc.subscribeContext(ctx, subject, _EMPTY_, nil, ch, nil, false, nil)
}

func (nc *Conn) subscribeContext(ctx context.Context, subject, queue string, cb MsgHandler, ch chan *Msg, errCh chan error, isSync bool, js *jsSub) (*Subscription, error) {
	if ctx == nil {
		return nc.subscribe(subject, queue, cb, ch, errCh, isSync, js)
	}
	if nc == nil {
		return nil, ErrInvalidConnection
	}
	if err := nc.lockRequest(ctx); err != nil {
		return nil, err
	}
	defer nc.mu.Unlock()
	return nc.subscribeLockedContext(ctx, subject, queue, cb, ch, errCh, isSync, js)
}
