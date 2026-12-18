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
	"math/bits"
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
	// Keep the retry timer local to this call; a process-wide pool can hand a
	// synctest bubble a timer created in another bubble.
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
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

type publishNotSent struct{ cause error }

func (e publishNotSent) Error() string        { return e.cause.Error() }
func (e publishNotSent) Unwrap() error        { return e.cause }
func (e publishNotSent) Is(target error) bool { return target == ErrPublishNotSent }

// PublishMsgWithContext is PublishMsg with cancellation while waiting to start
// its transport write. An in-progress write retains the connection's write
// timeout and is not abandoned to a worker that could publish after return.
// Cancellation before publication also wraps ErrPublishNotSent; native write
// errors do not, even when the native error is a context error.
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
	return nc.publishContext(ctx, msg.Subject, msg.Reply, msg.Reply != _EMPTY_, hdr, msg.Data, true)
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

// ConnectionState is one transport-ordered observation of the connection.
type ConnectionState struct {
	Status     Status
	Reconnects uint64
	MaxPayload int64
	LastError  error
}

// ConnectionStateWithContext waits for the transport lock without leaving a
// reader behind when ctx ends. It performs no transport I/O.
func (nc *Conn) ConnectionStateWithContext(ctx context.Context) (ConnectionState, error) {
	if ctx == nil {
		return ConnectionState{}, ErrInvalidContext
	}
	if nc == nil {
		return ConnectionState{}, ErrInvalidConnection
	}
	if err := nc.lockRequest(ctx); err != nil {
		return ConnectionState{}, err
	}
	defer nc.mu.Unlock()
	return ConnectionState{Status: nc.status, Reconnects: nc.Reconnects,
		MaxPayload: nc.info.MaxPayload, LastError: nc.err}, nil
}

type subscriptionContextOwner struct {
	ctx  context.Context
	done chan struct{}
	next *subscriptionContextOwner
}

func (nc *Conn) finishSubscriptionContext(owner *subscriptionContextOwner) {
	nc.contextMu.Lock()
	defer nc.contextMu.Unlock()
	for at := &nc.contextSubs; *at != nil; at = &(*at).next {
		if *at == owner {
			*at = owner.next
			owner.next = nil
			close(owner.done)
			return
		}
	}
}

// A later JS subscription cannot accumulate a history of canceled watches
// whose context actions still own consumer deletion.
func (nc *Conn) waitSubscriptionCleanup(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		nc.contextMu.Lock()
		var done <-chan struct{}
		for owner := nc.contextSubs; owner != nil; owner = owner.next {
			if owner.ctx.Err() != nil {
				done = owner.done
				break
			}
		}
		nc.contextMu.Unlock()
		if done == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
	}
}

// PONGs carry no token, so canceling a waiter cannot discard its wire position.
// Inline debt avoids allocating per canceled PING; higher words preserve carries.
type pongGap struct {
	small uint64
	high  []uint64
}

type pongWaiter struct {
	ch     chan struct{}
	before pongGap
}

func (g *pongGap) extend(n int) {
	if n <= len(g.high) {
		return
	}
	if n > cap(g.high) {
		// A merge can carry into one more word; avoid copying twice.
		fresh := make([]uint64, n, n+1)
		copy(fresh, g.high)
		g.high = fresh
		return
	}
	old := len(g.high)
	g.high = g.high[:n]
	clear(g.high[old:])
}

func (g *pongGap) compact() {
	for len(g.high) > 0 && g.high[len(g.high)-1] == 0 {
		g.high = g.high[:len(g.high)-1]
	}
	if len(g.high) == 0 {
		g.high = nil
	} else if cap(g.high)-len(g.high) > len(g.high) {
		fresh := make([]uint64, len(g.high))
		copy(fresh, g.high)
		g.high = fresh
	}
}

func (g *pongGap) increment() {
	g.small++
	if g.small != 0 {
		return
	}
	for i := range g.high {
		g.high[i]++
		if g.high[i] != 0 {
			return
		}
	}
	n := len(g.high)
	g.extend(n + 1)
	g.high[n] = 1
}

func (g *pongGap) add(other *pongGap) {
	low, carry := bits.Add64(g.small, other.small, 0)
	g.small = low
	n := max(len(g.high), len(other.high))
	g.extend(n)
	for i := range n {
		var word uint64
		if i < len(other.high) {
			word = other.high[i]
		}
		g.high[i], carry = bits.Add64(g.high[i], word, carry)
	}
	if carry != 0 {
		g.extend(n + 1)
		g.high[n] = carry
	}
	g.compact()
}

func (g *pongGap) take() bool {
	if g.small != 0 {
		g.small--
		return true
	}
	if len(g.high) == 0 {
		return false
	}
	g.small = ^uint64(0)
	for i := range g.high {
		word := g.high[i]
		g.high[i]--
		if word != 0 {
			break
		}
	}
	g.compact()
	return true
}

func (nc *Conn) removePongAt(i int) {
	copy(nc.pongs[i:], nc.pongs[i+1:])
	last := len(nc.pongs) - 1
	nc.pongs[last] = pongWaiter{}
	nc.pongs = nc.pongs[:last]
	if last == 0 {
		nc.pongs = nil
	} else if cap(nc.pongs)-last > last {
		fresh := make([]pongWaiter, last)
		copy(fresh, nc.pongs)
		nc.pongs = fresh
	}
}
