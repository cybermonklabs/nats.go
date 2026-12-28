// Copyright 2012-2026 The NATS Authors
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
// Changed in github.com/cybermonklabs/nats.go, a fork of
// github.com/nats-io/nats.go. NOTICE lists the files that the fork changes.

package nats

////////////////////////////////////////////////////////////////////////////////
// Package scoped specific tests here..
////////////////////////////////////////////////////////////////////////////////

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestJetStreamReconnectErrorCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msg := &Msg{Subject: "events", Data: []byte("pending")}
		called := make(chan struct{}, 1)
		js := &js{
			opts:         &jsOpts{},
			connStatusCh: make(chan Status),
			pafs:         map[string]*pubAckFuture{"pending": {msg: msg}},
		}
		done := js.PublishAsyncComplete()
		js.opts.aecb = func(ctx JetStream, got *Msg, err error) {
			if got != msg || !errors.Is(err, ErrDisconnected) {
				t.Errorf("Unexpected callback: message=%p, error=%v", got, err)
			}
			if pending := ctx.PublishAsyncPending(); pending != 0 {
				t.Errorf("Expected pending publishes to be cleared, got %d", pending)
			}
			select {
			case <-done:
				t.Error("PublishAsyncComplete closed before the error callback returned")
			default:
			}
			called <- struct{}{}
		}
		go js.resetPendingAcksOnReconnect(js.connStatusCh)
		defer func() {
			close(js.connStatusCh)
			synctest.Wait()
		}()
		js.connStatusCh <- RECONNECTING
		synctest.Wait()
		select {
		case <-called:
		default:
			t.Fatal("Reconnect error callback was deferred until shutdown")
		}
		select {
		case <-done:
		default:
			t.Fatal("PublishAsyncComplete was not closed after the error callback returned")
		}
	})
}

func TestJetStreamReconnectWatcherCleanup(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reuse=%v", reuse), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				nc := &Conn{}
				js := &js{nc: nc, opts: &jsOpts{}}
				js.connStatusCh = nc.StatusChanged(RECONNECTING, CLOSED)
				connStatusCh := js.connStatusCh

				// Cleanup can finish before the reconnect watcher starts running.
				js.CleanupPublisher()
				if reuse {
					js.connStatusCh = nc.StatusChanged(RECONNECTING, CLOSED)
					defer js.CleanupPublisher()
				}
				stopped := make(chan struct{})
				go func() {
					js.resetPendingAcksOnReconnect(connStatusCh)
					close(stopped)
				}()
				synctest.Wait()
				select {
				case <-stopped:
				default:
					t.Error("Reconnect watcher did not exit after publisher cleanup")
				}
			})
		})
	}
}

func TestIsWrongLastSeqErr(t *testing.T) {
	// 10164 is the replicated-stream variant of the 10071 "wrong last
	// sequence" CAS conflict; both must be recognized (issue #2097).
	for _, code := range []ErrorCode{JSErrCodeStreamWrongLastSequence, JSErrCodeStreamWrongLastSequenceConstant} {
		if !isWrongLastSeqErr(&APIError{Code: 400, ErrorCode: code}) {
			t.Fatalf("err code %d should be recognized as wrong-last-sequence", code)
		}
	}
	if isWrongLastSeqErr(&APIError{Code: 404, ErrorCode: JSErrCodeStreamNotFound}) {
		t.Fatal("unrelated error code should not be recognized")
	}
}

func TestMapRevisionMismatch(t *testing.T) {
	// Both 10071 and its replicated-stream variant 10164 must map to
	// ErrKeyRevisionMismatch, while preserving the underlying
	// APIError for callers that inspect the code.
	for _, code := range []ErrorCode{JSErrCodeStreamWrongLastSequence, JSErrCodeStreamWrongLastSequenceConstant} {
		err := mapRevisionMismatch(&APIError{Code: 400, ErrorCode: code})
		if !errors.Is(err, ErrKeyRevisionMismatch) {
			t.Fatalf("err code %d should map to ErrKeyRevisionMismatch, got: %v", code, err)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode != code {
			t.Fatalf("underlying APIError (code %d) should be preserved, got: %v", code, err)
		}
	}

	// Unrelated errors pass through untouched.
	other := &APIError{Code: 404, ErrorCode: JSErrCodeStreamNotFound}
	if err := mapRevisionMismatch(other); err != other || errors.Is(err, ErrKeyRevisionMismatch) {
		t.Fatalf("unrelated error should pass through unchanged, got: %v", err)
	}

	if mapRevisionMismatch(nil) != nil {
		t.Fatal("nil should map to nil")
	}
}

func TestJetStreamConvertDirectMsgResponseToMsg(t *testing.T) {
	// This test checks the conversion of a "direct get message" response
	// to a JS message based on the content of specific NATS headers.
	// It is very specific to the order headers retrieval is made in
	// convertDirectGetMsgResponseToMsg(), so it may need adjustment
	// if changes are made there.

	msg := NewMsg("inbox")

	check := func(errTxt string) {
		t.Helper()
		m, err := convertDirectGetMsgResponseToMsg("test", msg)
		if err == nil || !strings.Contains(err.Error(), errTxt) {
			t.Fatalf("Expected error contain %q, got %v", errTxt, err)
		}
		if m != nil {
			t.Fatalf("Expected nil message, got %v", m)
		}
	}

	check("should have headers")

	msg.Header.Set(statusHdr, noMessagesSts)
	check(ErrMsgNotFound.Error())

	msg.Header.Set(statusHdr, reqTimeoutSts)
	check("unable to get message")

	msg.Header.Set(descrHdr, "some error text")
	check("some error text")

	msg.Header.Del(statusHdr)
	msg.Header.Del(descrHdr)
	msg.Header.Set("some", "header")
	check("missing stream")

	msg.Header.Set(JSStream, "test")
	check("missing sequence")

	msg.Header.Set(JSSequence, "abc")
	check("invalid sequence")

	msg.Header.Set(JSSequence, "1")
	check("missing timestamp")

	msg.Header.Set(JSTimeStamp, "aaaaaaaaa bbbbbbbbbbbb cccccccccc ddddddddddd eeeeeeeeee ffffff")
	check("invalid timestamp")

	msg.Header.Set(JSTimeStamp, "2006-01-02 15:04:05.999999999 +0000 UTC")
	check("missing subject")

	msg.Header.Set(JSSubject, "foo")
	r, err := convertDirectGetMsgResponseToMsg("test", msg)
	if err != nil {
		t.Fatalf("Error during convert: %v", err)
	}
	if r.Subject != "foo" {
		t.Fatalf("Expected subject to be 'foo', got %q", r.Subject)
	}
	if r.Sequence != 1 {
		t.Fatalf("Expected sequence to be 1, got %v", r.Sequence)
	}
	if r.Time.UnixNano() != 0xFC4A4D639917BFF {
		t.Fatalf("Invalid timestamp: %v", r.Time.UnixNano())
	}
	if r.Header.Get("some") != "header" {
		t.Fatalf("Wrong header: %v", r.Header)
	}
}

func TestApplyNewSIDUnregisteredSub(t *testing.T) {
	newConn := func() (*Conn, *Subscription) {
		nc := &Conn{subs: make(map[int64]*Subscription)}
		sub := &Subscription{conn: nc}
		nc.ssid++
		sub.sid = nc.ssid
		nc.subs[sub.sid] = sub
		return nc, sub
	}

	t.Run("registered sub is re-keyed", func(t *testing.T) {
		nc, sub := newConn()
		sub.mu.Lock()
		osid, nsid, ok := sub.applyNewSID()
		sub.mu.Unlock()
		if !ok {
			t.Fatal("expected the sid swap to succeed for a registered sub")
		}
		if osid != 1 || nsid != 2 {
			t.Fatalf("expected sids 1 -> 2, got %d -> %d", osid, nsid)
		}
		if sub.sid != nsid || nc.subs[nsid] != sub || len(nc.subs) != 1 {
			t.Fatalf("sub not registered under the new sid only: sid=%d subs=%v", sub.sid, nc.subs)
		}
	})

	t.Run("removed sub is not re-registered", func(t *testing.T) {
		// Simulates removeSub winning the race: the sub was unsubscribed
		// while applyNewSID had released sub.mu.
		nc, sub := newConn()
		delete(nc.subs, sub.sid)
		sub.mu.Lock()
		_, _, ok := sub.applyNewSID()
		sub.mu.Unlock()
		if ok {
			t.Fatal("expected the sid swap to be refused for an unregistered sub")
		}
		if len(nc.subs) != 0 {
			t.Fatalf("unsubscribed sub was resurrected in the subs map: %v", nc.subs)
		}
		if sub.sid != 1 {
			t.Fatalf("sid of an unregistered sub should be untouched, got %d", sub.sid)
		}
	})

	t.Run("closed connection does not panic", func(t *testing.T) {
		// close() sets nc.subs to nil, and writing to a nil map panics.
		nc, sub := newConn()
		nc.subs = nil
		sub.mu.Lock()
		_, _, ok := sub.applyNewSID()
		sub.mu.Unlock()
		if ok {
			t.Fatal("expected the sid swap to be refused on a closed connection")
		}
	})
}

func TestRewireOrderedSub(t *testing.T) {
	const osid, nsid, deliver, maxStr = 1, 2, "_INBOX.new", "5"
	newConn := func() (*Conn, *Subscription) {
		// A writer with a large limit never flushes, so the protocol lines
		// stay in bufs for inspection.
		nc := &Conn{subs: make(map[int64]*Subscription), bw: &natsWriter{limit: 1 << 20}}
		sub := &Subscription{conn: nc, sid: nsid}
		nc.ssid = nsid
		nc.subs[nsid] = sub
		return nc, sub
	}
	unsubOld := fmt.Sprintf(unsubProto, osid, _EMPTY_)
	subNew := fmt.Sprintf(subProto, deliver, _EMPTY_, nsid)
	unsubMax := fmt.Sprintf(unsubProto, nsid, maxStr)

	t.Run("registered sub is moved to the new sid", func(t *testing.T) {
		nc, sub := newConn()
		if !nc.rewireOrderedSub(sub, osid, nsid, deliver, maxStr) {
			t.Fatal("expected the rewire to proceed for a registered sub")
		}
		if got, want := string(nc.bw.bufs), unsubOld+subNew+unsubMax; got != want {
			t.Fatalf("unexpected protocol:\n got %q\nwant %q", got, want)
		}
	})

	t.Run("removed sub only gets the old sid unsubscribed", func(t *testing.T) {
		// Simulates Unsubscribe landing between applyNewSID and the
		// goroutine that sends the protocol: it removed the sub under the
		// new sid, so no interest (nor consumer) must be created for it.
		nc, sub := newConn()
		delete(nc.subs, nsid)
		if nc.rewireOrderedSub(sub, osid, nsid, deliver, maxStr) {
			t.Fatal("expected the rewire to be refused for an unregistered sub")
		}
		if got, want := string(nc.bw.bufs), unsubOld; got != want {
			t.Fatalf("unexpected protocol:\n got %q\nwant %q", got, want)
		}
	})

	t.Run("draining sub only gets the old sid unsubscribed", func(t *testing.T) {
		// A draining sub stays in nc.subs until the drain completes, and it
		// is then removed without an UNSUB, so subscribing the new sid would
		// leave interest on the server for the life of the connection.
		nc, sub := newConn()
		sub.draining = true
		if nc.rewireOrderedSub(sub, osid, nsid, deliver, maxStr) {
			t.Fatal("expected the rewire to be refused for a draining sub")
		}
		if got, want := string(nc.bw.bufs), unsubOld; got != want {
			t.Fatalf("unexpected protocol:\n got %q\nwant %q", got, want)
		}
	})

	t.Run("closed connection only gets the old sid unsubscribed", func(t *testing.T) {
		nc, sub := newConn()
		nc.subs = nil
		if nc.rewireOrderedSub(sub, osid, nsid, deliver, maxStr) {
			t.Fatal("expected the rewire to be refused on a closed connection")
		}
		if got, want := string(nc.bw.bufs), unsubOld; got != want {
			t.Fatalf("unexpected protocol:\n got %q\nwant %q", got, want)
		}
	})
}

type fetchFrame struct {
	subject, reply string
	err            error
}

// newFetchConn returns a connected pull subscription whose connection writes
// each publish at once to a protocol peer. The peer reports each PUB it gets.
func newFetchConn(t *testing.T) (*Conn, *Subscription, <-chan fetchFrame) {
	t.Helper()
	client, peer := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		peer.Close()
	})
	u, err := url.Parse(DefaultURL)
	if err != nil {
		t.Fatal(err)
	}
	nc := &Conn{Opts: GetDefaultOptions(), conn: client, current: &Server{URL: u}, status: RECONNECTING}
	nc.setup()
	nc.newReaderWriter()
	nc.bindToNewConn()
	nc.info.MaxPayload = 1 << 20
	nc.ps = &parseState{}
	jsi := &jsSub{js: &js{nc: nc, opts: &jsOpts{wait: 5 * time.Second}}, pull: true, nms: "$JS.API.CONSUMER.MSG.NEXT.S.C", deliver: "_INBOX.fetch.*"}
	sub, err := nc.subscribe(jsi.deliver, "", nil, make(chan *Msg, 8), nil, true, jsi)
	if err != nil {
		t.Fatal(err)
	}
	nc.status = CONNECTED
	nc.bw.limit = 1
	frames := make(chan fetchFrame, 16)
	go func() {
		defer close(frames)
		r := bufio.NewReader(peer)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			fields := strings.Fields(line)
			if len(fields) != 4 || fields[0] != "PUB" {
				frames <- fetchFrame{err: fmt.Errorf("unexpected protocol %q", line)}
				return
			}
			size, err := strconv.Atoi(fields[3])
			if err == nil {
				_, err = io.CopyN(io.Discard, r, int64(size)+2)
			}
			if err != nil {
				frames <- fetchFrame{err: fmt.Errorf("read the payload of %q: %w", line, err)}
				return
			}
			frames <- fetchFrame{subject: fields[1], reply: fields[2]}
		}
	}()
	return nc, sub, frames
}

// awaitAtConnectionLock returns once a goroutine whose stack holds fn waits
// for the connection lock.
func awaitAtConnectionLock(t *testing.T, fn string) {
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
			if strings.Contains(trace, fn) && strings.Contains(trace, "(*RWMutex).Lock(") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not wait for the connection lock within 5s", fn)
		}
		runtime.Gosched()
	}
}

// TestLegacyFetchIgnoresAReconnectThatHeldItsRegistration checks that a legacy
// fetch that starts while a reconnect holds the connection lock registers its
// status listener after that reconnect. The reconnect's CONNECTED event then
// does not reach the listener, and the healthy fetch returns its message
// instead of ErrFetchDisconnected.
func TestLegacyFetchIgnoresAReconnectThatHeldItsRegistration(t *testing.T) {
	for _, fetch := range []string{"Fetch", "FetchBatch"} {
		t.Run(fetch, func(t *testing.T) {
			nc, sub, frames := newFetchConn(t)
			nc.mu.Lock()
			unlock := sync.OnceFunc(nc.mu.Unlock)
			t.Cleanup(unlock)
			nc.changeConnStatus(RECONNECTING)
			result := make(chan readResult[[]*Msg], 1)
			go func() {
				var r readResult[[]*Msg]
				if fetch == "Fetch" {
					r.value, r.err = sub.Fetch(1, MaxWait(5*time.Second))
				} else if mb, err := sub.FetchBatch(1, MaxWait(5*time.Second)); err != nil {
					r.err = err
				} else {
					for msg := range mb.Messages() {
						r.value = append(r.value, msg)
					}
					r.err = mb.Error()
				}
				result <- r
			}()
			awaitAtConnectionLock(t, "(*Subscription)."+fetch+"(")
			nc.changeConnStatus(CONNECTED)
			// A listener registered before the reconnect ended has its
			// CONNECTED event now; waiting for the fetch to drop it makes the
			// fetch's cancellation certain before the fetch can publish.
			deadline := time.Now().Add(5 * time.Second)
			for registeredListeners(nc) != 0 {
				if time.Now().After(deadline) {
					t.Fatal("the fetch kept a status listener registered during the reconnect")
				}
				runtime.Gosched()
			}
			unlock()

			var frame fetchFrame
			select {
			case frame = <-frames:
			case <-time.After(5 * time.Second):
				t.Fatal("the fetch sent no pull request")
			}
			if frame.err != nil {
				t.Fatal(frame.err)
			}
			if frame.subject != sub.jsi.nms {
				t.Fatalf("the fetch published to %q, want %q", frame.subject, sub.jsi.nms)
			}
			if err := nc.parse(fmt.Appendf(nil, "MSG %s %d $JS.ACK.S.C.1.1.1.1.0 7\r\npayload\r\n", frame.reply, sub.sid)); err != nil {
				t.Fatal(err)
			}
			select {
			case r := <-result:
				if r.err != nil || len(r.value) != 1 || string(r.value[0].Data) != "payload" {
					t.Fatalf("the fetch returned (%v, %v), want the stream message", r.value, r.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the fetch did not return within 5s of its message")
			}
		})
	}
}
