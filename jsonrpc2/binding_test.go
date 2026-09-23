// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The tests in this file pin the LSP binding's connection contract
// (docs/specs/binding.md): framing, ids and cancellation, the connection's
// end, and the split call. They drive a connection under test against a raw,
// header-framed peer that reads and writes frames byte for byte.

// waitFor bounds every wait in these tests.
const waitFor = 5 * time.Second

// rawPeer is the far end of a header-framed pipe. It reads every frame the
// connection under test writes into frames, in wire order, and writes frames
// verbatim.
type rawPeer struct {
	t      *testing.T
	conn   net.Conn
	frames chan []byte
}

// newRawPeer returns a connection under test (not yet started) and the raw
// peer at the other end of its transport. transport, when non-nil, wraps the
// connection's end of the pipe.
func newRawPeer(t *testing.T, transport func(net.Conn) io.ReadWriteCloser, opts ...Option) (*conn, *rawPeer) {
	t.Helper()
	a, b := net.Pipe()
	var rwc io.ReadWriteCloser = a
	if transport != nil {
		rwc = transport(a)
	}
	c := NewConn(NewHeaderStream(rwc), opts...).(*conn)
	p := &rawPeer{t: t, conn: b, frames: make(chan []byte, 64)}
	go func() {
		s := NewHeaderStream(b).(*headerStream)
		for {
			frame, _, err := s.ReadFrame(context.Background())
			if err != nil {
				close(p.frames)
				return
			}
			p.frames <- bytes.Clone(frame)
		}
	}()
	t.Cleanup(func() {
		_ = b.Close()
		_ = c.Close()
	})
	return c, p
}

// send writes body as one frame. It runs on its own goroutine, since a
// synchronous pipe blocks the writer until the connection reads.
func (p *rawPeer) send(body string) {
	go func() {
		_, _ = p.conn.Write([]byte("Content-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body))
	}()
}

// next returns the next frame the connection wrote.
func (p *rawPeer) next() []byte {
	p.t.Helper()
	select {
	case f, ok := <-p.frames:
		if !ok {
			p.t.Fatal("the connection's transport ended before the expected frame")
		}
		return f
	case <-time.After(waitFor):
		p.t.Fatal("no frame written")
		return nil
	}
}

// none asserts that the connection writes no frame within d.
func (p *rawPeer) none(d time.Duration) {
	p.t.Helper()
	select {
	case f, ok := <-p.frames:
		if ok {
			p.t.Fatalf("unexpected frame %s", f)
		}
	case <-time.After(d):
	}
}

// wireMsg is a decoded frame body.
type wireMsg struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int64  `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func decodeWire(t *testing.T, frame []byte) wireMsg {
	t.Helper()
	var m wireMsg
	if err := json.Unmarshal(frame, &m); err != nil {
		t.Fatalf("frame %s: %v", frame, err)
	}
	return m
}

// awaitDone fails the test unless ch closes in time.
func awaitDone(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitFor):
		t.Fatalf("%s did not happen", what)
	}
}

// writeLog records every transport Write as its own entry.
type writeLog struct {
	mu     sync.Mutex
	writes [][]byte
}

func (w *writeLog) Read([]byte) (int, error) { return 0, io.EOF }

func (w *writeLog) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.writes = append(w.writes, bytes.Clone(p))
	w.mu.Unlock()
	return len(p), nil
}

func (w *writeLog) Close() error { return nil }

var headerOnly = regexp.MustCompile(`^Content-Length: ([0-9]+)\r\n\r\n`)

// INV-A: every frame the header framer writes, on every write path, is one
// Write of exactly "Content-Length: <n>\r\n\r\n" and n body bytes; the header
// carries no other field.
func TestHeaderStreamWritesOnlyContentLength(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var log writeLog
	s := NewHeaderStream(&log)
	fw := s.(frameWriter)
	fs := s.(frameStream)

	writes := []func() error{
		func() error { _, err := s.Write(ctx, NewCall(NewNumberID(1), "m", raw(`{"a":1}`))); return err },
		func() error { _, err := s.Write(ctx, NewNotification("n", nil)); return err },
		func() error { _, err := s.Write(ctx, NewResponse(NewStringID("x"), raw(`[1]`), nil)); return err },
		func() error { _, err := fw.writeCall(ctx, NewNumberID(2), "m", raw(`{}`)); return err },
		func() error { _, err := fw.writeNotification(ctx, "n", raw(`{"b":2}`)); return err },
		func() error { _, err := fw.writeResponse(ctx, NewNumberID(3), nil, ErrInternal); return err },
		func() error {
			_, err := fs.WriteFrame(ctx, []byte(`[{"jsonrpc":"2.0","id":4,"result":null}]`))
			return err
		},
	}
	for i, w := range writes {
		if err := w(); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if len(log.writes) != len(writes) {
		t.Fatalf("transport Writes = %d, want one per frame (%d)", len(log.writes), len(writes))
	}
	for i, frame := range log.writes {
		m := headerOnly.FindSubmatch(frame)
		if m == nil {
			t.Fatalf("frame %d header is not exactly Content-Length: %q", i, frame)
		}
		n, _ := strconv.Atoi(string(m[1]))
		if body := frame[len(m[0]):]; len(body) != n || !json.Valid(body) {
			t.Fatalf("frame %d body = %q (%d bytes), declared %d", i, body, len(body), n)
		}
	}
}

// INV-C: a line without a colon is ErrInvalidHeader even when the header block
// carries a valid Content-Length.
func TestHeaderStreamLineWithoutColonIsInvalid(t *testing.T) {
	t.Parallel()
	for name, header := range map[string]string{
		"after the length":  "Content-Length: 2\r\nbogus\r\n\r\n{}",
		"before the length": "bogus\r\nContent-Length: 2\r\n\r\n{}",
		"bare line end":     "Content-Length: 2\nbogus\n\n{}",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := NewHeaderStream(readOnly(header)).(*headerStream)
			if _, _, err := s.ReadFrame(t.Context()); !errors.Is(err, ErrInvalidHeader) {
				t.Fatalf("ReadFrame err = %v, want ErrInvalidHeader", err)
			}
		})
	}
}

// readOnly is a transport that reads s and then ends.
func readOnly(s string) io.ReadWriteCloser {
	return struct {
		io.Reader
		io.Writer
		io.Closer
	}{strings.NewReader(s), io.Discard, io.NopCloser(nil)}
}

// countingReader serves n bytes of 'a' and counts what is read from it.
type countingReader struct {
	left int
	read atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.left)
	for i := range n {
		p[i] = 'a'
	}
	r.left -= n
	r.read.Add(int64(n))
	return n, nil
}

// INV-C: a header line longer than 8 KiB (its line end included) is
// ErrInvalidHeader, reached without buffering more than the bound; a line of
// exactly 8 KiB is read.
func TestHeaderStreamLineLengthBounded(t *testing.T) {
	t.Parallel()

	pad := func(total int) string {
		const prefix = "X-Pad: "
		return prefix + strings.Repeat("p", total-len(prefix)-2) + "\r\n"
	}
	t.Run("a line of exactly the bound is read", func(t *testing.T) {
		t.Parallel()
		s := NewHeaderStream(readOnly(pad(8192) + "Content-Length: 2\r\n\r\n{}")).(*headerStream)
		body, _, err := s.ReadFrame(t.Context())
		if err != nil || string(body) != "{}" {
			t.Fatalf("ReadFrame = %q, %v; want {}", body, err)
		}
	})
	t.Run("a line one byte over the bound is invalid", func(t *testing.T) {
		t.Parallel()
		s := NewHeaderStream(readOnly(pad(8193) + "Content-Length: 2\r\n\r\n{}")).(*headerStream)
		if _, _, err := s.ReadFrame(t.Context()); !errors.Is(err, ErrInvalidHeader) {
			t.Fatalf("ReadFrame err = %v, want ErrInvalidHeader", err)
		}
	})
	t.Run("a line that never ends stops at the bound", func(t *testing.T) {
		t.Parallel()
		src := &countingReader{left: 1 << 20}
		s := NewHeaderStream(struct {
			io.Reader
			io.Writer
			io.Closer
		}{src, io.Discard, io.NopCloser(nil)}).(*headerStream)
		if _, _, err := s.ReadFrame(t.Context()); !errors.Is(err, ErrInvalidHeader) {
			t.Fatalf("ReadFrame err = %v, want ErrInvalidHeader", err)
		}
		// The reader's own buffer (4 KiB) may read ahead of the line; nothing
		// beyond the bound plus that buffer is consumed.
		if got := src.read.Load(); got > maxHeaderLine+4096 {
			t.Fatalf("read %d bytes of an endless line, want at most %d", got, maxHeaderLine+4096)
		}
	})
}

// INV-E: a well-framed body that is not one JSON-RPC message is answered with a
// null-id error and skipped; it resolves no pending call even when it names the
// call's id, and the connection goes on with the next frame.
func TestMalformedBodyAnsweredAndSkipped(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body string
		code Code
	}{
		"truncated reply":          {`{"jsonrpc":"2.0","id":1,"result":`, ParseError},
		"trailing content":         {`{"jsonrpc":"2.0","id":1,"result":1} x`, ParseError},
		"not json":                 {`hello`, ParseError},
		"malformed batch array":    {`[{"jsonrpc":"2.0","id":1,"result":1},`, ParseError},
		"not an object":            {`42`, InvalidRequest},
		"a string":                 {`"id"`, InvalidRequest},
		"missing jsonrpc":          {`{"id":1,"result":1}`, InvalidRequest},
		"wrong jsonrpc":            {`{"jsonrpc":"1.0","id":1,"result":1}`, InvalidRequest},
		"method beside result":     {`{"jsonrpc":"2.0","id":1,"method":"m","result":1}`, InvalidRequest},
		"method beside error":      {`{"jsonrpc":"2.0","id":1,"method":"m","error":{"code":1,"message":"x"}}`, InvalidRequest},
		"result beside error":      {`{"jsonrpc":"2.0","id":1,"result":1,"error":{"code":1,"message":"x"}}`, InvalidRequest},
		"neither result nor error": {`{"jsonrpc":"2.0","id":1}`, InvalidRequest},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, peer := newRawPeer(t, nil)
			c.Go(t.Context(), MethodNotFoundHandler)

			p, err := c.Send(t.Context(), "m", nil)
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			if m := decodeWire(t, peer.next()); string(m.ID) != "1" {
				t.Fatalf("call id = %s, want 1", m.ID)
			}

			peer.send(tc.body)
			m := decodeWire(t, peer.next())
			if string(m.ID) != "null" || m.Error == nil || Code(m.Error.Code) != tc.code {
				t.Fatalf("answer = %+v (id %s), want a null-id error with code %d", m.Error, m.ID, tc.code)
			}
			// The answer is written by the read loop before it reads on, so a
			// resolution by the malformed body would already have happened.
			select {
			case <-p.Done():
				t.Fatal("the malformed body resolved the pending call")
			default:
			}

			peer.send(`{"jsonrpc":"2.0","id":1,"result":"ok"}`)
			var got string
			ctx, cancel := context.WithTimeout(t.Context(), waitFor)
			defer cancel()
			if err := p.Await(ctx, &got); err != nil || got != "ok" {
				t.Fatalf("Await = %q, %v; want ok after the malformed body", got, err)
			}
		})
	}
}

// INV-E: a response inside a batch resolves its call as a single response
// would, and contributes nothing to the batch's answer.
func TestBatchReplyResolvesItsCall(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()

	first, err := c.Send(ctx, "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`[{"jsonrpc":"2.0","id":1,"result":"one"}]`)
	var got string
	if err := first.Await(ctx, &got); err != nil || got != "one" {
		t.Fatalf("Await = %q, %v; want one", got, err)
	}

	second, err := c.Send(ctx, "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`[{"jsonrpc":"2.0","id":2,"result":"two"},{"jsonrpc":"2.0","id":"q","method":"unknown"}]`)
	if err := second.Await(ctx, &got); err != nil || got != "two" {
		t.Fatalf("Await = %q, %v; want two", got, err)
	}
	// The only answer is the array holding the call member's answer: the
	// all-reply batch before it was answered with nothing.
	answer := peer.next()
	var arr []wireMsg
	if err := json.Unmarshal(answer, &arr); err != nil || len(arr) != 1 || string(arr[0].ID) != `"q"` {
		t.Fatalf("batch answer = %s, want one member answering id q", answer)
	}
	if arr[0].Error == nil || Code(arr[0].Error.Code) != MethodNotFound {
		t.Fatalf("batch answer member = %s, want MethodNotFound", answer)
	}

	// A member carrying a method beside its result is no response: it is
	// answered InvalidRequest and resolves nothing.
	third, err := c.Send(ctx, "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`[{"jsonrpc":"2.0","id":3,"method":"m","result":"bad"}]`)
	answer = peer.next()
	if err := json.Unmarshal(answer, &arr); err != nil || len(arr) != 1 || string(arr[0].ID) != "null" ||
		arr[0].Error == nil || Code(arr[0].Error.Code) != InvalidRequest {
		t.Fatalf("batch answer = %s, want one null-id InvalidRequest", answer)
	}
	select {
	case <-third.Done():
		t.Fatal("a malformed batch member resolved the pending call")
	default:
	}
}

// INV-E: batch members are dispatched in array order.
func TestBatchMembersDispatchedInArrayOrder(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	var (
		mu    sync.Mutex
		order []string
	)
	c.Go(t.Context(), func(_ context.Context, req *Request) (any, error) {
		mu.Lock()
		order = append(order, req.Method())
		mu.Unlock()
		return nil, nil
	})
	var members []string
	var want []string
	for i := range 8 {
		m := "n" + strconv.Itoa(i)
		want = append(want, m)
		members = append(members, `{"jsonrpc":"2.0","method":"`+m+`"}`)
	}
	want = append(want, "last")
	members = append(members, `{"jsonrpc":"2.0","id":1,"method":"last"}`)
	peer.send("[" + strings.Join(members, ",") + "]")
	peer.next() // the answer to the final call: every member has run
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("members handled in order %v, want %v", order, want)
	}
}

// INV-E, INV-L: a framing error ends the connection, and every call awaiting a
// response returns the error that ended it.
func TestFramingErrorDrainsPendingCalls(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()

	p, err := c.Send(ctx, "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	go func() { _, _ = peer.conn.Write([]byte("Content-Length: nope\r\n\r\n{}")) }()
	if err := p.Await(ctx, nil); !errors.Is(err, ErrInvalidHeader) {
		t.Fatalf("Await = %v, want ErrInvalidHeader", err)
	}
	awaitDone(t, c.Done(), "the connection's end")
	if !errors.Is(c.Err(), ErrInvalidHeader) {
		t.Fatalf("Err = %v, want ErrInvalidHeader", c.Err())
	}
}

// INV-F: calls made one after another from one goroutine carry ids counting up
// from 1, in wire order.
func TestSequentialCallsCarryIncreasingIDsInWireOrder(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)
	for i := 1; i <= 6; i++ {
		p, err := c.Send(t.Context(), "m", nil)
		if err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
		if n, _ := p.ID().Number(); n != int64(i) {
			t.Fatalf("Send %d reported id %d", i, n)
		}
	}
	for i := 1; i <= 6; i++ {
		if m := decodeWire(t, peer.next()); string(m.ID) != strconv.Itoa(i) {
			t.Fatalf("frame %d carries id %s, want %d", i, m.ID, i)
		}
	}
}

// INV-N, INV-L: ids lie in the LSP integer range; the connection whose next id
// would pass it ends with ErrIDsExhausted instead of allocating it.
func TestIDExhaustionEndsConnection(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)
	c.seq.Store(MaxID - 1)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()

	last, err := c.Send(ctx, "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if n, _ := last.ID().Number(); n != MaxID {
		t.Fatalf("last id = %d, want %d", n, MaxID)
	}
	if m := decodeWire(t, peer.next()); string(m.ID) != strconv.Itoa(MaxID) {
		t.Fatalf("frame id = %s, want %d", m.ID, MaxID)
	}

	if p, err := c.Send(ctx, "m", nil); !errors.Is(err, ErrIDsExhausted) || p != nil {
		t.Fatalf("Send past MaxID = %v, %v; want ErrIDsExhausted and nothing to await", p, err)
	}
	if err := last.Await(ctx, nil); !errors.Is(err, ErrIDsExhausted) {
		t.Fatalf("pending call = %v, want ErrIDsExhausted", err)
	}
	awaitDone(t, c.Done(), "the connection's end")
	if !errors.Is(c.Err(), ErrIDsExhausted) {
		t.Fatalf("Err = %v, want ErrIDsExhausted", c.Err())
	}
	peer.none(50 * time.Millisecond)
}

// holdTransport is a transport whose writes can be held and made to fail.
type holdTransport struct {
	net.Conn
	mu      sync.Mutex
	hold    chan struct{} // non-nil: writes wait for it to close
	entered chan struct{} // receives once per held write
	fail    error         // non-nil: writes fail with it
	after   func()        // non-nil: runs after each successful write
}

func (h *holdTransport) Write(p []byte) (int, error) {
	h.mu.Lock()
	hold, fail := h.hold, h.fail
	h.mu.Unlock()
	if hold != nil {
		select {
		case h.entered <- struct{}{}:
		default:
		}
		<-hold
	}
	if fail != nil {
		return 0, fail
	}
	n, err := h.Conn.Write(p)
	if h.after != nil && err == nil {
		h.after()
	}
	return n, err
}

func (h *holdTransport) holdWrites() chan struct{} {
	ch := make(chan struct{})
	h.mu.Lock()
	h.hold = ch
	h.mu.Unlock()
	return ch
}

func (h *holdTransport) release(ch chan struct{}) {
	h.mu.Lock()
	h.hold = nil
	h.mu.Unlock()
	close(ch)
}

func (h *holdTransport) failWrites(err error) {
	h.mu.Lock()
	h.fail = err
	h.mu.Unlock()
}

// INV-AE: Send returns only after the call's frame is written, and a send
// begun after it returns is written after that frame.
func TestSendReturnsOnceFrameWritten(t *testing.T) {
	t.Parallel()
	var tr *holdTransport
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &holdTransport{Conn: n, entered: make(chan struct{}, 1)}
		return tr
	})
	c.Go(t.Context(), MethodNotFoundHandler)

	hold := tr.holdWrites()
	sent := make(chan Pending, 1)
	go func() {
		p, err := c.Send(t.Context(), "first", nil)
		if err != nil {
			t.Errorf("Send: %v", err)
		}
		sent <- p
	}()
	awaitDone(t, tr.entered, "the call's transport Write")
	select {
	case <-sent:
		t.Fatal("Send returned while its frame was held in the transport")
	case <-time.After(50 * time.Millisecond):
	}
	tr.release(hold)
	var p Pending
	select {
	case p = <-sent:
	case <-time.After(waitFor):
		t.Fatal("Send did not return once its frame was written")
	}
	if n, _ := p.ID().Number(); n != 1 {
		t.Fatalf("Send id = %d, want 1", n)
	}
	if err := c.Notify(t.Context(), "after", nil); err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if m := decodeWire(t, peer.next()); m.Method != "first" {
		t.Fatalf("first frame = %q, want the call", m.Method)
	}
	if m := decodeWire(t, peer.next()); m.Method != "after" {
		t.Fatalf("second frame = %q, want the notification sent after Send returned", m.Method)
	}
}

// INV-AE, INV-AI: a send refused before its frame reaches the transport
// reports the error, writes nothing and leaves nothing to await.
func TestRefusedSendWritesNothing(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)

	done, cancel := context.WithCancel(t.Context())
	cancel()
	if p, err := c.Send(done, "refused", nil); !errors.Is(err, context.Canceled) || p != nil {
		t.Fatalf("Send on a done context = %v, %v; want context.Canceled and nothing to await", p, err)
	}
	if _, err := c.Send(t.Context(), "m", make(chan int)); err == nil {
		t.Fatal("Send with params that do not encode succeeded")
	}
	if c.state.outgoingCalls.Len() != 0 {
		t.Fatalf("%d refused calls left awaiting a response", c.state.outgoingCalls.Len())
	}
	if err := c.Notify(t.Context(), "marker", nil); err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if m := decodeWire(t, peer.next()); m.Method != "marker" {
		t.Fatalf("first frame = %q, want only the marker notification", m.Method)
	}
}

// INV-AI: a notification whose context is done while it waits behind another
// sender writes nothing and returns the context's error.
func TestNotificationRefusedWhileQueued(t *testing.T) {
	t.Parallel()
	var tr *holdTransport
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &holdTransport{Conn: n, entered: make(chan struct{}, 1)}
		return tr
	})
	c.Go(t.Context(), MethodNotFoundHandler)

	hold := tr.holdWrites()
	go func() { _ = c.Notify(t.Context(), "ahead", nil) }()
	awaitDone(t, tr.entered, "the first sender's transport Write")

	ctx, cancel := context.WithCancel(t.Context())
	queued := make(chan error, 1)
	go func() { queued <- c.Notify(ctx, "queued", nil) }()
	time.Sleep(20 * time.Millisecond) // let it queue behind the held writer
	cancel()
	tr.release(hold)

	select {
	case err := <-queued:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queued Notify = %v, want context.Canceled", err)
		}
	case <-time.After(waitFor):
		t.Fatal("queued Notify did not return")
	}
	if m := decodeWire(t, peer.next()); m.Method != "ahead" {
		t.Fatalf("frame = %q, want ahead", m.Method)
	}
	peer.none(50 * time.Millisecond)
	// The refusal wrote nothing, so the connection goes on.
	if err := c.Notify(t.Context(), "after", nil); err != nil {
		t.Fatalf("a refused notification ended the connection: %v", err)
	}
	if m := decodeWire(t, peer.next()); m.Method != "after" {
		t.Fatalf("frame = %q, want after", m.Method)
	}
}

// INV-AF: the pending call is registered before its frame is written, so a
// response that arrives before the caller awaits is kept.
func TestResponseBeforeAwaitIsKept(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)

	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`{"jsonrpc":"2.0","id":1,"result":{"v":"kept"}}`)
	awaitDone(t, p.Done(), "the response's arrival")
	var got struct {
		V string `json:"v"`
	}
	if err := p.Await(t.Context(), &got); err != nil || got.V != "kept" {
		t.Fatalf("Await = %+v, %v; want kept", got, err)
	}
	// Await returns the same outcome again, and a done context no longer
	// changes it, whichever of the two ready cases Await's wait selects.
	done, cancel := context.WithCancel(t.Context())
	cancel()
	for range 32 {
		got.V = ""
		if err := p.Await(done, &got); err != nil || got.V != "kept" {
			t.Fatalf("Await on a done context = %+v, %v; want kept", got, err)
		}
	}
	if p.Cancel() {
		t.Fatal("Cancel after the response reported a cancellation")
	}
}

// INV-AF, INV-AG: await's own context bounds the wait; when it is done first
// the call is dropped and a late response is discarded.
func TestAwaitContextCancelsTheCall(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)

	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := p.Await(ctx, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Await = %v, want context.DeadlineExceeded", err)
	}
	if p.Cancel() {
		t.Fatal("Cancel after await's cancellation reported a second cancellation")
	}

	// The late response is discarded; the next call gets its own.
	peer.send(`{"jsonrpc":"2.0","id":1,"result":"late"}`)
	next, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`{"jsonrpc":"2.0","id":2,"result":"own"}`)
	var got string
	if err := next.Await(t.Context(), &got); err != nil || got != "own" {
		t.Fatalf("next Await = %q, %v; want own", got, err)
	}
	if err := p.Await(t.Context(), nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the cancelled call's outcome changed to %v", err)
	}
}

// INV-AG: a sent call may be cancelled without being awaited: the pending call
// is dropped, a later response is discarded, and await returns the
// cancellation. Cancel reports the cancellation once.
func TestCancelUnawaitedCall(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)

	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	if !p.Cancel() {
		t.Fatal("Cancel of an unanswered call reported nothing to cancel")
	}
	if p.Cancel() {
		t.Fatal("a second Cancel reported a second cancellation")
	}
	awaitDone(t, p.Done(), "the cancelled call's outcome")
	peer.send(`{"jsonrpc":"2.0","id":1,"result":"late"}`)
	if err := p.Await(t.Context(), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Await = %v, want context.Canceled", err)
	}
}

// INV-AG, INV-L: a sent call that is never awaited does not hold Close, and
// ends with the connection's error.
func TestUnawaitedCallDoesNotHoldClose(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)

	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	closed := make(chan struct{})
	go func() {
		_ = c.Close()
		close(closed)
	}()
	awaitDone(t, closed, "Close with an unawaited call")
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	if err := p.Await(ctx, nil); !errors.Is(err, ErrClientClosing) {
		t.Fatalf("Await = %v, want ErrClientClosing", err)
	}
}

// INV-AH, INV-O: a handler that has not released may send a call without
// awaiting it; the response is delivered once the handler returns.
func TestUnreleasedHandlerSendsCall(t *testing.T) {
	t.Parallel()
	ea, eb := memTransport(NewHeaderStream)(t)
	client := NewConn(ea.stream)
	server := NewConn(eb.stream)
	// The client answers off its read loop, so its answer never waits on the
	// server's read loop, which runs the server handler inline.
	client.Go(t.Context(), AsyncHandler(func(_ context.Context, req *Request) (any, error) {
		if req.Method() == "ping" {
			return "pong", nil
		}
		return nil, nil
	}))
	sent := make(chan Pending, 1)
	server.Go(t.Context(), func(ctx context.Context, req *Request) (any, error) {
		p, err := server.Send(ctx, "ping", nil)
		if err != nil {
			return nil, err
		}
		sent <- p
		return "handled", nil
	})
	defer closeBoth(t, client, server)

	var got string
	if _, err := client.Call(t.Context(), "go", nil, &got); err != nil || got != "handled" {
		t.Fatalf("Call = %q, %v", got, err)
	}
	p := <-sent
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	if err := p.Await(ctx, &got); err != nil || got != "pong" {
		t.Fatalf("Await = %q, %v; want pong", got, err)
	}
}

// INV-L: the transport ending on the read side ends every call awaiting a
// response with the error and cancels every running handler.
func TestTransportEndEndsCallsAndCancelsHandlers(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	started := make(chan struct{})
	stopped := make(chan struct{})
	c.Go(t.Context(), AsyncHandler(func(ctx context.Context, _ *Request) (any, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	}))
	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`{"jsonrpc":"2.0","id":"h","method":"park"}`)
	awaitDone(t, started, "the handler's start")

	_ = peer.conn.Close()
	awaitDone(t, stopped, "the running handler's cancellation")
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	if err := p.Await(ctx, nil); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Await = %v, want the transport's end", err)
	}
	closed := make(chan struct{})
	go func() {
		_ = c.Close()
		close(closed)
	}()
	awaitDone(t, closed, "Close after the transport ended")
}

// INV-L: Close ends every call awaiting a response with ErrClientClosing and
// cancels every running handler, without waiting for the peer; it returns once
// the handlers return. No answer is written once Close begins.
func TestCloseEndsCallsAndCancelsHandlers(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	started := make(chan struct{}, 2)
	var returned atomic.Int32
	c.Go(t.Context(), AsyncHandler(func(ctx context.Context, _ *Request) (any, error) {
		started <- struct{}{}
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond) // Close must wait for the return
		returned.Add(1)
		return "too late", nil
	}))
	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`{"jsonrpc":"2.0","id":"h","method":"park"}`)
	<-started
	peer.send(`{"jsonrpc":"2.0","method":"park-notification"}`)
	<-started

	closed := make(chan struct{})
	go func() {
		_ = c.Close()
		close(closed)
	}()
	awaitDone(t, closed, "Close with a pending call and running call and notification handlers")
	if n := returned.Load(); n != 2 {
		t.Fatalf("Close returned with %d of 2 cancelled handlers returned", n)
	}
	if err := p.Await(t.Context(), nil); !errors.Is(err, ErrClientClosing) {
		t.Fatalf("Await = %v, want ErrClientClosing", err)
	}
	for f := range peer.frames {
		t.Fatalf("frame written after Close began: %s", f)
	}
}

// INV-L: answers are not written once Close begins, and Close waits for a
// running handler that has not yet honoured its context.
func TestCloseWaitsForHandlersAndWritesNoAnswer(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	c.Go(t.Context(), AsyncHandler(func(context.Context, *Request) (any, error) {
		close(started)
		<-release
		return "answer", nil
	}))
	peer.send(`{"jsonrpc":"2.0","id":7,"method":"park"}`)
	awaitDone(t, started, "the handler's start")

	closed := make(chan struct{})
	go func() {
		_ = c.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while a handler was running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	awaitDone(t, closed, "Close after the handler returned")
	for f := range peer.frames {
		t.Fatalf("answer written after Close began: %s", f)
	}
}

// INV-AE, INV-L: a transport Write that fails ends the connection: the send
// reports the failure, every call awaiting a response returns it, and every
// running handler is cancelled.
func TestWriteFailureEndsConnection(t *testing.T) {
	t.Parallel()
	var tr *holdTransport
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &holdTransport{Conn: n}
		return tr
	})
	started := make(chan struct{})
	stopped := make(chan struct{})
	c.Go(t.Context(), AsyncHandler(func(ctx context.Context, _ *Request) (any, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil, nil
	}))
	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`{"jsonrpc":"2.0","id":"h","method":"park"}`)
	awaitDone(t, started, "the handler's start")

	broken := errors.New("broken pipe")
	tr.failWrites(broken)
	if _, err := c.Send(t.Context(), "m", nil); !errors.Is(err, broken) {
		t.Fatalf("Send over a broken transport = %v, want the failure", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	if err := p.Await(ctx, nil); !errors.Is(err, broken) {
		t.Fatalf("pending call = %v, want the write failure", err)
	}
	awaitDone(t, stopped, "the running handler's cancellation")
	awaitDone(t, c.Done(), "the connection's end")
	if !errors.Is(c.Err(), broken) {
		t.Fatalf("Err = %v, want the write failure", c.Err())
	}
}

// INV-H: the peer may reuse an inbound id as soon as its answer is written; the
// request arriving under the reused id stays registered for its whole run, so
// the connection's end still cancels it after the earlier request's
// bookkeeping has finished.
func TestReusedInboundIDStaysRegistered(t *testing.T) {
	t.Parallel()
	answered := make(chan struct{})
	secondStarted := make(chan struct{})
	secondStopped := make(chan struct{})
	var once sync.Once
	var tr *holdTransport
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &holdTransport{Conn: n, after: func() {
			// The first answer's Write returns only once the request reusing its
			// id is running, so the first request's bookkeeping ends after the
			// reuse is registered.
			once.Do(func() {
				close(answered)
				<-secondStarted
			})
		}}
		return tr
	})
	var calls atomic.Int32
	c.Go(t.Context(), AsyncHandler(func(ctx context.Context, _ *Request) (any, error) {
		if calls.Add(1) == 1 {
			return "first", nil
		}
		close(secondStarted)
		<-ctx.Done()
		close(secondStopped)
		return nil, nil
	}))

	peer.send(`{"jsonrpc":"2.0","id":5,"method":"first"}`)
	awaitDone(t, answered, "the first answer")
	if m := decodeWire(t, peer.next()); string(m.ID) != "5" {
		t.Fatalf("answer id = %s, want 5", m.ID)
	}
	peer.send(`{"jsonrpc":"2.0","id":5,"method":"second"}`)
	awaitDone(t, secondStarted, "the reusing request's start")
	time.Sleep(20 * time.Millisecond) // the first request's bookkeeping ends

	tr.failWrites(errors.New("broken pipe"))
	_ = c.Notify(t.Context(), "trigger", nil)
	awaitDone(t, secondStopped, "the reusing request's cancellation")
}

// The error observer receives what a handler reports; without one a report is
// discarded.
func TestReportErrorReachesObserver(t *testing.T) {
	t.Parallel()
	reported := make(chan error, 1)
	c, peer := newRawPeer(t, nil, WithErrorObserver(func(err error) { reported <- err }))
	want := errors.New("survived")
	c.Go(t.Context(), func(ctx context.Context, _ *Request) (any, error) {
		ReportError(ctx, want)
		return nil, nil
	})
	peer.send(`{"jsonrpc":"2.0","method":"n"}`)
	select {
	case err := <-reported:
		if !errors.Is(err, want) {
			t.Fatalf("observer got %v, want %v", err, want)
		}
	case <-time.After(waitFor):
		t.Fatal("the observer received nothing")
	}
	ReportError(context.Background(), want) // no observer: discarded
}

// flipCtx is a context whose Done channel is closed from the start but whose
// Err reports nil until flipped: the framer, which consults Err, writes the
// frame, and the caller's wait then finds both its cases ready.
type flipCtx struct {
	context.Context
	done    chan struct{}
	flipped atomic.Bool
}

func (f *flipCtx) Done() <-chan struct{} { return f.done }

func (f *flipCtx) Err() error {
	if f.flipped.Load() {
		return context.Canceled
	}
	return nil
}

// INV-AG: a one-step call whose response arrived before its cancellation took
// effect returns the response, not the cancellation.
func TestCallReturnsResponseThatWonTheCancellation(t *testing.T) {
	t.Parallel()
	var c *conn
	var cur atomic.Pointer[flipCtx]
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		return &holdTransport{Conn: n, after: func() {
			// Return from the call's Write only once its response has been
			// delivered, then make the caller's context report its cancellation.
			for {
				var pending int
				c.updateInFlight(func(s *inFlightState) { pending = s.outgoingCalls.Len() })
				if pending == 0 {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if f := cur.Load(); f != nil {
				f.flipped.Store(true)
			}
		}}
	})
	c.Go(t.Context(), MethodNotFoundHandler)
	go func() {
		for f := range peer.frames {
			m := decodeWire(t, f)
			peer.send(`{"jsonrpc":"2.0","id":` + string(m.ID) + `,"result":"won"}`)
		}
	}()
	for range 32 {
		f := &flipCtx{Context: t.Context(), done: make(chan struct{})}
		close(f.done)
		cur.Store(f)
		var got string
		if _, err := c.Call(f, "m", nil, &got); err != nil || got != "won" {
			t.Fatalf("Call = %q, %v; want the response that arrived first", got, err)
		}
	}
}

// PipelineClient.Send obeys the split call: it returns once the frame is
// written, await returns the response, and a cancelled call drops its
// response.
func TestPipelineClientSendAwaitCancel(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	client := NewPipelineClient(NewHeaderStream(a))
	server := NewConn(NewHeaderStream(b))
	release := make(chan struct{})
	server.Go(t.Context(), AsyncHandler(func(_ context.Context, req *Request) (any, error) {
		if req.Method() == "slow" {
			<-release
		}
		return "r:" + req.Method(), nil
	}))
	client.Go(t.Context(), nil)
	defer closeBoth(t, client, server)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()

	p, err := client.Send(ctx, "fast", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	var got string
	if err := p.Await(ctx, &got); err != nil || got != "r:fast" {
		t.Fatalf("Await = %q, %v", got, err)
	}
	awaitDone(t, p.Done(), "the outcome")
	if p.Cancel() {
		t.Fatal("Cancel after the response reported a cancellation")
	}

	slow, err := client.Send(ctx, "slow", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if !slow.Cancel() || slow.Cancel() {
		t.Fatal("Cancel of an unanswered call must report true exactly once")
	}
	close(release)
	if err := slow.Await(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Await = %v, want context.Canceled", err)
	}
	timed, err := client.Send(ctx, "slow", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	short, cancelShort := context.WithTimeout(ctx, time.Millisecond)
	defer cancelShort()
	if err := timed.Await(short, &got); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Await = %v, want the response or context.DeadlineExceeded", err)
	}

	done, cancelDone := context.WithCancel(ctx)
	cancelDone()
	if _, err := client.Send(done, "fast", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Send on a done context = %v, want context.Canceled", err)
	}
	if _, err := client.Send(ctx, "m", make(chan int)); err == nil {
		t.Fatal("Send with params that do not encode succeeded")
	}
}

// INV-E: a method beside a result or an error is not a request; the request
// parsers report it as InvalidRequest, alone or as a batch member, as the
// connection's single-message path does.
func TestRequestParsersRejectMethodBesideResult(t *testing.T) {
	t.Parallel()
	for _, in := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"m","result":1}`,
		`{"jsonrpc":"2.0","id":1,"method":"m","error":{"code":1,"message":"x"}}`,
		`[{"jsonrpc":"2.0","id":1,"method":"m","result":1}]`,
	} {
		parsed, err := ParseRequests([]byte(in))
		if err != nil || len(parsed) != 1 || parsed[0].Err == nil || parsed[0].Err.Code != InvalidRequest {
			t.Fatalf("ParseRequests(%s) = %+v, %v; want one InvalidRequest", in, parsed, err)
		}
		views, err := ScanRequestViews([]byte(in))
		if err != nil || len(views) != 1 || views[0].Err == nil || views[0].Err.Code != InvalidRequest {
			t.Fatalf("ScanRequestViews(%s) = %+v, %v; want one InvalidRequest", in, views, err)
		}
	}
}

// A void round trip allocates only the call's own state: its pending record
// and its done channel. A null result is recorded without a copy, and a raw
// destination still receives it as its own "null".
func TestVoidCallAllocatesOnlyItsState(t *testing.T) {
	ca, cb := net.Pipe()
	client := NewConn(NewNDJSONStream(ca))
	server := NewConn(NewNDJSONStream(cb))
	client.Go(t.Context(), MethodNotFoundHandler)
	server.Go(t.Context(), func(context.Context, *Request) (any, error) { return nil, nil })
	defer closeBoth(t, client, server)

	var got RawMessage
	if _, err := client.Call(t.Context(), "void", nil, &got); err != nil || string(got) != "null" {
		t.Fatalf("Call = %q, %v; want the null result", got, err)
	}
	got[0] = 'x' // the caller's copy is its own
	var again RawMessage
	if _, err := client.Call(t.Context(), "void", nil, &again); err != nil || string(again) != "null" {
		t.Fatalf("second Call = %q, %v; want an untouched null result", again, err)
	}

	allocs := testing.AllocsPerRun(200, func() {
		if _, err := client.Call(t.Context(), "void", nil, nil); err != nil {
			t.Fatalf("Call: %v", err)
		}
	})
	if allocs > 2 {
		t.Fatalf("void round trip allocates %v times, want at most 2", allocs)
	}
}

// INV-AI: a sender queued behind a Write stalled in the transport returns its
// context's error as soon as the context is done, while the stall persists,
// and writes nothing.
func TestQueuedSenderReturnsWhileWriteStalled(t *testing.T) {
	t.Parallel()
	var tr *holdTransport
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &holdTransport{Conn: n, entered: make(chan struct{}, 1)}
		return tr
	})
	c.Go(t.Context(), MethodNotFoundHandler)

	hold := tr.holdWrites()
	go func() { _ = c.Notify(t.Context(), "ahead", nil) }()
	awaitDone(t, tr.entered, "the stalled Write")

	ctx, cancel := context.WithCancel(t.Context())
	queued := make(chan error, 1)
	go func() {
		_, err := c.Send(ctx, "queued", nil)
		queued <- err
	}()
	time.Sleep(20 * time.Millisecond) // queued behind the stalled Write
	cancel()
	select {
	case err := <-queued:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queued Send = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("the queued sender waited on the stalled Write")
	}
	tr.release(hold)
	if m := decodeWire(t, peer.next()); m.Method != "ahead" {
		t.Fatalf("frame = %q, want ahead", m.Method)
	}
	peer.none(50 * time.Millisecond)
}

// INV-L: a transport Write that fails ends the connection even when the
// send's context is done by the time the failure is seen: only a refusal
// before the frame reaches the transport leaves the connection intact.
func TestWriteFailureAfterContextDoneEndsConnection(t *testing.T) {
	t.Parallel()
	var tr *holdTransport
	c, _ := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &holdTransport{Conn: n, entered: make(chan struct{}, 1)}
		return tr
	})
	c.Go(t.Context(), MethodNotFoundHandler)

	hold := tr.holdWrites()
	broken := errors.New("broken pipe")
	tr.failWrites(broken)
	ctx, cancel := context.WithCancel(t.Context())
	sent := make(chan error, 1)
	go func() { sent <- c.Notify(ctx, "n", nil) }()
	awaitDone(t, tr.entered, "the Write")
	cancel()
	tr.release(hold)
	if err := <-sent; !errors.Is(err, broken) {
		t.Fatalf("Notify = %v, want the transport's failure", err)
	}
	awaitDone(t, c.Done(), "the connection's end")
	if !errors.Is(c.Err(), broken) {
		t.Fatalf("Err = %v, want the write failure", c.Err())
	}
}

// A call's result is copied out of the frame once; a raw destination takes
// that copy itself, so awaiting twice into raw destinations hands out the same
// bytes, and they survive the frame's reuse.
func TestRawResultTakesTheCallsCopy(t *testing.T) {
	t.Parallel()
	c, peer := newRawPeer(t, nil)
	c.Go(t.Context(), MethodNotFoundHandler)
	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	peer.send(`{"jsonrpc":"2.0","id":1,"result":{"a":1}}`)
	peer.send(`{"jsonrpc":"2.0","method":"reuses-the-read-buffer","params":{"zzzzzzzzzzzz":2}}`)
	var first, second RawMessage
	if err := p.Await(t.Context(), &first); err != nil || string(first) != `{"a":1}` {
		t.Fatalf("Await = %s, %v", first, err)
	}
	if err := p.Await(t.Context(), &second); err != nil || &first[0] != &second[0] {
		t.Fatalf("second Await = %s, %v; want the same bytes, not a second copy", second, err)
	}
}

// PipelineClient.Send's call ends with the client's end: Close ends an
// unanswered call with ErrClientClosing.
func TestPipelineClientSendEndsWithTheConnection(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	client := NewPipelineClient(NewHeaderStream(a))
	server := NewConn(NewHeaderStream(b))
	server.Go(t.Context(), AsyncHandler(func(ctx context.Context, _ *Request) (any, error) {
		<-ctx.Done() // never answers before the server's Close
		return nil, nil
	}))
	client.Go(t.Context(), nil)
	p, err := client.Send(t.Context(), "slow", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	_ = client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	if err := p.Await(ctx, nil); !errors.Is(err, ErrClientClosing) {
		t.Fatalf("Await = %v, want ErrClientClosing", err)
	}
	_ = server.Close()
}

// The stream write lock fails loud on an Unlock with no holder, as sync.Mutex
// does, instead of blocking the caller forever.
func TestWriteLockUnlockWithoutHolderPanics(t *testing.T) {
	t.Parallel()
	l := newWriteLock()
	l.Lock()
	l.Unlock()
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		l.Unlock()
	}()
	select {
	case r := <-done:
		if r == nil {
			t.Fatal("Unlock of an unlocked write lock did not panic")
		}
	case <-time.After(waitFor):
		t.Fatal("Unlock of an unlocked write lock blocked")
	}
}

// readSignal reports each transport Read it enters.
type readSignal struct {
	net.Conn
	entered chan struct{}
}

func (r *readSignal) Read(p []byte) (int, error) {
	select {
	case r.entered <- struct{}{}:
	default:
	}
	return r.Conn.Read(p)
}

// INV-L: cancelling the context the connection was started with ends it as
// Close does, even while the read loop is blocked in a transport Read: the
// transport is closed under it, calls awaiting a response end, and Err reports
// a clean end.
func TestGoContextCancelEndsBlockedRead(t *testing.T) {
	t.Parallel()
	var tr *readSignal
	c, peer := newRawPeer(t, func(n net.Conn) io.ReadWriteCloser {
		tr = &readSignal{Conn: n, entered: make(chan struct{}, 1)}
		return tr
	})
	ctx, cancel := context.WithCancel(t.Context())
	c.Go(ctx, MethodNotFoundHandler)
	p, err := c.Send(t.Context(), "m", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	peer.next()
	awaitDone(t, tr.entered, "the read loop's Read")
	time.Sleep(10 * time.Millisecond) // the Read is blocked on the peer
	cancel()
	awaitDone(t, c.Done(), "the connection's end")
	if err := c.Err(); err != nil {
		t.Fatalf("Err = %v, want a clean end", err)
	}
	if err := p.Await(t.Context(), nil); !errors.Is(err, ErrClientClosing) {
		t.Fatalf("Await = %v, want ErrClientClosing", err)
	}
}
