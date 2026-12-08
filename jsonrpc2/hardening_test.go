// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func TestCallSlotsBoundedUnderUnawaitedChurnAndShrink(t *testing.T) {
	t.Parallel()

	var slots outgoingCallSlots
	pinned := newSlotTestWaiter()
	slots.Add(NewNumberID(1), pinned)

	// One long-lived unawaited call plus 10,000 sequential calls must compact
	// tombstones in place without growing table capacity.
	for id := int64(2); id <= 10002; id++ {
		w := newSlotTestWaiter()
		slots.Add(NewNumberID(id), w)
		got, ok := slots.TakeNumber(id)
		if !ok || got != w {
			t.Fatalf("TakeNumber(%d) = (%p, %v), want (%p, true)", id, got, ok, w)
		}
	}
	if len(slots.slots) > initialOutgoingCallSlots {
		t.Fatalf("table grew to %d slots with only 1 live entry, want <= %d", len(slots.slots), initialOutgoingCallSlots)
	}
	if got, ok := slots.Take(NewNumberID(1)); !ok || got != pinned {
		t.Fatalf("Take(1) = (%p, %v), want (%p, true)", got, ok, pinned)
	}

	// Burst growth shrinks back to initialOutgoingCallSlots once drained.
	const burst = maxRetainedCallSlots * 2
	for id := int64(1); id <= burst; id++ {
		slots.Add(NewNumberID(id), newSlotTestWaiter())
	}
	if len(slots.slots) <= maxRetainedCallSlots {
		t.Fatalf("burst len(slots) = %d, want > %d", len(slots.slots), maxRetainedCallSlots)
	}
	for id := int64(1); id <= burst; id++ {
		if _, ok := slots.TakeNumber(id); !ok {
			t.Fatalf("TakeNumber(%d) failed", id)
		}
	}
	if len(slots.slots) != initialOutgoingCallSlots {
		t.Fatalf("post-drain len(slots) = %d, want %d", len(slots.slots), initialOutgoingCallSlots)
	}
}

func TestBatchSyncBorrowedResultNotCorruptedByNextFrame(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		framer Framer
	}{
		{name: "header", framer: NewHeaderStream},
		{name: "ndjson", framer: NewNDJSONStream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			asyncStarted := make(chan struct{})
			releaseAsync := make(chan struct{})
			secondHandled := make(chan struct{})

			peer, server := newBatchServer(t, tc.framer, func(ctx context.Context, req *Request) (any, error) {
				switch req.Method() {
				case "syncBorrow":
					// Legal sync return of borrowed req.Params().
					return req.Params(), nil
				case "syncBorrowErr":
					// Legal sync return of an error borrowing req.Method() and req.Params().
					return nil, &Error{Code: -32000, Message: req.Method(), Data: req.Params()}
				case "holdAsync":
					Async(ctx)
					close(asyncStarted)
					<-releaseAsync
					return raw(`"done"`), nil
				case "overwrite":
					close(secondHandled)
					return nil, nil
				default:
					return nil, nil
				}
			})
			defer func() {
				_ = server.Close()
				<-server.Done()
				_ = peer.stream.Close()
			}()

			batch := `[` +
				`{"jsonrpc":"2.0","method":"syncBorrow","params":{"keep":"original-sync-payload"},"id":1},` +
				`{"jsonrpc":"2.0","method":"syncBorrowErr","params":{"errData":"preserved-error-payload"},"id":3},` +
				`{"jsonrpc":"2.0","method":"holdAsync","id":2}` +
				`]`
			peer.writeFrame(t, batch)
			<-asyncStarted

			// Send a large follow-up notification that overwrites the stream's
			// reusable read buffer before the async batch sibling finishes.
			peer.writeFrame(t, `{"jsonrpc":"2.0","method":"overwrite","params":"XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"}`)
			<-secondHandled

			close(releaseAsync)
			resp, ok := peer.readFrame(t, 2*time.Second)
			if !ok {
				t.Fatal("timed out waiting for batch response")
			}
			var rawItems []stdjson.RawMessage
			if err := stdjson.Unmarshal([]byte(resp), &rawItems); err != nil {
				t.Fatalf("unmarshal batch response: %v", err)
			}
			if len(rawItems) != 3 {
				t.Fatalf("len(batch response) = %d, want 3: %s", len(rawItems), resp)
			}
			byID := make(map[int64]*Response, 3)
			for _, item := range rawItems {
				m, err := DecodeMessage(item)
				if err != nil {
					t.Fatalf("DecodeMessage(%s): %v", item, err)
				}
				r, ok := m.(*Response)
				if !ok {
					t.Fatalf("batch item is %T, want *Response", m)
				}
				n, ok := r.ID().Number()
				if !ok {
					t.Fatalf("response id = %v, want numeric", r.ID())
				}
				byID[n] = r
			}
			if string(byID[1].Result()) != `{"keep":"original-sync-payload"}` {
				t.Fatalf("sync member result corrupted to %q, want original payload", byID[1].Result())
			}
			if string(byID[2].Result()) != `"done"` {
				t.Fatalf("async member result = %q, want \"done\"", byID[2].Result())
			}
			werr, ok := byID[3].Err().(*Error)
			if !ok || werr.Code != -32000 || werr.Message != "syncBorrowErr" || string(werr.Data) != `{"errData":"preserved-error-payload"}` {
				t.Fatalf("sync error member corrupted to %#v", byID[3].Err())
			}
		})
	}
}

func TestSyncClientCloseUnblocksInFlightCall(t *testing.T) {
	t.Parallel()

	ca, cb := net.Pipe()
	defer cb.Close()

	// Peer reads the call frame and never responds.
	peerStream := NewHeaderStream(cb)
	readCh := make(chan struct{})
	go func() {
		defer close(readCh)
		_, _, _ = peerStream.Read(context.Background())
	}()

	sc, err := NewSyncClient(NewHeaderStream(ca), nil)
	if err != nil {
		t.Fatalf("NewSyncClient: %v", err)
	}

	// Pre-cancelled context must not allocate an ID or write.
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	if id, err := sc.Call(cctx, "pre", nil, nil); !errors.Is(err, context.Canceled) || id.IsValid() {
		t.Fatalf("pre-cancelled Call = (%v, %v), want (zero ID, context.Canceled)", id, err)
	}

	callErr := make(chan error, 1)
	go func() {
		_, err := sc.Call(context.Background(), "stuck", nil, nil)
		callErr <- err
	}()

	<-readCh
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- sc.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SyncClient.Close deadlocked while Call was blocked reading")
	}

	select {
	case err := <-callErr:
		if !errors.Is(err, ErrClientClosing) {
			t.Fatalf("in-flight Call returned %v, want ErrClientClosing", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Call did not unblock after Close")
	}
}

func TestHeaderStreamOversizedEOFAndHeaderValidation(t *testing.T) {
	t.Parallel()

	t.Run("huge Content-Length with immediate EOF fails without pre-allocating", func(t *testing.T) {
		t.Parallel()
		rw := &bufReadWriteCloser{r: strings.NewReader("Content-Length: 1073741824\r\n\r\n")}
		s := NewHeaderStream(rw).(*headerStream)
		_, _, err := s.ReadFrame(t.Context())
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("ReadFrame err = %v, want io.ErrUnexpectedEOF", err)
		}
		if cap(s.rbuf) > maxRetainedFrameBuf {
			t.Fatalf("rbuf cap = %d, want <= %d", cap(s.rbuf), maxRetainedFrameBuf)
		}
	})

	t.Run("oversized read and write frames do not pin rbuf or wbuf", func(t *testing.T) {
		t.Parallel()
		payload := `{"jsonrpc":"2.0","method":"m","params":"` + strings.Repeat("a", maxRetainedFrameBuf+8192) + `"}`
		var wire bytes.Buffer
		w := &bufReadWriteCloser{w: &wire}
		ws := NewHeaderStream(w).(*headerStream)
		if _, err := ws.WriteFrame(t.Context(), []byte(payload)); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
		if cap(ws.wbuf) > maxRetainedFrameBuf {
			t.Fatalf("wbuf cap = %d after oversized write, want <= %d", cap(ws.wbuf), maxRetainedFrameBuf)
		}

		rs := NewHeaderStream(&bufReadWriteCloser{r: bytes.NewReader(wire.Bytes())}).(*headerStream)
		got, _, err := rs.ReadFrame(t.Context())
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		if string(got) != payload {
			t.Fatalf("oversized payload mismatch: got len %d want %d", len(got), len(payload))
		}
		if cap(rs.rbuf) > maxRetainedFrameBuf {
			t.Fatalf("rbuf cap = %d after oversized read, want <= %d", cap(rs.rbuf), maxRetainedFrameBuf)
		}
	})

	t.Run("duplicate Content-Length, empty header name, and header line limit", func(t *testing.T) {
		t.Parallel()
		exactMaxHeaders := strings.Repeat("X-Pad: 1\r\n", maxHeaderLines-1) + "Content-Length: 2\r\n\r\n{}"
		s := NewHeaderStream(&bufReadWriteCloser{r: strings.NewReader(exactMaxHeaders)}).(*headerStream)
		got, _, err := s.ReadFrame(t.Context())
		if err != nil || string(got) != "{}" {
			t.Fatalf("ReadFrame(exact %d headers) = (%q, %v), want ({}, nil)", maxHeaderLines, got, err)
		}

		manyHeaders := strings.Repeat("X-Pad: 1\r\n", maxHeaderLines) + "Content-Length: 2\r\n\r\n{}"
		cases := map[string]string{
			"duplicate Content-Length": "Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}",
			"empty header name":        ": value\r\nContent-Length: 2\r\n\r\n{}",
			"too many header lines":    manyHeaders,
		}
		for name, input := range cases {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				s := NewHeaderStream(&bufReadWriteCloser{r: strings.NewReader(input)}).(*headerStream)
				if _, _, err := s.ReadFrame(t.Context()); !errors.Is(err, ErrInvalidHeader) {
					t.Fatalf("ReadFrame(%s) err = %v, want ErrInvalidHeader", name, err)
				}
			})
		}
	})

	t.Run("ndjson WriteFrame drops oversized wbuf", func(t *testing.T) {
		t.Parallel()
		var wire bytes.Buffer
		ns := NewNDJSONStream(&bufReadWriteCloser{w: &wire}).(*ndjsonStream)
		big := bytes.Repeat([]byte("a"), maxRetainedFrameBuf+4096)
		if _, err := ns.WriteFrame(t.Context(), big); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
		if cap(ns.wbuf) > maxRetainedFrameBuf {
			t.Fatalf("ndjson wbuf cap = %d, want <= %d", cap(ns.wbuf), maxRetainedFrameBuf)
		}
	})
}

func TestHeaderStreamOversizedEOFBoundedAlloc(t *testing.T) {
	// Non-parallel so runtime.ReadMemStats observes only this call.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rw := &bufReadWriteCloser{r: strings.NewReader("Content-Length: 1073741824\r\n\r\n")}
	s := NewHeaderStream(rw).(*headerStream)
	_, _, err := s.ReadFrame(t.Context())
	runtime.ReadMemStats(&after)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadFrame err = %v, want io.ErrUnexpectedEOF", err)
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 256<<10 {
		t.Fatalf("oversized Content-Length + EOF allocated %d bytes, want <= 256 KiB", alloc)
	}
}

func TestChannelStreamQueuedWriterHonorsContextCancel(t *testing.T) {
	t.Parallel()

	left, right := NewChannelStreamPair(0)
	defer right.Close()
	defer left.Close()

	cs := left.(*channelStream)
	// Writer 1 blocks on unbuffered channel because nobody is reading right.
	w1Done := make(chan error, 1)
	go func() {
		_, err := cs.WriteFrame(context.Background(), []byte(`{"jsonrpc":"2.0","method":"a"}`))
		w1Done <- err
	}()

	// Deterministically wait until writer 1 holds writeMu before queueing writer 2.
	deadline := time.Now().Add(2 * time.Second)
	for len(cs.writeMu) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for writer 1 to acquire writeMu")
		}
		runtime.Gosched()
	}
	ctx2, cancel2 := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel2()

	start := time.Now()
	_, err := cs.WriteFrame(ctx2, []byte(`{"jsonrpc":"2.0","method":"b"}`))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued writer err = %v, want context.DeadlineExceeded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("queued writer took %v to cancel", time.Since(start))
	}

	_ = left.Close()
	<-w1Done
}

type reentrantCloseStream struct {
	Stream
	onClose func()
}

func (s *reentrantCloseStream) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	return s.Stream.Close()
}

func TestConnCloseReentrantStreamAndLifecycleGuards(t *testing.T) {
	t.Parallel()

	t.Run("reentrant Stream.Close does not deadlock", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		var c Conn
		rs := &reentrantCloseStream{
			Stream: NewHeaderStream(ca),
			onClose: func() {
				_ = c.Err()
				_ = c.Notify(context.Background(), "late", nil)
			},
		}
		c = NewConn(rs, nil)
		c.Go(t.Context(), MethodNotFoundHandler)

		done := make(chan error, 1)
		go func() { done <- c.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close returned %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Conn.Close deadlocked on re-entrant Stream.Close")
		}
	})

	t.Run("Go after Close does not start or leak", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		c := NewConn(NewHeaderStream(ca))
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.Go(ctx, MethodNotFoundHandler)
		select {
		case <-c.Done():
		default:
			t.Fatal("Done should remain closed after Go-after-Close")
		}
	})

	t.Run("pre-cancelled Call does not advance seq", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		client := NewConn(NewNDJSONStream(ca))
		server := NewConn(NewNDJSONStream(cb))
		client.Go(t.Context(), MethodNotFoundHandler)
		server.Go(t.Context(), func(ctx context.Context, req *Request) (any, error) {
			return nil, nil
		})
		defer func() {
			_ = client.Close()
			_ = server.Close()
		}()

		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		if id, err := client.Call(cctx, "pre", nil, nil); !errors.Is(err, context.Canceled) || id.IsValid() {
			t.Fatalf("pre-cancelled Call = (%v, %v), want (zero ID, context.Canceled)", id, err)
		}
		id, err := client.Call(t.Context(), "first", nil, nil)
		if err != nil {
			t.Fatalf("first Call: %v", err)
		}
		if n, ok := id.Number(); !ok || n != 1 {
			t.Fatalf("first valid Call got id %v, want 1", id)
		}
	})

	t.Run("Conn.Err surfaces notification handler context.Canceled", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		client := NewConn(NewNDJSONStream(ca))
		server := NewConn(NewNDJSONStream(cb))
		client.Go(t.Context(), MethodNotFoundHandler)
		server.Go(t.Context(), func(ctx context.Context, req *Request) (any, error) {
			return nil, context.Canceled
		})
		defer func() {
			_ = client.Close()
			_ = server.Close()
		}()

		if err := client.Notify(t.Context(), "fail", nil); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		<-server.Done()
		if !errors.Is(server.Err(), context.Canceled) {
			t.Fatalf("server.Err() = %v, want context.Canceled", server.Err())
		}
	})

	t.Run("Conn.Err surfaces external transport close error even after Close and cancel", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		goCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := NewConn(NewNDJSONStream(ca))
		c.Go(goCtx, MethodNotFoundHandler)

		// Close the underlying net.Conn externally without calling Conn.Close.
		_ = ca.Close()
		<-c.Done()
		// Subsequent defer-style cleanup must not erase the latched transport error.
		_ = c.Close()
		cancel()
		if !errors.Is(c.Err(), io.ErrClosedPipe) {
			t.Fatalf("c.Err() = %v, want io.ErrClosedPipe", c.Err())
		}
	})

	t.Run("async notification returning ctx.Err on clean Close leaves Conn.Err nil", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		client := NewConn(NewNDJSONStream(ca))
		server := NewConn(NewNDJSONStream(cb))
		entered := make(chan struct{})
		client.Go(t.Context(), MethodNotFoundHandler)
		server.Go(t.Context(), func(ctx context.Context, req *Request) (any, error) {
			Async(ctx)
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		defer client.Close()

		if err := client.Notify(t.Context(), "bg", nil); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		<-entered
		if err := server.Close(); err != nil {
			t.Fatalf("server.Close: %v", err)
		}
		<-server.Done()
		if err := server.Err(); err != nil {
			t.Fatalf("server.Err() = %v, want nil on clean Close", err)
		}
	})

	t.Run("recovered double Go panic does not deadlock Close", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		c := NewConn(NewNDJSONStream(ca))
		c.Go(t.Context(), MethodNotFoundHandler)

		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			c.Go(t.Context(), MethodNotFoundHandler)
		}()
		if !panicked {
			t.Fatal("second Conn.Go did not panic")
		}
		done := make(chan error, 1)
		go func() { done <- c.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Close after recovered double Go: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked after recovered double Go panic")
		}
		<-c.Done()
	})
}

func TestScannerControlBytesUTF8AndErrorClassification(t *testing.T) {
	t.Parallel()

	t.Run("unescaped control characters rejected", func(t *testing.T) {
		t.Parallel()
		for _, wire := range []string{
			"{\"jsonrpc\":\"2.0\",\"method\":\"a\nb\",\"id\":1}",
			"{\"jsonrpc\":\"2.0\",\"method\":\"a\x00b\",\"id\":1}",
			"{\"jsonrpc\":\"2.0\",\"method\":\"m\",\"id\":\"x\ry\"}",
			"{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-1,\"message\":\"bad\x1fmsg\"}}",
		} {
			if _, err := DecodeMessage([]byte(wire)); err == nil {
				t.Errorf("DecodeMessage(%q) succeeded, want error", wire)
			}
			if _, err := ScanMessageView([]byte(wire)); err == nil {
				t.Errorf("ScanMessageView(%q) succeeded, want error", wire)
			}
		}
	})

	t.Run("appendQuotedString replaces invalid UTF-8 with replacement escape", func(t *testing.T) {
		t.Parallel()
		got := appendQuotedString(nil, "a\xffb")
		if string(got) != `"a\ufffdb"` {
			t.Fatalf("appendQuotedString = %q, want %q", got, `"a\ufffdb"`)
		}
		if !utf8.Valid(got) || !stdjson.Valid(got) {
			t.Fatalf("appendQuotedString emitted invalid JSON/UTF-8: %q", got)
		}
	})

	t.Run("empty array trailing garbage rejected", func(t *testing.T) {
		t.Parallel()
		if _, err := ParseRequests([]byte("[] garbage")); !errors.Is(err, ErrParse) {
			t.Fatalf("ParseRequests(\"[] garbage\") err = %v, want ErrParse", err)
		}
		if _, err := ScanRequestViews([]byte("[] garbage")); !errors.Is(err, ErrParse) {
			t.Fatalf("ScanRequestViews(\"[] garbage\") err = %v, want ErrParse", err)
		}
		if _, _, err := parseBatch([]byte("[] garbage")); !errors.Is(err, ErrParse) {
			t.Fatalf("parseBatch(\"[] garbage\") err = %v, want ErrParse", err)
		}
	})

	t.Run("non-object JSON yields ErrInvalidRequest and malformed JSON yields ErrParse", func(t *testing.T) {
		t.Parallel()
		for _, wire := range []string{"42", `"hello"`, "true", "null", "[]"} {
			if _, err := DecodeMessage([]byte(wire)); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("DecodeMessage(%s) = %v, want ErrInvalidRequest", wire, err)
			}
			if _, err := ScanMessageView([]byte(wire)); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("ScanMessageView(%s) = %v, want ErrInvalidRequest", wire, err)
			}
		}
		for _, wire := range []string{"{bad", "[bad", "", "42 trailing"} {
			if _, err := DecodeMessage([]byte(wire)); !errors.Is(err, ErrParse) {
				t.Errorf("DecodeMessage(%q) = %v, want ErrParse", wire, err)
			}
			if _, err := ScanMessageView([]byte(wire)); !errors.Is(err, ErrParse) {
				t.Errorf("ScanMessageView(%q) = %v, want ErrParse", wire, err)
			}
		}

		pms, err := ParseRequests([]byte(`[1, "a", true, null]`))
		if err != nil {
			t.Fatalf("ParseRequests([1, ...]) err = %v", err)
		}
		for i, pm := range pms {
			if !errors.Is(pm.Err, ErrInvalidRequest) {
				t.Errorf("ParseRequests[%d].Err = %v, want ErrInvalidRequest", i, pm.Err)
			}
		}
		views, err := ScanRequestViews([]byte(`[1, "a", true, null]`))
		if err != nil {
			t.Fatalf("ScanRequestViews([1, ...]) err = %v", err)
		}
		for i, v := range views {
			if !errors.Is(v.Err, ErrInvalidRequest) {
				t.Errorf("ScanRequestViews[%d].Err = %v, want ErrInvalidRequest", i, v.Err)
			}
		}
	})

	t.Run("error object requires code and message and clears data on null", func(t *testing.T) {
		t.Parallel()
		for _, bad := range []string{
			`{"jsonrpc":"2.0","id":1,"error":{}}`,
			`{"jsonrpc":"2.0","id":1,"error":{"code":-1}}`,
			`{"jsonrpc":"2.0","id":1,"error":{"message":"only"}}`,
		} {
			if _, err := DecodeMessage([]byte(bad)); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("DecodeMessage(%s) = %v, want ErrInvalidRequest", bad, err)
			}
			if _, err := ScanMessageView([]byte(bad)); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("ScanMessageView(%s) = %v, want ErrInvalidRequest", bad, err)
			}
		}

		wire := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"m","data":123,"data":null}}`)
		msg, err := DecodeMessage(wire)
		if err != nil {
			t.Fatalf("DecodeMessage: %v", err)
		}
		werr := msg.(*Response).Err().(*Error)
		if werr.Data != nil {
			t.Fatalf("duplicate data:null left Data = %q, want nil", werr.Data)
		}
		mv, err := ScanMessageView(wire)
		if err != nil {
			t.Fatalf("ScanMessageView: %v", err)
		}
		if mv.Error.Data != nil {
			t.Fatalf("view duplicate data:null left Data = %q, want nil", mv.Error.Data)
		}
	})

	t.Run("typed-nil guards never panic", func(t *testing.T) {
		t.Parallel()
		var nilErr *Error
		if nilErr.Is(ErrParse) || ErrParse.Is(nilErr) {
			t.Fatal("typed-nil *Error matched ErrParse")
		}
		if got := toWireError(nilErr); got == nil || got.Code != 0 {
			t.Fatalf("toWireError(typed-nil) = %#v, want zero *Error", got)
		}
		if got := AppendMessage(nil, (*Call)(nil)); len(got) != 0 {
			t.Fatalf("AppendMessage(nil *Call) = %q, want empty", got)
		}
		if got := AppendMessage(nil, (*Notification)(nil)); len(got) != 0 {
			t.Fatalf("AppendMessage(nil *Notification) = %q, want empty", got)
		}
		if got := AppendMessage(nil, (*Response)(nil)); len(got) != 0 {
			t.Fatalf("AppendMessage(nil *Response) = %q, want empty", got)
		}
		var nilRaw *RawMessage
		if err := DefaultCodec.Unmarshal([]byte(`1`), nilRaw); err == nil {
			t.Fatal("Unmarshal into nil *RawMessage succeeded, want error")
		}
		var nilFV *FrameView
		if nilFV.Bytes() != nil || nilFV.OwnsFrame() || nilFV.MessageView().Kind != MessageViewInvalid {
			t.Fatal("nil *FrameView methods returned unexpected values")
		}
		if _, err := nilFV.Clone(); err == nil {
			t.Fatal("nil *FrameView.Clone succeeded, want error")
		}
		var nilMV *MessageView
		if _, ok := nilMV.MethodString(); ok {
			t.Fatal("nil *MessageView.MethodString succeeded")
		}
		if _, err := nilMV.Owned(); err == nil {
			t.Fatal("nil *MessageView.Owned succeeded")
		}
		_ = nilMV.Clone()
		var nilEV *ErrorView
		if _, ok := nilEV.MessageString(); ok {
			t.Fatal("nil *ErrorView.MessageString succeeded")
		}
		if _, ok := nilEV.Owned(); ok {
			t.Fatal("nil *ErrorView.Owned succeeded")
		}
	})
}

func TestCancelHandlerConcurrentDuplicateIDs(t *testing.T) {
	t.Parallel()

	firstEntered := make(chan struct{})
	firstExit := make(chan struct{})
	secondEntered := make(chan struct{})
	secondCanceled := make(chan error, 1)

	var callNum int
	var mu sync.Mutex
	h, cancelID := CancelHandler(func(ctx context.Context, req *Request) (any, error) {
		mu.Lock()
		callNum++
		n := callNum
		mu.Unlock()
		if n == 1 {
			close(firstEntered)
			<-firstExit
			return "first", nil
		}
		close(secondEntered)
		<-ctx.Done()
		secondCanceled <- context.Cause(ctx)
		return nil, ctx.Err()
	})

	req1 := &Request{id: NewNumberID(7), method: "m", isCall: true}
	req2 := &Request{id: NewNumberID(7), method: "m", isCall: true}

	var wg sync.WaitGroup
	firstDone := make(chan struct{})
	wg.Go(func() {
		defer close(firstDone)
		_, _ = h(t.Context(), req1)
	})
	<-firstEntered
	wg.Go(func() { _, _ = h(t.Context(), req2) })
	<-secondEntered

	// Once the first invocation returns, the second invocation with the same ID must stay registered.
	close(firstExit)
	<-firstDone

	cancelID(NewNumberID(7))
	select {
	case cause := <-secondCanceled:
		if !errors.Is(cause, ErrCancelRequested) {
			t.Fatalf("second handler cause = %v, want ErrCancelRequested", cause)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second handler with duplicate ID was not cancelled after first returned")
	}
	wg.Wait()
}

func TestPipelineClientContextCancelAndMaxID(t *testing.T) {
	t.Parallel()

	t.Run("Go context cancellation closes PipelineClient cleanly", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		pc := NewPipelineClient(NewHeaderStream(ca), nil)
		goCtx, cancel := context.WithCancel(t.Context())
		pc.Go(goCtx, nil)
		cancel()
		select {
		case <-pc.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("PipelineClient.Done did not close after Go context cancellation")
		}
		if err := pc.Err(); err != nil {
			t.Fatalf("PipelineClient.Err() = %v, want nil on Go ctx cancel", err)
		}
	})

	t.Run("pre-cancelled Call and MaxID exhaustion", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		pc := NewPipelineClient(NewHeaderStream(ca))
		pc.Go(t.Context(), nil)
		defer pc.Close()

		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		if id, err := pc.Call(cctx, "pre", nil, nil); !errors.Is(err, context.Canceled) || id.IsValid() {
			t.Fatalf("pre-cancelled Call = (%v, %v), want (zero ID, context.Canceled)", id, err)
		}
		if pc.seq.Load() != 0 {
			t.Fatalf("seq = %d after pre-cancelled Call, want 0", pc.seq.Load())
		}

		pc.seq.Store(MaxID)
		if id, err := pc.Call(t.Context(), "overflow", nil, nil); !errors.Is(err, ErrIDsExhausted) || id.IsValid() {
			t.Fatalf("overflow Call = (%v, %v), want (zero ID, ErrIDsExhausted)", id, err)
		}
		<-pc.Done()
		if !errors.Is(pc.Err(), ErrIDsExhausted) {
			t.Fatalf("pc.Err() = %v, want ErrIDsExhausted", pc.Err())
		}
	})

	t.Run("PipelineClient.Err distinguishes clean Close from external transport close", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		defer cb.Close()
		pc := NewPipelineClient(NewHeaderStream(ca))
		pc.Go(t.Context(), nil)
		_ = ca.Close()
		<-pc.Done()
		_ = pc.Close()
		if !errors.Is(pc.Err(), io.ErrClosedPipe) {
			t.Fatalf("pc.Err() after external close + Close() = %v, want io.ErrClosedPipe", pc.Err())
		}

		ca2, cb2 := net.Pipe()
		defer cb2.Close()
		pc2 := NewPipelineClient(NewHeaderStream(ca2))
		pc2.Go(t.Context(), nil)
		if err := pc2.Close(); err != nil {
			t.Fatalf("pc2.Close: %v", err)
		}
		<-pc2.Done()
		if err := pc2.Err(); err != nil {
			t.Fatalf("pc2.Err() after clean Close = %v, want nil", err)
		}
	})
}

type bufReadWriteCloser struct {
	r io.Reader
	w io.Writer
}

func (b *bufReadWriteCloser) Read(p []byte) (int, error) {
	if b.r == nil {
		return 0, io.EOF
	}
	return b.r.Read(p)
}

func (b *bufReadWriteCloser) Write(p []byte) (int, error) {
	if b.w == nil {
		return len(p), nil
	}
	return b.w.Write(p)
}

func (b *bufReadWriteCloser) Close() error { return nil }
