// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"

	"github.com/greatliontech/lsp/jsonrpc2"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestLoggingStreamErrorNoDeadlockIsolationAndConnIntegration(t *testing.T) {
	t.Parallel()

	t.Run("error response unlocks mutex and cleans call map", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		ls := LoggingStream(&fakeStream{}, &buf).(*loggingStream)
		id := jsonrpc2.NewNumberID(11)
		ls.logCommon(jsonrpc2.NewCall(id, "textDocument/hover", nil), true)
		ls.logCommon(jsonrpc2.NewResponse(id, nil, jsonrpc2.NewError(jsonrpc2.InternalError, "boom")), false)

		// Subsequent call must not deadlock.
		ls.logCommon(jsonrpc2.NewNotification("$/progress", nil), false)
		if len(ls.clientCalls) != 0 {
			t.Fatalf("clientCalls len = %d after error response, want 0", len(ls.clientCalls))
		}
		// Typed-nil messages must not panic.
		ls.logCommon((*jsonrpc2.Call)(nil), true)
		ls.logCommon((*jsonrpc2.Notification)(nil), true)
		ls.logCommon((*jsonrpc2.Response)(nil), true)
	})

	t.Run("two LoggingStreams have isolated call tables and clear on Close", func(t *testing.T) {
		t.Parallel()
		var b1, b2 bytes.Buffer
		ls1 := LoggingStream(&fakeStream{}, &b1).(*loggingStream)
		ls2 := LoggingStream(&fakeStream{}, &b2).(*loggingStream)

		id := jsonrpc2.NewNumberID(1)
		ls1.logCommon(jsonrpc2.NewCall(id, "method/one", nil), true)
		ls2.logCommon(jsonrpc2.NewCall(id, "method/two", nil), true)
		b1.Reset()
		b2.Reset()

		ls1.logCommon(jsonrpc2.NewResponse(id, jsonrpc2.RawMessage(`1`), nil), false)
		ls2.logCommon(jsonrpc2.NewResponse(id, jsonrpc2.RawMessage(`2`), nil), false)
		if !strings.Contains(b1.String(), "method/one") {
			t.Fatalf("stream 1 trace = %q, want method/one", b1.String())
		}
		if !strings.Contains(b2.String(), "method/two") {
			t.Fatalf("stream 2 trace = %q, want method/two", b2.String())
		}

		ls1.logCommon(jsonrpc2.NewCall(jsonrpc2.NewNumberID(99), "pending", nil), true)
		_ = ls1.Close()
		if len(ls1.clientCalls) != 0 || len(ls1.serverCalls) != 0 {
			t.Fatalf("Close did not clear pending call maps: %d/%d", len(ls1.clientCalls), len(ls1.serverCalls))
		}
	})

	t.Run("numeric and string IDs with same textual form do not collide", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		ls := LoggingStream(&fakeStream{}, &buf).(*loggingStream)
		numID := jsonrpc2.NewNumberID(1)
		strID := jsonrpc2.NewStringID("1")
		ls.logCommon(jsonrpc2.NewCall(numID, "method/num", nil), true)
		ls.logCommon(jsonrpc2.NewCall(strID, "method/str", nil), true)
		buf.Reset()

		ls.logCommon(jsonrpc2.NewResponse(numID, jsonrpc2.RawMessage(`1`), nil), false)
		if !strings.Contains(buf.String(), "method/num") {
			t.Fatalf("numeric ID response trace = %q, want method/num", buf.String())
		}
		buf.Reset()

		ls.logCommon(jsonrpc2.NewResponse(strID, jsonrpc2.RawMessage(`2`), nil), false)
		if !strings.Contains(buf.String(), "method/str") {
			t.Fatalf("string ID response trace = %q, want method/str", buf.String())
		}
	})

	t.Run("Conn wire writes log cleanly through LoggingStream", func(t *testing.T) {
		t.Parallel()
		ca, cb := net.Pipe()
		var clientLog syncBuffer
		client := jsonrpc2.NewConn(LoggingStream(jsonrpc2.NewHeaderStream(ca), &clientLog), jsonrpc2.WithCodec(Codec{}))
		server := jsonrpc2.NewConn(jsonrpc2.NewHeaderStream(cb), jsonrpc2.WithCodec(Codec{}))
		client.Go(t.Context(), jsonrpc2.MethodNotFoundHandler)
		server.Go(t.Context(), func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
			return "pong", nil
		})
		defer func() {
			_ = client.Close()
			_ = server.Close()
		}()

		var res string
		if _, err := client.Call(t.Context(), "ping", nil, &res); err != nil {
			t.Fatalf("Call: %v", err)
		}
		if res != "pong" {
			t.Fatalf("res = %q, want pong", res)
		}
		out := clientLog.String()
		if !strings.Contains(out, "request 'ping - (1)'") {
			t.Fatalf("client log missing outbound call: %q", out)
		}
		if !strings.Contains(out, "response 'ping - (1)'") {
			t.Fatalf("client log missing inbound response with matched method: %q", out)
		}
	})
}

func TestByteDecoderMaxDepthAndSliceHintBounds(t *testing.T) {
	t.Parallel()

	t.Run("deeply nested SelectionRange rejected cleanly", func(t *testing.T) {
		t.Parallel()
		const depth = dvMaxDepth + 50
		var b strings.Builder
		for range depth {
			b.WriteString(`{"range":{"start":{"line":0,"character":0},"end":{"line":0,"character":1}},"parent":`)
		}
		b.WriteString(`null`)
		for range depth {
			b.WriteByte('}')
		}
		var sr SelectionRange
		err := Unmarshal([]byte(b.String()), &sr)
		if err == nil || !strings.Contains(err.Error(), "maximum nesting depth") {
			t.Fatalf("deep SelectionRange err = %v, want maximum nesting depth", err)
		}
	})

	t.Run("deeply nested DocumentSymbol rejected cleanly", func(t *testing.T) {
		t.Parallel()
		const depth = dvMaxDepth/2 + 50
		var b strings.Builder
		for range depth {
			b.WriteString(`{"name":"a","kind":1,"range":{"start":{"line":0,"character":0},"end":{"line":0,"character":1}},"selectionRange":{"start":{"line":0,"character":0},"end":{"line":0,"character":1}},"children":[`)
		}
		for range depth {
			b.WriteString(`]}`)
		}
		var ds DocumentSymbol
		err := Unmarshal([]byte(b.String()), &ds)
		if err == nil || !strings.Contains(err.Error(), "maximum nesting depth") {
			t.Fatalf("deep DocumentSymbol err = %v, want maximum nesting depth", err)
		}
	})

	t.Run("moderate recursive SelectionRange still succeeds", func(t *testing.T) {
		t.Parallel()
		const depth = 32
		var b strings.Builder
		for range depth {
			b.WriteString(`{"range":{"start":{"line":0,"character":0},"end":{"line":0,"character":1}},"parent":`)
		}
		b.WriteString(`null`)
		for range depth {
			b.WriteByte('}')
		}
		var sr SelectionRange
		if err := Unmarshal([]byte(b.String()), &sr); err != nil {
			t.Fatalf("valid nested SelectionRange failed: %v", err)
		}
	})

	t.Run("dvStringSliceLenHint capped at 4096", func(t *testing.T) {
		t.Parallel()
		raw := []byte(strings.Repeat(`"",`, 10000) + `""]`)
		if got := dvStringSliceLenHint(raw, 0); got != 4096 {
			t.Fatalf("dvStringSliceLenHint = %d, want 4096", got)
		}
	})
}

func TestMarshalNilUnionPointersAndWorkspaceSymbolLocation(t *testing.T) {
	t.Parallel()

	var nilPT *ProgressToken
	got, err := Marshal(nilPT)
	if err != nil || string(got) != "null" {
		t.Fatalf("Marshal(nil *ProgressToken) = (%q, %v), want (null, nil)", got, err)
	}

	var nilDSR *DocumentSymbolResult
	got, err = Marshal(nilDSR)
	if err != nil || string(got) != "null" {
		t.Fatalf("Marshal(nil *DocumentSymbolResult) = (%q, %v), want (null, nil)", got, err)
	}

	for name, loc := range map[string]WorkspaceSymbolLocation{
		"nil *Location":        (*Location)(nil),
		"nil *LocationUriOnly": (*LocationUriOnly)(nil),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ws := &WorkspaceSymbol{
				BaseSymbolInformation: BaseSymbolInformation{Name: "sym", Kind: SymbolKindFunction},
				Location:              loc,
			}
			got, err := Marshal(ws)
			if err != nil {
				t.Fatalf("Marshal(%s): %v", name, err)
			}
			if !strings.Contains(string(got), `"location":null`) {
				t.Fatalf("Marshal(%s) = %s, want location:null", name, got)
			}
			var b strings.Builder
			enc := jsontext.NewEncoder(&b)
			if err := encodeWorkspaceSymbolLocationTo(enc, loc); err != nil {
				t.Fatalf("encodeWorkspaceSymbolLocationTo(%s): %v", name, err)
			}
			if strings.TrimSpace(b.String()) != "null" {
				t.Fatalf("encodeWorkspaceSymbolLocationTo(%s) = %q, want null", name, b.String())
			}
		})
	}
}

func TestUnionErrorTruncatesHugePayload(t *testing.T) {
	t.Parallel()

	big := `{"bad":"` + strings.Repeat("x", 4096) + `"}`
	var pt ProgressToken
	err := Unmarshal([]byte(big), &pt)
	if err == nil {
		t.Fatal("Unmarshal huge invalid union succeeded, want error")
	}
	if !strings.Contains(err.Error(), "...(truncated)") {
		t.Fatalf("err = %q, want truncated marker", err.Error())
	}
	if len(err.Error()) > 300 {
		t.Fatalf("err length = %d, want <= 300", len(err.Error()))
	}
}

func TestContextCodecURIAndUnionRuntimeHardening(t *testing.T) {
	t.Parallel()

	t.Run("WithLogger(ctx, nil) returns nopLogger", func(t *testing.T) {
		t.Parallel()
		ctx := WithLogger(t.Context(), nil)
		logger := LoggerFromContext(ctx)
		if logger == nil {
			t.Fatal("LoggerFromContext returned nil")
		}
		logger.Info("discarded safely")
	})

	t.Run("Codec raw message parity and nil pointer guards", func(t *testing.T) {
		t.Parallel()
		var c Codec
		var nilRaw *jsonrpc2.RawMessage
		if err := c.Unmarshal([]byte(`1`), nilRaw); err == nil {
			t.Fatal("Unmarshal into nil *jsonrpc2.RawMessage succeeded")
		}
		var nilStd *stdjson.RawMessage
		if err := c.Unmarshal([]byte(`1`), nilStd); err == nil {
			t.Fatal("Unmarshal into nil *stdjson.RawMessage succeeded")
		}
		var out jsonrpc2.RawMessage = jsonrpc2.RawMessage(`prev`)
		if err := c.Unmarshal(nil, &out); err != nil || out != nil {
			t.Fatalf("Unmarshal(nil, &RawMessage) = (%v, %#v), want (nil, nil)", err, out)
		}
		var stdOut stdjson.RawMessage
		if err := c.Unmarshal([]byte(`{"k":1}`), &stdOut); err != nil || string(stdOut) != `{"k":1}` {
			t.Fatalf("Unmarshal stdjson.RawMessage = (%q, %v)", stdOut, err)
		}
		got, err := c.Marshal(stdjson.RawMessage(`{"k":1}`))
		if err != nil || string(got) != `{"k":1}` {
			t.Fatalf("Marshal stdjson.RawMessage = (%q, %v)", got, err)
		}
		got, err = c.Marshal((*stdjson.RawMessage)(nil))
		if err != nil || string(got) != "null" {
			t.Fatalf("Marshal nil *stdjson.RawMessage = (%q, %v)", got, err)
		}
	})

	t.Run("URI.UnmarshalText canonicalizes", func(t *testing.T) {
		t.Parallel()
		var u URI
		if err := Unmarshal([]byte(`"FILE:///tmp/a%20b"`), &u); err != nil {
			t.Fatalf("Unmarshal URI: %v", err)
		}
		if string(u) != "file:///tmp/a%20b" {
			t.Fatalf("URI = %q, want file:///tmp/a%%20b", u)
		}
	})

	t.Run("objectKind clears on later non-string duplicate key", func(t *testing.T) {
		t.Parallel()
		if k, ok := objectKind(jsontext.Value(`{"kind":"create","kind":123}`)); ok || k != "" {
			t.Fatalf("objectKind(dup non-string) = (%q, %v), want (\"\", false)", k, ok)
		}
		if k, ok := objectKind(jsontext.Value(`{"kind":123,"kind":"create"}`)); !ok || k != "create" {
			t.Fatalf("objectKind(dup string last) = (%q, %v), want (\"create\", true)", k, ok)
		}
	})

	t.Run("Nullable and Optional preserve state on failed UnmarshalJSONFrom", func(t *testing.T) {
		t.Parallel()
		got, err := json.Marshal(Nullable[string]{})
		if err != nil || string(got) != "null" {
			t.Fatalf("Marshal unset Nullable = (%q, %v), want (null, nil)", got, err)
		}

		var unsetNull Nullable[int32]
		if err := json.Unmarshal([]byte(`"bad"`), &unsetNull); err == nil {
			t.Fatal("Unmarshal bad int into unset Nullable succeeded")
		}
		if !unsetNull.IsZero() {
			t.Fatalf("failed unmarshal mutated unset Nullable: %#v", unsetNull)
		}

		setNull := NewNullable(int32(42))
		if err := json.Unmarshal([]byte(`"bad"`), &setNull); err == nil {
			t.Fatal("Unmarshal bad int into set Nullable succeeded")
		}
		if v, ok := setNull.Get(); !ok || v != 42 {
			t.Fatalf("failed unmarshal mutated set Nullable: (%d, %v), want (42, true)", v, ok)
		}

		var unsetOpt Optional[int32]
		if err := json.Unmarshal([]byte(`"bad"`), &unsetOpt); err == nil {
			t.Fatal("Unmarshal bad int into unset Optional succeeded")
		}
		if !unsetOpt.IsZero() {
			t.Fatalf("failed unmarshal mutated unset Optional: %#v", unsetOpt)
		}

		setOpt := NewOptional(int32(7))
		if err := json.Unmarshal([]byte(`"bad"`), &setOpt); err == nil {
			t.Fatal("Unmarshal bad int into set Optional succeeded")
		}
		if v, ok := setOpt.Get(); !ok || v != 7 {
			t.Fatalf("failed unmarshal mutated set Optional: (%d, %v), want (7, true)", v, ok)
		}
	})
}

type initializedRecordingServer struct {
	UnimplementedServer
	called int
}

func (s *initializedRecordingServer) Initialized(context.Context, *InitializedParams) error {
	s.called++
	return nil
}

func TestServerInitializedAcceptsEmptyAndNullParams(t *testing.T) {
	t.Parallel()

	for name, params := range map[string]jsonrpc2.RawMessage{
		"nil":   nil,
		"empty": jsonrpc2.RawMessage{},
		"null":  jsonrpc2.RawMessage(`null`),
		"obj":   jsonrpc2.RawMessage(`{}`),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := &initializedRecordingServer{}
			h := ServerHandler(srv, jsonrpc2.MethodNotFoundHandler)
			req := requestOf(t, jsonrpc2.NewNotification(MethodInitialized, params))
			if _, err := h(t.Context(), req); err != nil {
				t.Fatalf("Initialized(%s) err = %v", name, err)
			}
			if srv.called != 1 {
				t.Fatalf("Initialized calls = %d, want 1", srv.called)
			}
		})
	}
}

type ctxBlockingCancelConn struct {
	done           chan struct{}
	notifyStarted  chan struct{}
	notifyReturned chan error
	onCancel       func(jsonrpc2.ID)
	id             jsonrpc2.ID
}

type cancelTestPending struct {
	id       jsonrpc2.ID
	onCancel func(jsonrpc2.ID)
}

func (p *cancelTestPending) ID() jsonrpc2.ID                  { return p.id }
func (p *cancelTestPending) Done() <-chan struct{}            { return nil }
func (p *cancelTestPending) Await(context.Context, any) error { return nil }
func (p *cancelTestPending) Cancel() bool                     { p.onCancel(p.id); return true }
func (p *cancelTestPending) OnCancel(fn func(jsonrpc2.ID))    { p.onCancel = fn }

func (c *ctxBlockingCancelConn) Call(context.Context, string, any, any) (jsonrpc2.ID, error) {
	return jsonrpc2.ID{}, nil
}

func (c *ctxBlockingCancelConn) Send(context.Context, string, any) (jsonrpc2.Pending, error) {
	p := &cancelTestPending{id: c.id}
	c.onCancel = func(id jsonrpc2.ID) {
		if p.onCancel != nil {
			p.onCancel(id)
		}
	}
	return p, nil
}

func (c *ctxBlockingCancelConn) Notify(ctx context.Context, method string, _ any) error {
	if method != MethodCancelRequest {
		return nil
	}
	select {
	case c.notifyStarted <- struct{}{}:
	default:
	}
	<-ctx.Done()
	err := ctx.Err()
	c.notifyReturned <- err
	return err
}

func (c *ctxBlockingCancelConn) Go(context.Context, jsonrpc2.Handler) {}
func (c *ctxBlockingCancelConn) Close() error                         { close(c.done); return nil }
func (c *ctxBlockingCancelConn) Done() <-chan struct{}                { return c.done }
func (c *ctxBlockingCancelConn) Err() error                           { return nil }

func TestSendCancelUnblocksWhenConnCloses(t *testing.T) {
	t.Parallel()

	t.Run("closing conn cancels Notify context promptly", func(t *testing.T) {
		t.Parallel()
		conn := &ctxBlockingCancelConn{
			done:           make(chan struct{}),
			notifyStarted:  make(chan struct{}, 1),
			notifyReturned: make(chan error, 1),
			id:             jsonrpc2.NewNumberID(7),
		}
		pending, err := Send(t.Context(), conn, "textDocument/hover", nil)
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
		pending.Cancel()
		select {
		case <-conn.notifyStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("OnCancel did not invoke Notify")
		}
		_ = conn.Close()
		select {
		case err := <-conn.notifyReturned:
			if err != context.Canceled {
				t.Fatalf("Notify ctx err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Notify context was not cancelled when conn.Done() closed")
		}
	})

	t.Run("cancelling after conn.Done is closed skips Notify", func(t *testing.T) {
		t.Parallel()
		done := make(chan struct{})
		close(done)
		conn := &ctxBlockingCancelConn{
			done:           done,
			notifyStarted:  make(chan struct{}, 1),
			notifyReturned: make(chan error, 1),
			id:             jsonrpc2.NewNumberID(8),
		}
		pending, err := Send(t.Context(), conn, "textDocument/hover", nil)
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
		pending.Cancel()
		select {
		case <-conn.notifyStarted:
			t.Fatal("OnCancel invoked Notify after conn.Done() was already closed")
		case <-time.After(50 * time.Millisecond):
		}
	})
}

func TestPositionsNilMapperSinglePassAndContentChanges(t *testing.T) {
	t.Parallel()

	t.Run("nil and zero Mapper never panic", func(t *testing.T) {
		t.Parallel()
		for _, m := range []*Mapper{nil, {}} {
			if m.Encoding() != PositionEncodingKindUTF16 {
				t.Fatalf("Encoding = %q, want utf-16", m.Encoding())
			}
			if m.SourceLen() != 0 || m.LineCount() != 1 {
				t.Fatalf("SourceLen=%d LineCount=%d", m.SourceLen(), m.LineCount())
			}
			if p := m.OffsetPosition(5); p != (Position{}) {
				t.Fatalf("OffsetPosition = %+v, want zero", p)
			}
			if r := m.OffsetRange(1, 5); r != (Range{}) {
				t.Fatalf("OffsetRange = %+v, want zero", r)
			}
			if o := m.PositionOffset(Position{Line: 2, Character: 3}); o != 0 {
				t.Fatalf("PositionOffset = %d, want 0", o)
			}
			if s, e := m.RangeOffsets(Range{Start: Position{Line: 1}, End: Position{Line: 2}}); s != 0 || e != 0 {
				t.Fatalf("RangeOffsets = (%d, %d), want (0, 0)", s, e)
			}
		}
	})

	t.Run("single-pass ByteRange and RangeToByteOffsets match pairwise conversions", func(t *testing.T) {
		t.Parallel()
		doc := []byte("abc\r\n😀é\rline3\x80\nend")
		for _, enc := range []PositionEncodingKind{PositionEncodingKindUTF8, PositionEncodingKindUTF16, PositionEncodingKindUTF32} {
			m := NewMapper(doc, enc)
			for start := -1; start <= len(doc)+1; start++ {
				for end := -1; end <= len(doc)+1; end++ {
					got := ByteRange(doc, start, end, enc)
					s := max(0, start)
					e := max(s, end)
					want := Range{
						Start: ByteOffsetToPosition(doc, s, enc),
						End:   ByteOffsetToPosition(doc, e, enc),
					}
					if got != want {
						t.Fatalf("enc=%s ByteRange(%d,%d) = %+v, want %+v", enc, start, end, got, want)
					}
					if mg := m.OffsetRange(start, end); mg != want {
						t.Fatalf("enc=%s Mapper.OffsetRange(%d,%d) = %+v, want %+v", enc, start, end, mg, want)
					}
				}
			}

			var positions []Position
			for line := uint32(0); line <= 5; line++ {
				for ch := uint32(0); ch <= 8; ch++ {
					positions = append(positions, Position{Line: line, Character: ch})
				}
			}
			for _, p1 := range positions {
				for _, p2 := range positions {
					rng := Range{Start: p1, End: p2}
					gs, ge := RangeToByteOffsets(doc, rng, enc)
					ws := PositionToByteOffset(doc, p1, enc)
					we := max(ws, PositionToByteOffset(doc, p2, enc))
					if gs != ws || ge != we {
						t.Fatalf("enc=%s RangeToByteOffsets(%+v) = (%d,%d), want (%d,%d)", enc, rng, gs, ge, ws, we)
					}
					ms, me := m.RangeOffsets(rng)
					if ms != ws || me != we {
						t.Fatalf("enc=%s Mapper.RangeOffsets(%+v) = (%d,%d), want (%d,%d)", enc, rng, ms, me, ws, we)
					}
				}
			}
		}
	})

	t.Run("ApplyContentChanges whole-doc skip, in-place edits, and trim", func(t *testing.T) {
		t.Parallel()
		orig := []byte("original-text")
		changes := []TextDocumentContentChangeEvent{
			&TextDocumentContentChangePartial{
				Range: Range{Start: Position{Line: 0, Character: 0}, End: Position{Line: 0, Character: 1}},
				Text:  "ignored",
			},
			&TextDocumentContentChangeWholeDocument{Text: "hello world"},
			&TextDocumentContentChangePartial{
				Range: Range{Start: Position{Line: 0, Character: 5}, End: Position{Line: 0, Character: 11}},
				Text:  " 😀 Go!",
			},
			&TextDocumentContentChangePartial{
				Range: Range{Start: Position{Line: 0, Character: 0}, End: Position{Line: 0, Character: 6}},
				Text:  "",
			},
		}
		got := ApplyContentChanges(orig, changes, PositionEncodingKindUTF16)
		if string(got) != "😀 Go!" {
			t.Fatalf("ApplyContentChanges = %q, want %q", got, "😀 Go!")
		}
		if string(orig) != "original-text" {
			t.Fatalf("orig mutated to %q", orig)
		}

		// Large delete must trim retained backing capacity.
		big := bytes.Repeat([]byte("a"), 16384)
		shrunk := ApplyContentChanges(big, []TextDocumentContentChangeEvent{
			&TextDocumentContentChangePartial{
				Range: Range{Start: Position{Line: 0, Character: 0}, End: Position{Line: 0, Character: 16380}},
				Text:  "",
			},
		}, PositionEncodingKindUTF8)
		if string(shrunk) != "aaaa" {
			t.Fatalf("shrunk = %q, want aaaa", shrunk)
		}
		if cap(shrunk) > 1024 {
			t.Fatalf("shrunk cap = %d, want <= 1024", cap(shrunk))
		}
	})
}
