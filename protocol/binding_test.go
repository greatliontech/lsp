// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/greatliontech/lsp/jsonrpc2"
	"github.com/greatliontech/lsp/uri"
)

// The tests in this file pin the LSP binding's contract (docs/specs/binding.md)
// at the protocol layer: the codec export, the handler chain the constructors
// take, the split call and its cancellation, and the robustness rules of typed
// dispatch.

const waitFor = 5 * time.Second

// peer is the raw, header-framed far end of a pipe: it records every frame
// the connection under test writes and writes frames verbatim.
type peer struct {
	t      *testing.T
	conn   net.Conn
	frames chan []byte
}

// newPeer returns the near end of a pipe (for the connection under test) and
// the raw peer at the far end.
func newPeer(t *testing.T) (net.Conn, *peer) {
	t.Helper()
	a, b := net.Pipe()
	p := &peer{t: t, conn: b, frames: make(chan []byte, 64)}
	go func() {
		defer close(p.frames)
		r := &frameReader{r: b}
		for {
			f, err := r.next()
			if err != nil {
				return
			}
			p.frames <- f
		}
	}()
	t.Cleanup(func() { _ = b.Close() })
	return a, p
}

// frameReader splits a header-framed byte stream into bodies.
type frameReader struct {
	r   io.Reader
	buf []byte
}

func (f *frameReader) next() ([]byte, error) {
	for {
		if head := bytes.Index(f.buf, []byte("\r\n\r\n")); head >= 0 {
			n, err := strconv.Atoi(strings.TrimPrefix(string(f.buf[:head]), "Content-Length: "))
			if err != nil {
				return nil, err
			}
			if len(f.buf) >= head+4+n {
				body := bytes.Clone(f.buf[head+4 : head+4+n])
				f.buf = f.buf[head+4+n:]
				return body, nil
			}
		}
		chunk := make([]byte, 4096)
		n, err := f.r.Read(chunk)
		if err != nil {
			return nil, err
		}
		f.buf = append(f.buf, chunk[:n]...)
	}
}

// frame builds one header frame around body.
func frame(body string) []byte {
	return []byte("Content-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body)
}

// send writes the frames in one transport Write, on its own goroutine.
func (p *peer) send(bodies ...string) {
	var all []byte
	for _, b := range bodies {
		all = append(all, frame(b)...)
	}
	go func() { _, _ = p.conn.Write(all) }()
}

func (p *peer) next() []byte {
	p.t.Helper()
	select {
	case f, ok := <-p.frames:
		if !ok {
			p.t.Fatal("the transport ended before the expected frame")
		}
		return f
	case <-time.After(waitFor):
		p.t.Fatal("no frame written")
		return nil
	}
}

func (p *peer) none(d time.Duration) {
	p.t.Helper()
	select {
	case f, ok := <-p.frames:
		if ok {
			p.t.Fatalf("unexpected frame %s", f)
		}
	case <-time.After(d):
	}
}

type wire struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int64  `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func decode(t *testing.T, f []byte) wire {
	t.Helper()
	var m wire
	if err := json.Unmarshal(f, &m); err != nil {
		t.Fatalf("frame %s: %v", f, err)
	}
	return m
}

func closeConn(t *testing.T, c jsonrpc2.Conn) {
	t.Helper()
	t.Cleanup(func() { _ = c.Close() })
}

// INV-AD: the codec is a public value; a connection built outside the
// constructors with it encodes and decodes exactly as theirs do.
func TestCodecOnOutsideConnectionMatchesConstructors(t *testing.T) {
	t.Parallel()

	one := int32(1)
	sends := []struct {
		method string
		params any
	}{
		{MethodTextDocumentDidChange, &DidChangeTextDocumentParams{
			TextDocument: VersionedTextDocumentIdentifier{TextDocumentIdentifier: TextDocumentIdentifier{URI: "file:///a.go"}, Version: 2},
			ContentChanges: []TextDocumentContentChangeEvent{
				&TextDocumentContentChangePartial{Range: Range{End: Position{Line: 1}}, Text: "x"},
				&TextDocumentContentChangeWholeDocument{Text: "whole"},
			},
		}},
		{MethodInitialize, &InitializeParams{ProcessID: &one}},
		{MethodInitialize, &InitializeParams{}},
		{MethodWorkspaceExecuteCommand, jsonrpc2.RawMessage(`{"command":"c","arguments":[1,{"k":null}]}`)},
		{MethodShutdown, nil},
	}
	replies := []string{
		`{"isIncomplete":true,"items":[{"label":"a","documentation":{"kind":"markdown","value":"*d*"}}]}`,
		`[{"label":"b","documentation":"plain"}]`,
		`null`,
	}

	// outcome holds every frame written and every decoded result, re-encoded
	// so the two connections compare byte for byte.
	type outcome struct {
		frames  [][]byte
		lists   []CompletionResult
		hovers  []*Hover
		decoded []string
	}
	run := func(build func(net.Conn) jsonrpc2.Conn) outcome {
		near, p := newPeer(t)
		conn := build(near)
		closeConn(t, conn)
		var out outcome
		ctx := t.Context()
		for _, s := range sends {
			if err := conn.Notify(ctx, s.method, s.params); err != nil {
				t.Fatalf("Notify(%s): %v", s.method, err)
			}
			out.frames = append(out.frames, p.next())
		}
		for i, r := range replies {
			pc, err := Send(ctx, conn, MethodTextDocumentCompletion, &CompletionParams{})
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			out.frames = append(out.frames, p.next())
			p.send(`{"jsonrpc":"2.0","id":` + strconv.Itoa(i*3+1) + `,"result":` + r + `}`)
			var list CompletionResult
			if err := pc.Await(ctx, &list); err != nil {
				t.Fatalf("Await: %v", err)
			}
			out.lists = append(out.lists, list)
			out.decoded = append(out.decoded, mustMarshal(t, list))

			pc, err = Send(ctx, conn, MethodTextDocumentHover, &HoverParams{})
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			out.frames = append(out.frames, p.next())
			p.send(`{"jsonrpc":"2.0","id":` + strconv.Itoa(i*3+2) + `,"result":null}`)
			var hover *Hover
			if err := pc.Await(ctx, &hover); err != nil {
				t.Fatalf("Await: %v", err)
			}
			out.hovers = append(out.hovers, hover)
			out.decoded = append(out.decoded, mustMarshal(t, hover))

			pc, err = Send(ctx, conn, MethodWorkspaceExecuteCommand, nil)
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			out.frames = append(out.frames, p.next())
			p.send(`{"jsonrpc":"2.0","id":` + strconv.Itoa(i*3+3) + `,"result":` + r + `}`)
			var anyv LSPAny
			if err := pc.Await(ctx, &anyv); err != nil {
				t.Fatalf("Await: %v", err)
			}
			out.decoded = append(out.decoded, string(anyv))
		}
		return out
	}

	constructed := run(func(c net.Conn) jsonrpc2.Conn {
		_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(c))
		return conn
	})
	outside := run(func(c net.Conn) jsonrpc2.Conn {
		conn := jsonrpc2.NewConn(jsonrpc2.NewHeaderStream(c), jsonrpc2.WithCodec(Codec{}))
		conn.Go(t.Context(), jsonrpc2.MethodNotFoundHandler)
		return conn
	})
	if diff := gocmp.Diff(constructed.frames, outside.frames); diff != "" {
		t.Fatalf("outside connection's frames differ from the constructors' (-constructed +outside):\n%s", diff)
	}
	if diff := gocmp.Diff(constructed.decoded, outside.decoded); diff != "" {
		t.Fatalf("outside connection's decoded results differ from the constructors' (-constructed +outside):\n%s", diff)
	}
	// The union and nullable shapes really went through the union-aware codec.
	if !bytes.Contains(constructed.frames[0], []byte(`{"range":{"start":{"line":0,"character":0},"end":{"line":1,"character":0}},"text":"x"},{"text":"whole"}`)) {
		t.Fatalf("union params encoded as %s", constructed.frames[0])
	}
	if !bytes.Contains(constructed.frames[2], []byte(`"processId":null`)) {
		t.Fatalf("required nullable encoded as %s", constructed.frames[2])
	}
	if !bytes.Contains(constructed.frames[3], []byte(`"params":{"command":"c","arguments":[1,{"k":null}]}`)) {
		t.Fatalf("raw params encoded as %s", constructed.frames[3])
	}
	if bytes.Contains(constructed.frames[4], []byte(`"params"`)) {
		t.Fatalf("nil params encoded as %s", constructed.frames[4])
	}
	if list, ok := constructed.lists[0].(*CompletionList); !ok || len(list.Items) != 1 {
		t.Fatalf("union result decoded as %#v", constructed.lists[0])
	} else if doc, ok := list.Items[0].Documentation.(*MarkupContent); !ok || doc.Value != "*d*" {
		t.Fatalf("nested union decoded as %#v", list.Items[0].Documentation)
	}
	if constructed.lists[2] != nil || constructed.hovers[0] != nil {
		t.Fatalf("null results decoded as %#v, %#v", constructed.lists[2], constructed.hovers[0])
	}
}

func mustMarshal(t *testing.T, v any) string {
	t.Helper()
	b, err := Marshal(v)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return string(b)
}

// fixedServer answers ExecuteCommand and records what its handler context
// carries.
type fixedServer struct {
	UnimplementedServer
	sawClient atomic.Bool
}

func (s *fixedServer) ExecuteCommand(ctx context.Context, _ *ExecuteCommandParams) (LSPAny, error) {
	_, ok := ClientFromContext(ctx)
	s.sawClient.Store(ok)
	return LSPAny(`"from the server"`), nil
}

// askingClient calls the server from a released handler through the
// dispatcher its handler context carries.
type askingClient struct {
	UnimplementedClient
	localClient atomic.Bool
}

func (c *askingClient) ShowMessageRequest(ctx context.Context, _ *ShowMessageRequestParams) (*MessageActionItem, error) {
	if _, ok := ClientFromContext(ctx); ok {
		c.localClient.Store(true)
	}
	srv, ok := ServerFromContext(ctx)
	if !ok {
		return nil, errors.New("no server dispatcher in the handler context")
	}
	res, err := srv.ExecuteCommand(ctx, &ExecuteCommandParams{Command: "c"})
	if err != nil {
		return nil, err
	}
	var title string
	if err := json.Unmarshal(res, &title); err != nil {
		return nil, err
	}
	return &MessageActionItem{Title: title}, nil
}

// INV-V, INV-R: the handler context carries the dispatcher for the peer on
// both ends, so a released handler can call the peer through it.
func TestHandlerContextCarriesPeerDispatcher(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	srv := &fixedServer{}
	cli := &askingClient{}
	_, clientConn, _ := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(a))
	closeConn(t, clientConn)
	_, serverConn, client := NewServer(t.Context(), srv, jsonrpc2.NewHeaderStream(b))
	closeConn(t, serverConn)

	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	item, err := client.ShowMessageRequest(ctx, &ShowMessageRequestParams{Message: "m"})
	if err != nil {
		t.Fatalf("ShowMessageRequest: %v", err)
	}
	if item == nil || item.Title != "from the server" {
		t.Fatalf("answer = %+v, want the server's result", item)
	}
	if cli.localClient.Load() {
		t.Fatal("the client end's handler context carries the local Client")
	}
	if !srv.sawClient.Load() {
		t.Fatal("the server end's handler context lacks the Client dispatcher")
	}
}

// inline is a chain that handles every message on the read loop, in wire
// order; a call's answer is computed on the loop and written off it.
func inline(dispatch jsonrpc2.Handler) jsonrpc2.Handler {
	return func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		res, err := dispatch(ctx, req)
		if req.IsCall() {
			jsonrpc2.Async(ctx)
		}
		return res, err
	}
}

// hookClient forwards the notifications and registrations the chain tests
// observe.
type hookClient struct {
	UnimplementedClient
	onPublish    func(u string)
	onRegister   func(id string)
	onUnregister func(id string)
}

func (c *hookClient) PublishDiagnostics(_ context.Context, p *PublishDiagnosticsParams) error {
	if c.onPublish != nil {
		c.onPublish(string(p.URI))
	}
	return nil
}

func (c *hookClient) RegisterCapability(_ context.Context, p *RegistrationParams) error {
	for _, r := range p.Registrations {
		if c.onRegister != nil {
			c.onRegister(r.ID)
		}
	}
	return nil
}

func (c *hookClient) UnregisterCapability(_ context.Context, p *UnregistrationParams) error {
	for _, u := range p.Unregisterations {
		if c.onUnregister != nil {
			c.onUnregister(u.ID)
		}
	}
	return nil
}

func (c *hookClient) WorkDoneProgressCreate(context.Context, *WorkDoneProgressCreateParams) error {
	return nil
}

// INV-V, INV-O: a chain the client constructor takes handles notifications on
// the read loop in wire order: the second publish is not handled until the
// first's handler has returned.
func TestChainHandlesNotificationsInWireOrder(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	entered := make(chan string, 4)
	release := make(chan struct{})
	var calls atomic.Int32
	cli := &hookClient{onPublish: func(u string) {
		entered <- u
		if calls.Add(1) == 1 {
			<-release
		}
	}}
	_, clientConn, _ := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(a), WithHandlerChain(inline))
	closeConn(t, clientConn)
	_, serverConn, client := NewServer(t.Context(), UnimplementedServer{}, jsonrpc2.NewHeaderStream(b))
	closeConn(t, serverConn)
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})

	go func() {
		for _, u := range []string{"file:///a", "file:///b"} {
			_ = client.PublishDiagnostics(context.Background(), &PublishDiagnosticsParams{URI: uri.URI(u)})
		}
	}()
	if got := <-entered; got != "file:///a" {
		t.Fatalf("first handled = %q", got)
	}
	select {
	case u := <-entered:
		t.Fatalf("%q handled while the first publish was still in its handler", u)
	case <-time.After(200 * time.Millisecond):
	}
	released = true
	close(release)
	select {
	case got := <-entered:
		if got != "file:///b" {
			t.Fatalf("second handled = %q", got)
		}
	case <-time.After(waitFor):
		t.Fatal("the second publish was never handled")
	}
}

// INV-V, INV-O: requests handled on the read loop are applied in wire order: a
// registration and its unregistration arriving back to back are applied in
// that order even when the registration is slow.
func TestChainAppliesRegisterBeforeUnregister(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	var (
		mu    sync.Mutex
		order []string
	)
	done := make(chan struct{})
	cli := &hookClient{
		onRegister: func(id string) {
			time.Sleep(100 * time.Millisecond) // a released handler would be overtaken here
			mu.Lock()
			order = append(order, "register:"+id)
			mu.Unlock()
		},
		onUnregister: func(id string) {
			mu.Lock()
			order = append(order, "unregister:"+id)
			mu.Unlock()
			close(done)
		},
	}
	_, conn, _ := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(near), WithHandlerChain(inline))
	closeConn(t, conn)

	p.send(
		`{"jsonrpc":"2.0","id":1,"method":"client/registerCapability","params":{"registrations":[{"id":"w","method":"workspace/didChangeWatchedFiles"}]}}`,
		`{"jsonrpc":"2.0","id":2,"method":"client/unregisterCapability","params":{"unregisterations":[{"id":"w","method":"workspace/didChangeWatchedFiles"}]}}`,
	)
	select {
	case <-done:
	case <-time.After(waitFor):
		t.Fatal("the unregistration was never handled")
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(order, []string{"register:w", "unregister:w"}) {
		t.Fatalf("applied as %v", order)
	}
}

// stallTransport holds its writes while hold is set: the shape of a peer that
// has stopped reading.
type stallTransport struct {
	net.Conn
	hold    atomic.Bool
	release chan struct{}
}

func (s *stallTransport) Write(b []byte) (int, error) {
	if s.hold.Load() {
		<-s.release
	}
	return s.Conn.Write(b)
}

// INV-Q, INV-V: a chain that computes a call's answer on the read loop and
// releases before returning has the answer written off the loop: with another
// sender stuck in the transport, a publish behind the answered request is
// still handled.
func TestChainAnswersOffTheReadLoop(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	tr := &stallTransport{Conn: near, release: make(chan struct{})}
	published := make(chan struct{}, 1)
	cli := &hookClient{onPublish: func(string) { published <- struct{}{} }}
	_, conn, server := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(tr), WithHandlerChain(inline))
	t.Cleanup(func() { _ = conn.Close() })
	t.Cleanup(func() { close(tr.release) }) // runs first: a held write must not outlive the test

	tr.hold.Store(true)
	go func() { _ = server.DidChange(context.Background(), &DidChangeTextDocumentParams{}) }()
	time.Sleep(50 * time.Millisecond) // the sender holds the transport's write lock

	p.send(
		`{"jsonrpc":"2.0","id":1,"method":"window/workDoneProgress/create","params":{"token":"t"}}`,
		`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///a","diagnostics":[]}}`,
	)
	select {
	case <-published:
	case <-time.After(3 * time.Second):
		t.Fatal("the publish behind an inline-answered request waited on the stalled writer")
	}
}

// INV-V, INV-U: without a chain the constructors install Handlers: messages
// are released as they arrive, so a notification is handled while an earlier
// one's handler still runs.
func TestDefaultChainReleasesEveryMessage(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	entered := make(chan string, 4)
	release := make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	cli := &hookClient{onPublish: func(u string) {
		entered <- u
		if calls.Add(1) == 1 {
			<-release
		}
	}}
	_, conn, _ := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(near))
	closeConn(t, conn)
	p.send(
		`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///a","diagnostics":[]}}`,
		`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///b","diagnostics":[]}}`,
	)
	for range 2 {
		select {
		case <-entered:
		case <-time.After(waitFor):
			t.Fatal("a publish waited behind a running handler under the default chain")
		}
	}
}

// startClient builds a client connection against a raw peer.
func startClient(t *testing.T, opts ...Option) (jsonrpc2.Conn, *peer) {
	t.Helper()
	near, p := newPeer(t)
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(near), opts...)
	closeConn(t, conn)
	return conn, p
}

// cancelOf decodes a $/cancelRequest frame's id.
func cancelOf(t *testing.T, f []byte) string {
	t.Helper()
	m := decode(t, f)
	if m.Method != MethodCancelRequest {
		t.Fatalf("frame %s is not a $/cancelRequest", f)
	}
	var params struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(m.Params, &params); err != nil {
		t.Fatalf("cancel params %s: %v", m.Params, err)
	}
	return string(params.ID)
}

// INV-I, INV-N: cancelling a call whose frame is written and whose response
// has not arrived returns it at once with the caller's cancellation and writes
// a $/cancelRequest carrying the call's id, as its own frame after the call's.
func TestCancelWritesCancelRequestAfterTheCall(t *testing.T) {
	t.Parallel()
	conn, p := startClient(t)
	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() { errc <- Call(ctx, conn, MethodTextDocumentHover, &HoverParams{}, nil) }()

	call := decode(t, p.next())
	if call.Method != MethodTextDocumentHover {
		t.Fatalf("first frame = %q, want the call", call.Method)
	}
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Call = %v, want context.Canceled", err)
		}
	case <-time.After(waitFor):
		t.Fatal("Call did not return on cancellation")
	}
	if id := cancelOf(t, p.next()); id != string(call.ID) {
		t.Fatalf("cancel names id %s, want the call's %s", id, call.ID)
	}
	p.none(50 * time.Millisecond)

	// A deadline returns the caller's own cancellation.
	short, cancelShort := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancelShort()
	if err := Call(short, conn, MethodTextDocumentHover, &HoverParams{}, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Call = %v, want context.DeadlineExceeded", err)
	}
	call = decode(t, p.next())
	if id := cancelOf(t, p.next()); id != string(call.ID) {
		t.Fatalf("cancel names id %s, want the call's %s", id, call.ID)
	}
}

// INV-I, INV-AG: $/cancelRequest is written at most once per call, however it
// is cancelled.
func TestCancelWrittenAtMostOnce(t *testing.T) {
	t.Parallel()
	conn, p := startClient(t)
	pc, err := Send(t.Context(), conn, MethodTextDocumentHover, &HoverParams{})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	call := decode(t, p.next())
	if !pc.Cancel() {
		t.Fatal("Cancel of an unanswered call reported nothing to cancel")
	}
	if pc.Cancel() {
		t.Fatal("a second Cancel reported a cancellation")
	}
	done, cancel := context.WithCancel(t.Context())
	cancel()
	if err := pc.Await(done, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Await = %v, want context.Canceled", err)
	}
	if id := cancelOf(t, p.next()); id != string(call.ID) {
		t.Fatalf("cancel names id %s, want %s", id, call.ID)
	}
	p.none(50 * time.Millisecond)
}

// INV-I, INV-AG: a call whose response arrived first writes no cancel, and
// await returns the response.
func TestNoCancelWhenResponseArrivedFirst(t *testing.T) {
	t.Parallel()
	conn, p := startClient(t)
	pc, err := Send(t.Context(), conn, MethodTextDocumentHover, &HoverParams{})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	call := decode(t, p.next())
	p.send(`{"jsonrpc":"2.0","id":` + string(call.ID) + `,"result":{"contents":"doc"}}`)
	select {
	case <-pc.Done():
	case <-time.After(waitFor):
		t.Fatal("the response never arrived")
	}
	done, cancel := context.WithCancel(t.Context())
	cancel()
	var hover *Hover
	if err := pc.Await(done, &hover); err != nil || hover == nil || hover.Contents != String("doc") {
		t.Fatalf("Await = %+v, %v; want the response", hover, err)
	}
	if pc.Cancel() {
		t.Fatal("Cancel after the response reported a cancellation")
	}
	p.none(50 * time.Millisecond)
}

// INV-I, INV-AI: a call refused before its frame reaches the transport,
// including while it waits behind another sender, writes nothing: neither the
// call nor a $/cancelRequest.
func TestRefusedCallWritesNoCancel(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	tr := &stallTransport{Conn: near, release: make(chan struct{})}
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(tr))
	closeConn(t, conn)

	done, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Call(done, conn, MethodTextDocumentHover, &HoverParams{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Call on a done context = %v, want context.Canceled", err)
	}
	p.none(50 * time.Millisecond)

	tr.hold.Store(true)
	go func() { _ = conn.Notify(context.Background(), "ahead", nil) }()
	time.Sleep(50 * time.Millisecond) // the notification holds the write lock
	ctx, cancelQueued := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() { errc <- Call(ctx, conn, MethodTextDocumentHover, &HoverParams{}, nil) }()
	time.Sleep(50 * time.Millisecond) // the call queues behind it
	cancelQueued()
	tr.hold.Store(false)
	close(tr.release)
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("queued Call = %v, want context.Canceled", err)
		}
	case <-time.After(waitFor):
		t.Fatal("the queued call did not return")
	}
	if m := decode(t, p.next()); m.Method != "ahead" {
		t.Fatalf("frame = %q, want only the notification ahead", m.Method)
	}
	p.none(50 * time.Millisecond)
}

// INV-K: a handler cancelled by $/cancelRequest that returns its context's
// error, possibly wrapped, is answered RequestCancelled; a handler that
// returns context.Canceled without a cancel keeps code 0, and a cancelled
// handler that answers otherwise is answered as it returned.
func TestCancelledHandlerAnswersRequestCancelled(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	conn := jsonrpc2.NewConn(jsonrpc2.NewHeaderStream(near), jsonrpc2.WithCodec(Codec{}))
	closeConn(t, conn)
	started := make(chan string, 4)
	conn.Go(t.Context(), Handlers(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		method := req.Method()
		switch method {
		case "unprompted":
			return nil, context.Canceled
		case "wrapped", "answers", "other":
			started <- method
			<-ctx.Done()
			switch method {
			case "answers":
				return "partial", nil
			case "other":
				return nil, errors.New("another failure")
			}
			return nil, fmt.Errorf("gave up: %w", ctx.Err())
		}
		return nil, jsonrpc2.ErrMethodNotFound
	}))

	p.send(`{"jsonrpc":"2.0","id":1,"method":"wrapped"}`)
	<-started
	p.send(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":1}}`)
	if m := decode(t, p.next()); m.Error == nil || jsonrpc2.Code(m.Error.Code) != CodeRequestCancelled {
		t.Fatalf("cancelled handler answered %+v, want RequestCancelled", m.Error)
	}

	p.send(`{"jsonrpc":"2.0","id":2,"method":"answers"}`)
	<-started
	p.send(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":2}}`)
	if m := decode(t, p.next()); m.Error != nil || string(m.Result) != `"partial"` {
		t.Fatalf("cancelled handler's result answered as %+v %s", m.Error, m.Result)
	}

	p.send(`{"jsonrpc":"2.0","id":4,"method":"other"}`)
	<-started
	p.send(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":4}}`)
	if m := decode(t, p.next()); m.Error == nil || m.Error.Code != 0 || m.Error.Message != "another failure" {
		t.Fatalf("cancelled handler's own error answered as %+v", m.Error)
	}

	p.send(`{"jsonrpc":"2.0","id":3,"method":"unprompted"}`)
	if m := decode(t, p.next()); m.Error == nil || m.Error.Code != 0 {
		t.Fatalf("uncancelled context.Canceled answered %+v, want code 0", m.Error)
	}
}

// INV-J: the cancel observer registers a call before the call's handler runs,
// so a cancel read the instant the handler releases the read loop finds it.
func TestCancelHandlerRegistersBeforeHandlerRuns(t *testing.T) {
	t.Parallel()
	var chain jsonrpc2.Handler
	cancelled := make(chan bool, 1)
	cancelReq := requestOf(t, jsonrpc2.NewNotification(MethodCancelRequest, jsonrpc2.RawMessage(`{"id":9}`)))
	chain = CancelHandler(func(ctx context.Context, _ *jsonrpc2.Request) (any, error) {
		// The read loop reads the cancel right behind the call, at the moment
		// the handler releases it.
		if _, err := chain(context.Background(), cancelReq); err != nil {
			return nil, err
		}
		cancelled <- ctx.Err() != nil
		return nil, nil
	})
	if _, err := chain(t.Context(), requestOf(t, jsonrpc2.NewCall(jsonrpc2.NewNumberID(9), "m", nil))); err != nil {
		t.Fatalf("chain: %v", err)
	}
	if !<-cancelled {
		t.Fatal("a cancel read right behind its call did not find it registered")
	}
}

// requestOf builds the dispatch request for msg the way a connection does.
func requestOf(t *testing.T, msg jsonrpc2.Message) *jsonrpc2.Request {
	t.Helper()
	near, far := net.Pipe()
	defer near.Close()
	defer far.Close()
	got := make(chan *jsonrpc2.Request, 1)
	conn := jsonrpc2.NewConn(jsonrpc2.NewHeaderStream(near))
	conn.Go(context.Background(), func(_ context.Context, req *jsonrpc2.Request) (any, error) {
		got <- req.Clone()
		return nil, nil
	})
	body, err := jsonrpc2.EncodeMessage(msg)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = far.Write(frame(string(body)))
		_, _ = io.Copy(io.Discard, far)
	}()
	select {
	case r := <-got:
		_ = conn.Close()
		return r
	case <-time.After(waitFor):
		t.Fatal("request not dispatched")
		return nil
	}
}

// INV-S: a notification whose params do not decode is dropped and reported to
// the error observer, on both ends, including a $/cancelRequest whose id is
// neither a number nor a string; the connection goes on with the next frame.
func TestUndecodableNotificationDroppedAndReported(t *testing.T) {
	t.Parallel()

	t.Run("client end", func(t *testing.T) {
		t.Parallel()
		reported := make(chan error, 4)
		near, p := newPeer(t)
		published := make(chan string, 1)
		cli := &hookClient{onPublish: func(u string) { published <- u }}
		_, conn, _ := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(near), WithErrorObserver(func(err error) { reported <- err }))
		closeConn(t, conn)

		p.send(`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///a","diagnostics":[{"range":{"start":{"line":"x"}}}]}}`)
		select {
		case err := <-reported:
			if !errors.Is(err, jsonrpc2.ErrParse) || !strings.Contains(err.Error(), MethodTextDocumentPublishDiagnostics) {
				t.Fatalf("reported %v, want the dropped publish's parse error", err)
			}
		case <-time.After(waitFor):
			t.Fatal("the undecodable publish was not reported")
		}
		p.send(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":{}}}`)
		select {
		case err := <-reported:
			if !errors.Is(err, jsonrpc2.ErrParse) {
				t.Fatalf("reported %v, want the malformed cancel's parse error", err)
			}
		case <-time.After(waitFor):
			t.Fatal("the malformed cancel was not reported")
		}
		p.send(`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///b","diagnostics":[]}}`)
		select {
		case u := <-published:
			if u != "file:///b" {
				t.Fatalf("published %q", u)
			}
		case <-time.After(waitFor):
			t.Fatal("the connection did not go on after a dropped notification")
		}
		if conn.Err() != nil {
			t.Fatalf("Err = %v", conn.Err())
		}
	})

	t.Run("server end without an observer", func(t *testing.T) {
		t.Parallel()
		near, p := newPeer(t)
		_, conn, _ := NewServer(t.Context(), UnimplementedServer{}, jsonrpc2.NewHeaderStream(near))
		closeConn(t, conn)
		p.send(
			`{"jsonrpc":"2.0","method":"textDocument/didOpen","params":{"textDocument":7}}`,
			`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":true}}`,
			`{"jsonrpc":"2.0","id":1,"method":"shutdown"}`,
		)
		if m := decode(t, p.next()); string(m.ID) != "1" {
			t.Fatalf("answer = %s %+v, want shutdown answered after the dropped notifications", m.ID, m.Error)
		}
		if conn.Err() != nil {
			t.Fatalf("Err = %v", conn.Err())
		}
	})
}

// INV-T: the server end answers a call for a method the chain does not handle
// with MethodNotFound and drops a notification for one.
func TestServerEndUnhandledMethods(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	noticed := make(chan error, 1)
	// The default chain, observed from outside: the notification's handler
	// has returned, with its outcome, before the call is answered is checked.
	chain := func(dispatch jsonrpc2.Handler) jsonrpc2.Handler {
		h := Handlers(dispatch)
		return func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
			res, err := h(ctx, req)
			if !req.IsCall() {
				noticed <- err
			}
			return res, err
		}
	}
	_, conn, _ := NewServer(t.Context(), UnimplementedServer{}, jsonrpc2.NewHeaderStream(near), WithHandlerChain(chain))
	closeConn(t, conn)

	p.send(`{"jsonrpc":"2.0","method":"custom/notice","params":{"x":1}}`, `{"jsonrpc":"2.0","id":1,"method":"custom/ask"}`)
	m := decode(t, p.next())
	if string(m.ID) != "1" || m.Error == nil || jsonrpc2.Code(m.Error.Code) != jsonrpc2.MethodNotFound {
		t.Fatalf("answer = %s %+v, want MethodNotFound for the call", m.ID, m.Error)
	}
	select {
	case err := <-noticed:
		if err != nil {
			t.Fatalf("the unhandled notification's handler returned %v, want it dropped", err)
		}
	case <-time.After(waitFor):
		t.Fatal("the notification was never handled")
	}
	if conn.Err() != nil {
		t.Fatalf("an unhandled notification ended the connection: %v", conn.Err())
	}
}

// INV-AC: URIs decode to the uri package's canonical form, with the scheme
// lower-cased; a string the package cannot canonicalise is kept verbatim and
// the message decodes.
func TestURIDecodeCanonicalFormAndVerbatimFallback(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"FILE:///A":              "file:///A",
		"File:///c:/x":           "file:///c%3A/x",
		"HTTPS://Example.COM/p?": "https://example.com/p",
		"fäil:x":                 "fäil:x",
		"f%6Fo:path":             "f%6Fo:path",
		"foo:////x":              "foo:////x",
	} {
		var item TextDocumentItem
		data := []byte(`{"uri":` + strconv.Quote(in) + `,"languageId":"go","version":1,"text":""}`)
		if err := Unmarshal(data, &item); err != nil {
			t.Fatalf("Unmarshal(%q): %v", in, err)
		}
		if string(item.URI) != want {
			t.Fatalf("%q decoded as %q, want %q", in, item.URI, want)
		}
	}
	var edit WorkspaceEdit
	if err := Unmarshal([]byte(`{"changes":{"FILE:///k":[],"fäil:k":[]}}`), &edit); err != nil {
		t.Fatalf("Unmarshal map keys: %v", err)
	}
	if _, ok := edit.Changes["file:///k"]; !ok {
		t.Fatalf("map key not canonical: %v", edit.Changes)
	}
	if _, ok := edit.Changes["fäil:k"]; !ok {
		t.Fatalf("unparseable map key not kept verbatim: %v", edit.Changes)
	}
}

// INV-AA: a required property missing from the input decodes to its zero value
// without error; on encode a required property is always written, an unset
// nullable one as null and an unset array as [].
func TestRequiredPropertiesDecodeZeroAndEncodeWritten(t *testing.T) {
	t.Parallel()
	var item TextDocumentItem
	if err := Unmarshal([]byte(`{}`), &item); err != nil {
		t.Fatalf("Unmarshal({}): %v", err)
	}
	if item != (TextDocumentItem{}) {
		t.Fatalf("missing required properties decoded as %+v", item)
	}

	for name, tc := range map[string]struct {
		v    any
		want []string
	}{
		"unset nullable":  {&InitializeParams{}, []string{`"processId":null`, `"rootUri":null`}},
		"unset array":     {&PublishDiagnosticsParams{URI: "file:///a"}, []string{`"diagnostics":[]`}},
		"zero scalars":    {&TextDocumentItem{}, []string{`"uri":""`, `"languageId":""`, `"version":0`, `"text":""`}},
		"required struct": {&Location{}, []string{`"range":{"start":{"line":0,"character":0},"end":{"line":0,"character":0}}`}},
	} {
		out, err := Marshal(tc.v)
		if err != nil {
			t.Fatalf("%s: Marshal: %v", name, err)
		}
		for _, w := range tc.want {
			if !bytes.Contains(out, []byte(w)) {
				t.Fatalf("%s: encoded %s, want it to contain %s", name, out, w)
			}
		}
	}
}

// INV-AB: on encode, a union with no value is omitted when the property is
// optional and written null when required; an arm holding a nil pointer is
// written null.
func TestUnionEncodeAbsentAndNilArm(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		v       any
		want    string
		without string
	}{
		"optional union unset": {v: &CompletionItem{Label: "l"}, without: `"documentation"`},
		"optional nil arm":     {v: &CompletionItem{Label: "l", Documentation: (*MarkupContent)(nil)}, want: `"documentation":null`},
		"required union unset": {v: &Hover{}, want: `"contents":null`},
		"required nil arm":     {v: &Hover{Contents: (*MarkupContent)(nil)}, want: `"contents":null`},
		"required arm":         {v: &Hover{Contents: String("s")}, want: `"contents":"s"`},
	} {
		out, err := Marshal(tc.v)
		if err != nil {
			t.Fatalf("%s: Marshal: %v", name, err)
		}
		if tc.want != "" && !bytes.Contains(out, []byte(tc.want)) {
			t.Fatalf("%s: encoded %s, want %s", name, out, tc.want)
		}
		if tc.without != "" && bytes.Contains(out, []byte(tc.without)) {
			t.Fatalf("%s: encoded %s, want no %s", name, out, tc.without)
		}
	}
}

// hoverServer answers Hover and Completion for the two-step test.
type hoverServer struct {
	UnimplementedServer
}

func (hoverServer) Hover(context.Context, *HoverParams) (*Hover, error) {
	return &Hover{Contents: &MarkupContent{Kind: MarkupKindMarkdown, Value: "v"}}, nil
}

func (hoverServer) Completion(context.Context, *CompletionParams) (CompletionResult, error) {
	return &CompletionList{Items: []CompletionItem{{Label: "a"}}}, nil
}

// The split call: every request the typed dispatchers make can be made in two
// steps, with the reply decoded by the codec, and yields what the one-step
// dispatcher method does.
func TestDispatcherRequestsInTwoSteps(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	_, clientConn, server := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(a))
	closeConn(t, clientConn)
	_, serverConn, _ := NewServer(t.Context(), hoverServer{}, jsonrpc2.NewHeaderStream(b))
	closeConn(t, serverConn)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()

	oneHover, err := server.Hover(ctx, &HoverParams{})
	if err != nil {
		t.Fatalf("Hover: %v", err)
	}
	p, err := Send(ctx, clientConn, MethodTextDocumentHover, &HoverParams{})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	var twoHover *Hover
	if err := p.Await(ctx, &twoHover); err != nil {
		t.Fatalf("Await: %v", err)
	}
	if one, two := mustMarshal(t, oneHover), mustMarshal(t, twoHover); one != two {
		t.Fatalf("two-step Hover = %s, one-step = %s", two, one)
	}

	oneList, err := server.Completion(ctx, &CompletionParams{})
	if err != nil {
		t.Fatalf("Completion: %v", err)
	}
	p, err = Send(ctx, clientConn, MethodTextDocumentCompletion, &CompletionParams{})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	var twoList CompletionResult
	if err := p.Await(ctx, &twoList); err != nil {
		t.Fatalf("Await: %v", err)
	}
	if one, two := mustMarshal(t, oneList), mustMarshal(t, twoList); one != two {
		t.Fatalf("two-step Completion = %s, one-step = %s", two, one)
	}
	if _, ok := twoList.(*CompletionList); !ok {
		t.Fatalf("union result decoded as %T", twoList)
	}
}

// waitingClient answers ShowMessageRequest only when its context ends.
type waitingClient struct {
	hookClient
	asked chan struct{}
}

func (c *waitingClient) ShowMessageRequest(ctx context.Context, _ *ShowMessageRequestParams) (*MessageActionItem, error) {
	close(c.asked)
	<-ctx.Done()
	return nil, ctx.Err()
}

// INV-V, INV-J, INV-K: the public parts compose into a chain that handles
// notifications on the read loop, releases the requests that wait on outside
// work before running them, and routes $/cancelRequest to the observer those
// requests are registered with: the peer's cancel reaches the released request,
// which is answered RequestCancelled.
func TestChainRoutesCancelToReleasedRequests(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	published := make(chan string, 1)
	cli := &waitingClient{hookClient: hookClient{onPublish: func(u string) { published <- u }}, asked: make(chan struct{})}
	chain := func(dispatch jsonrpc2.Handler) jsonrpc2.Handler {
		released := CancelHandler(jsonrpc2.AsyncHandler(dispatch))
		return func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
			switch req.Method() {
			case MethodWindowShowMessageRequest, MethodCancelRequest:
				return released(ctx, req)
			}
			return inline(dispatch)(ctx, req)
		}
	}
	_, conn, _ := NewClient(t.Context(), cli, jsonrpc2.NewHeaderStream(near), WithHandlerChain(chain))
	closeConn(t, conn)

	p.send(`{"jsonrpc":"2.0","id":4,"method":"window/showMessageRequest","params":{"type":1,"message":"m"}}`)
	<-cli.asked
	p.send(`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///a","diagnostics":[]}}`)
	select {
	case <-published:
	case <-time.After(waitFor):
		t.Fatal("a publish waited behind the released request")
	}
	p.send(`{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":4}}`)
	m := decode(t, p.next())
	if string(m.ID) != "4" || m.Error == nil || jsonrpc2.Code(m.Error.Code) != CodeRequestCancelled {
		t.Fatalf("answer = %s %+v, want RequestCancelled for the cancelled request", m.ID, m.Error)
	}
}

// closeWithin fails the test unless Close returns within the bound.
func closeWithin(t *testing.T, conn jsonrpc2.Conn) {
	t.Helper()
	closed := make(chan struct{})
	go func() {
		_ = conn.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(waitFor):
		t.Fatal("Close did not return")
	}
}

// INV-L, INV-AI: Close returns while a handler's answer is stuck in the
// transport's Write because the peer stopped reading: Close closes the
// transport, which unblocks the Write, and the handler completes.
func TestCloseReturnsWithAnswerStuckInTransport(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = b.Close() })
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(a))
	// The peer sends one call and never reads: the answer's Write blocks.
	go func() { _, _ = b.Write(frame(`{"jsonrpc":"2.0","id":1,"method":"workspace/workspaceFolders"}`)) }()
	time.Sleep(50 * time.Millisecond) // the answer is in the transport
	closeWithin(t, conn)
}

// The control case: a peer that reads receives the answer, and Close returns.
func TestCloseReturnsWithAnswerRead(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(near))
	p.send(`{"jsonrpc":"2.0","id":1,"method":"workspace/workspaceFolders"}`)
	if m := decode(t, p.next()); string(m.ID) != "1" {
		t.Fatalf("answer = %s, want id 1", m.ID)
	}
	closeWithin(t, conn)
}

// INV-I: cancelling a call returns at once even while another sender is
// stalled in the transport; the $/cancelRequest follows once the transport
// moves.
func TestCancelReturnsWhileTransportStalled(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	tr := &stallTransport{Conn: near, release: make(chan struct{})}
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(tr))
	closeConn(t, conn)

	first, err := Send(t.Context(), conn, MethodTextDocumentHover, &HoverParams{})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	second, err := Send(t.Context(), conn, MethodTextDocumentHover, &HoverParams{})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	firstID, secondID := decode(t, p.next()).ID, decode(t, p.next()).ID

	tr.hold.Store(true)
	go func() { _ = conn.Notify(context.Background(), "ahead", nil) }()
	time.Sleep(50 * time.Millisecond) // the notification holds the transport

	returned := make(chan struct{})
	go func() {
		if !first.Cancel() {
			t.Error("Cancel of an unanswered call reported nothing to cancel")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := second.Await(ctx, nil); !errors.Is(err, context.Canceled) {
			t.Errorf("Await = %v, want context.Canceled", err)
		}
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("cancelling waited on the stalled transport")
	}

	tr.hold.Store(false)
	close(tr.release)
	if m := decode(t, p.next()); m.Method != "ahead" {
		t.Fatalf("frame = %q, want the notification ahead", m.Method)
	}
	got := map[string]bool{cancelOf(t, p.next()): true, cancelOf(t, p.next()): true}
	if !got[string(firstID)] || !got[string(secondID)] {
		t.Fatalf("cancels name %v, want %s and %s", got, firstID, secondID)
	}
	p.none(50 * time.Millisecond)
}

// notifyHoldingChain releases a notification and holds its dispatch until the
// handler context is cancelled, reporting its arrival.
func notifyHoldingChain(arrived chan<- struct{}) func(jsonrpc2.Handler) jsonrpc2.Handler {
	return func(dispatch jsonrpc2.Handler) jsonrpc2.Handler {
		return func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
			if !req.IsCall() {
				jsonrpc2.Async(ctx)
				arrived <- struct{}{}
				<-ctx.Done()
			}
			return dispatch(ctx, req)
		}
	}
}

// INV-S: a notification reaching typed dispatch with a cancelled context is
// dropped, not a failure that ends the connection: Close racing a released
// notification, and the connection's context cancelled, both end cleanly.
func TestCancelledNotificationDroppedAtDispatch(t *testing.T) {
	t.Parallel()
	publish := `{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///a","diagnostics":[]}}`

	t.Run("close racing a released notification", func(t *testing.T) {
		t.Parallel()
		near, p := newPeer(t)
		arrived := make(chan struct{}, 1)
		_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(near), WithHandlerChain(notifyHoldingChain(arrived)))
		p.send(publish)
		<-arrived
		closeWithin(t, conn)
		if err := conn.Err(); err != nil {
			t.Fatalf("Err = %v, want a clean end", err)
		}
	})

	t.Run("the connection's context cancelled", func(t *testing.T) {
		t.Parallel()
		near, p := newPeer(t)
		arrived := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(t.Context())
		_, conn, _ := NewClient(ctx, UnimplementedClient{}, jsonrpc2.NewHeaderStream(near), WithHandlerChain(notifyHoldingChain(arrived)))
		p.send(publish)
		<-arrived
		cancel()
		time.Sleep(20 * time.Millisecond) // the released handler dispatches
		closeWithin(t, conn)
		if err := conn.Err(); err != nil {
			t.Fatalf("Err = %v, want a clean end", err)
		}
	})
}

// INV-X: on a connection the constructors build, raw params pass into the
// frame verbatim (a nil raw value, or a raw null, omits the params member),
// and a raw result decodes to the response's bytes verbatim, owned by the
// caller.
func TestConstructorConnectionPassesRawMessagesVerbatim(t *testing.T) {
	t.Parallel()
	near, p := newPeer(t)
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(near))
	closeConn(t, conn)
	ctx := t.Context()

	raw := jsonrpc2.RawMessage(`{"b": [1, null, "x"] ,"a":{}}`)
	for _, params := range []any{raw, &raw} {
		if err := conn.Notify(ctx, "raw/params", params); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		if f := p.next(); !bytes.Contains(f, []byte(`"params":`+string(raw))) {
			t.Fatalf("frame %s, want the raw params verbatim", f)
		}
	}
	for _, params := range []any{jsonrpc2.RawMessage(nil), jsonrpc2.RawMessage(`null`)} {
		if err := conn.Notify(ctx, "raw/none", params); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		if f := p.next(); bytes.Contains(f, []byte(`"params"`)) {
			t.Fatalf("frame %s, want the params member omitted", f)
		}
	}

	call, err := Send(ctx, conn, "raw/result", nil)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	id := decode(t, p.next()).ID
	result := `{"z": [true, null] , "y":"é"}`
	p.send(`{"jsonrpc":"2.0","id":` + string(id) + `,"result":` + result + `}`)
	var got jsonrpc2.RawMessage
	if err := call.Await(ctx, &got); err != nil || string(got) != result {
		t.Fatalf("Await = %s, %v; want the result verbatim", got, err)
	}
}

// A union member whose value no arm accepts fails with the member's path and
// the union's shape in meta-model terms, not the Go type structurally equal
// unions share: a diagnostic's code is integer|string, decoded by the Go type
// ProgressToken.
func TestUnionDecodeErrorNamesMemberAndShape(t *testing.T) {
	t.Parallel()
	const want = "Diagnostic.code: cannot unmarshal true into integer|string"
	params := `{"uri":"file:///a","diagnostics":[{"range":{"start":{"line":0,"character":0},"end":{"line":0,"character":0}},"message":"m","code":true}]}`

	var p PublishDiagnosticsParams
	if err := Unmarshal([]byte(params), &p); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Unmarshal error = %v, want it to contain %q", err, want)
	}

	reported := make(chan error, 1)
	near, peer := newPeer(t)
	_, conn, _ := NewClient(t.Context(), UnimplementedClient{}, jsonrpc2.NewHeaderStream(near), WithErrorObserver(func(err error) { reported <- err }))
	closeConn(t, conn)
	peer.send(`{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":` + params + `}`)
	select {
	case err := <-reported:
		if !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "ProgressToken") {
			t.Fatalf("reported %q, want it to contain %q and not name ProgressToken", err, want)
		}
	case <-time.After(waitFor):
		t.Fatal("the undecodable publish was not reported")
	}
}

// recordingServer records whether its request method ran.
type recordingServer struct {
	UnimplementedServer
	hovered chan struct{}
}

func (r *recordingServer) Hover(context.Context, *HoverParams) (*Hover, error) {
	r.hovered <- struct{}{}
	return nil, nil
}

// TestRequestMethodAsNotificationDropped pins INV-T's request-method clause on
// both ends: a notification naming a request method of the end's own direction
// is dropped before its handler runs — a handler that would record its run
// does not — and reported to the error observer under
// ErrRequestMethodNotification, the connection going on to answer the next
// call; a request method of the other direction reaches the fallback as
// before.
func TestRequestMethodAsNotificationDropped(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		serverEnd bool
		method    string
		dropped   bool
	}{
		"success: the server end drops a hover sent as a notification":        {serverEnd: true, method: MethodTextDocumentHover, dropped: true},
		"success: the client end drops a registration sent as a notification": {serverEnd: false, method: MethodClientRegisterCapability, dropped: true},
		"success: the server end leaves a client request to the fallback":     {serverEnd: true, method: MethodClientRegisterCapability, dropped: false},
		"success: the client end leaves a server request to the fallback":     {serverEnd: false, method: MethodTextDocumentHover, dropped: false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			reported := make(chan error, 8)
			fallback := make(chan string, 8)
			near, far := net.Pipe()
			peer := jsonrpc2.NewConn(jsonrpc2.NewStream(near), jsonrpc2.WithCodec(Codec{}))
			peer.Go(ctx, jsonrpc2.MethodNotFoundHandler)
			defer peer.Close()
			// The typed handler over a fallback that records what reaches it,
			// on a connection with an observer: the constructors' wiring, the
			// fallback made visible.
			recordFallback := func(_ context.Context, req *jsonrpc2.Request) (any, error) {
				fallback <- strings.Clone(req.Method())
				return jsonrpc2.MethodNotFoundHandler(ctx, req)
			}
			srv := &recordingServer{hovered: make(chan struct{}, 1)}
			served := jsonrpc2.NewConn(jsonrpc2.NewStream(far), jsonrpc2.WithCodec(Codec{}), jsonrpc2.WithErrorObserver(func(err error) { reported <- err }))
			if tc.serverEnd {
				served.Go(ctx, ServerHandler(srv, recordFallback))
			} else {
				served.Go(ctx, ClientHandler(UnimplementedClient{}, recordFallback))
			}
			defer served.Close()

			if err := peer.Notify(ctx, tc.method, jsonrpc2.RawMessage(`{}`)); err != nil {
				t.Fatalf("Notify(%s): %v", tc.method, err)
			}
			// The connection goes on: the next call is answered; by then the
			// notification before it was handled, in wire order.
			var out jsonrpc2.RawMessage
			_, err := peer.Call(ctx, "$/nothing", nil, &out)
			var jerr *jsonrpc2.Error
			if !errors.As(err, &jerr) || jerr.Code != jsonrpc2.MethodNotFound {
				t.Fatalf("the call after the notification: %v", err)
			}
			select {
			case <-served.Done():
				t.Fatal("the connection ended on the notification")
			default:
			}
			// What reached the fallback, in wire order: the call alone
			// where the notification was dropped, the notification before
			// it where the other direction's method fell through.
			var seen []string
			for len(fallback) > 0 {
				seen = append(seen, <-fallback)
			}
			want := "$/nothing"
			if !tc.dropped {
				want = tc.method + " $/nothing"
			}
			if strings.Join(seen, " ") != want {
				t.Fatalf("the fallback saw %q, want %q", strings.Join(seen, " "), want)
			}
			select {
			case <-srv.hovered:
				t.Fatal("the request method's handler ran for the notification")
			default:
			}
			if tc.dropped {
				select {
				case err := <-reported:
					if !errors.Is(err, ErrRequestMethodNotification) || !strings.Contains(err.Error(), tc.method) {
						t.Fatalf("the report: %v", err)
					}
				default:
					t.Fatal("the dropped notification was not reported")
				}
				return
			}
			select {
			case err := <-reported:
				t.Fatalf("the other direction's request method was reported: %v", err)
			default:
			}
		})
	}
}

// TestRequestMethodAsNotificationDroppedThroughTheConstructor pins the clause
// on the wiring a consumer uses: NewServer with its error observer and its
// default chain. The notification is reported and the connection answers the
// call after it.
func TestRequestMethodAsNotificationDroppedThroughTheConstructor(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reported := make(chan error, 8)
	near, far := net.Pipe()
	peer := jsonrpc2.NewConn(jsonrpc2.NewStream(near), jsonrpc2.WithCodec(Codec{}))
	peer.Go(ctx, jsonrpc2.MethodNotFoundHandler)
	defer peer.Close()
	_, served, _ := NewServer(ctx, UnimplementedServer{}, jsonrpc2.NewStream(far), WithErrorObserver(func(err error) { reported <- err }))
	defer served.Close()

	if err := peer.Notify(ctx, MethodTextDocumentHover, jsonrpc2.RawMessage(`{}`)); err != nil {
		t.Fatalf("Notify: %v", err)
	}
	select {
	case err := <-reported:
		if !errors.Is(err, ErrRequestMethodNotification) {
			t.Fatalf("the report: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("the dropped notification was not reported")
	}
	var out jsonrpc2.RawMessage
	_, err := peer.Call(ctx, "$/nothing", nil, &out)
	var jerr *jsonrpc2.Error
	if !errors.As(err, &jerr) || jerr.Code != jsonrpc2.MethodNotFound {
		t.Fatalf("the call after the notification: %v", err)
	}
	select {
	case <-served.Done():
		t.Fatal("the connection ended on the notification")
	default:
	}
}
