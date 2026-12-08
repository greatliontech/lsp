// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Conn is the common interface to JSON-RPC clients and servers.
//
// Conn is bidirectional: it has no designated server or client end. It manages
// the JSON-RPC 2.0 protocol on top of a [Stream], correlating responses back to
// the calls that produced them and dispatching incoming requests to a
// [Handler].
//
// A Conn is created with [NewConn] and driven by a single read goroutine that
// is started by [Conn.Go]. The same Conn may be used concurrently for outgoing
// [Conn.Call] and [Conn.Notify] from many goroutines.
type Conn interface {
	// Call invokes method on the peer and waits for the response. It is
	// [Conn.Send] followed by [Pending.Await] under the same ctx and obeys their
	// rules.
	//
	// params is marshaled with the connection's [Codec] before being sent; a nil
	// params sends no parameters. The response result is unmarshaled into result,
	// which may be nil to discard it. The returned [ID] is the id under which the
	// call was sent; it is the zero ID when no id was allocated (the params did
	// not encode, or the connection refused the send).
	//
	// Call returns the error response sent by the peer, the local marshaling or
	// write error, the error that ended the connection, or ctx.Err() if ctx is
	// done before the response arrives. A response that arrives before the
	// cancellation takes effect is returned instead of ctx.Err().
	Call(ctx context.Context, method string, params, result any) (ID, error)

	// Send writes a call for method to the peer and returns once the call's
	// frame is written, without waiting for the response. The returned
	// [Pending] carries the id the call was sent under and yields its outcome.
	//
	// params is marshaled with the connection's [Codec]; a nil params sends no
	// parameters. ctx governs the send alone: a send whose ctx is done before
	// the frame reaches the transport writes nothing and returns ctx.Err(). A
	// send that is refused (the params do not encode, ctx is done, or the
	// connection is closing) returns an error and a nil Pending, and nothing is
	// left to await. A transport write that fails ends the connection and is
	// reported.
	//
	// Any send begun after Send returns is written after the call's frame. The
	// response is registered before the frame is written, so a response that
	// arrives before the caller awaits is kept. Send never waits for a
	// response, so a handler that has not released the read loop may send a
	// call; its response is delivered once the handler returns or releases.
	Send(ctx context.Context, method string, params any) (Pending, error)

	// Notify invokes method on the peer without waiting for a response.
	//
	// params is marshaled with the connection's [Codec]; a nil params sends no
	// parameters.
	Notify(ctx context.Context, method string, params any) error

	// Go starts the connection's read goroutine, dispatching incoming requests
	// to handler. It must be called exactly once per Conn and returns
	// immediately; block on [Conn.Done] to wait for the connection to
	// terminate.
	//
	// Dispatch is direct-return: handler's return values become the response,
	// no per-request reply machinery is allocated, and the request is a pooled
	// concrete value whose method and params are borrowed from the transport
	// frame, valid until the handler returns (see [Handler] for the lifetime
	// contract and [Request.Clone] for retention).
	//
	// By default a request handler runs inline on the read goroutine, so
	// handlers observe requests in wire order and the next message is not read
	// until the current handler returns. A handler that wants to overlap later
	// requests (for example a long-running call, or a server that issues calls
	// back to the peer) must release itself with [Async] or be wrapped with
	// [AsyncHandler]; otherwise a handler that issues a server-initiated
	// [Conn.Call] back into this same connection deadlocks the read goroutine,
	// because the response to that call cannot be read while the read goroutine
	// is blocked running the handler. A server-initiated [Conn.Notify] needs no
	// release, since it never waits for a response. See [Handler] for the full
	// reentrancy contract.
	//
	// Canceling ctx ends the connection as [Conn.Close] does, without the wait:
	// calls awaiting a response end with [ErrClientClosing], running handlers
	// are cancelled, and the underlying stream is closed, which unblocks a read
	// loop waiting on the peer. The termination is a clean shutdown and is not
	// reported by [Conn.Err]; [Conn.Done] closes once the handlers return.
	Go(ctx context.Context, handler Handler)

	// Close ends the connection. It stops accepting new work (sends after it
	// begins return [ErrClientClosing] and answers are no longer written), ends
	// every call awaiting a response with ErrClientClosing, cancels the context
	// of every running handler, closes the underlying stream (which unblocks a
	// write stuck in it), waits for the running handlers to return, and blocks
	// until the connection has fully terminated (the read goroutine has
	// exited). It is therefore bounded by the handlers honouring their context.
	// It reports the stream's close error.
	// After Close returns, [Conn.Done] is already closed.
	Close() error

	// Done returns a channel that is closed when the connection has fully
	// terminated: the read goroutine has exited and all in-flight work has
	// drained.
	Done() <-chan struct{}

	// Err reports the error that terminated the connection, or nil if it was
	// closed cleanly. A clean end of stream ([io.EOF]) is reported as nil.
	Err() error
}

// Option configures a [Conn] created by [NewConn].
type Option func(*conn)

// WithCodec sets the [Codec] used to marshal call params and unmarshal call
// results on the connection. When unset the connection uses [DefaultCodec].
func WithCodec(c Codec) Option {
	return func(cn *conn) {
		if c != nil {
			cn.codec = c
		}
	}
}

// WithPreempter sets the [Preempter] consulted for every incoming request before
// it is dispatched to the handler. The preempter runs inline on the read
// goroutine; a request it handles (by returning a result and an error other than
// [ErrNotHandled]) is answered immediately and never reaches the handler.
func WithPreempter(p Preempter) Option {
	return func(cn *conn) {
		cn.preempter = p
	}
}

// WithErrorObserver installs observe as the connection's error observer: the
// hook for failures the connection survives. A handler reports such a failure
// with [ReportError]; without an observer the report is discarded. observe may
// be called from any goroutine that runs a handler and must not block.
func WithErrorObserver(observe func(error)) Option {
	return func(cn *conn) {
		cn.observe = observe
	}
}

// NewConn creates a connection over stream. The connection does not start
// reading until [Conn.Go] is called.
func NewConn(stream Stream, opts ...Option) Conn {
	c := &conn{
		stream: stream,
		codec:  DefaultCodec,
		done:   make(chan struct{}),
	}
	// The stream is fixed for the connection's lifetime, so resolve the optional
	// concrete-write extension once here instead of type-asserting on every send.
	c.fw, _ = stream.(frameWriter)
	c.state.closer = stream
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// conn is the concrete [Conn]. Its in-flight state is funneled through
// updateInFlight under a single mutex, so that idle detection, shutdown, and
// write-error propagation observe a consistent view.
type conn struct {
	state inFlightState // mutated only inside updateInFlight

	stream    Stream
	fw        frameWriter // stream's concrete-write extension, resolved once; nil if unsupported
	codec     Codec
	preempter Preempter   // optional, consulted before the handler
	observe   func(error) // optional error observer, reached through ReportError

	// handler dispatches every incoming request. It is set once in Go, before
	// the read goroutine starts, and is nil only on client-only connections
	// that never receive requests.
	handler Handler

	done      chan struct{} // closed when the connection is fully terminated
	closeWait chan struct{} // lazily allocated when stream closing starts, closed when Close finishes
	seq       atomic.Int64  // last allocated outgoing call id; advanced under stateMu

	stateMu sync.Mutex
}

// inFlightState records the in-flight calls and requests of a [conn]. It is the
// single source of truth for idle detection and shutdown and is mutated only
// inside conn.updateInFlight while holding conn.stateMu.
type inFlightState struct {
	readErr error // set when the read goroutine exits
	failErr error // set when the connection is ended by a failure: a broken write, a handler panic or notification error, id exhaustion

	// closer shuts down the stream. Ownership of closing is claimed once under
	// stateMu by nil-ing closer, and closer.Close runs outside stateMu so a
	// custom Stream.Close cannot deadlock by re-entering the connection.
	closer        io.Closer
	closeErr      error
	closeFinished bool

	// running holds every incoming request from its registration until its
	// handling ends. It is keyed by the request itself, never by its wire id:
	// the peer may reuse an id as soon as its answer is written, and a request
	// arriving under the reused id must stay registered (and cancellable) for
	// its whole run, whatever the earlier request's bookkeeping does.
	running map[*incomingRequest]struct{}

	outgoingCalls outgoingCallSlots // outstanding generated numeric calls

	connClosing       bool // Close or Go context cancellation has started shutdown
	readLocalShutdown bool // local shutdown was already active when readErr was recorded
	reading           bool // the read goroutine is running

	// goCtx is the context passed to Go, used to recognize clean local shutdown
	// when readIncoming observes ctx cancellation before AfterFunc runs.
	goCtx context.Context

	// stopWatch drops the watch on the context given to Go; nil before Go.
	stopWatch func() bool
}

func (s *inFlightState) localShutdown() bool {
	return s.connClosing || (s.goCtx != nil && s.goCtx.Err() != nil)
}

// idle reports whether no work is in flight. The read goroutine may still be
// running, but nothing else is operating on behalf of the connection.
func (s *inFlightState) idle() bool {
	return s.outgoingCalls.Len() == 0 && len(s.running) == 0
}

// shuttingDown reports the error that should reject new work, or nil. It wraps
// errClosing with the read error or the failure when the connection has ended.
func (s *inFlightState) shuttingDown(errClosing error) error {
	if s.connClosing {
		return errClosing
	}
	if s.readErr != nil {
		return fmt.Errorf("%w: %w", errClosing, s.readErr)
	}
	if s.failErr != nil {
		return fmt.Errorf("%w: %w", errClosing, s.failErr)
	}
	return nil
}

// endWork ends every call awaiting a response with err and cancels the context
// of every running handler. It is the common step of every way the connection
// ends: the read side stopping, a failure, and Close.
func (s *inFlightState) endWork(err error) {
	s.outgoingCalls.Drain(func(id ID, w *waiter) {
		w.deliver(&Response{id: id, err: err})
	})
	for r := range s.running {
		r.cancel()
	}
}

// waiter is the rendezvous for one outgoing call. It is registered in the
// numeric outgoing call slots before the call is written and retired (exactly
// once) by whichever of the read goroutine, the connection's end, or a
// cancellation wins the lock-guarded removal; the winner fixes the outcome and
// closes done.
type waiter struct {
	// raw is the response result the read goroutine copies out of the borrowed
	// frame on the scanned fast path.
	raw RawMessage
	err error

	// response is set for the general DecodeMessage path and when the
	// connection ends.
	response *Response

	done chan struct{} // closed once the outcome is fixed
}

// nullResult is the shared null literal a null response result is recorded
// as; it is never written.
var nullResult = RawMessage("null")

// incomingRequest tracks an incoming request while it is handled. It is itself
// the per-request [context.Context] passed to the handler: cancellation (by the
// read loop on completion, or by write-error propagation) reaches the handler
// through this value, and it carries the parent's deadline and values.
//
// Folding the request context into incomingRequest removes the per-request
// context.WithCancel allocation (the cancelCtx struct plus its CancelFunc
// closure) from the dispatch hot path. The real cancellation machinery is
// created lazily, only the first time Done is observed, by delegating to a
// stdlib context.WithCancel(parent); a handler that never inspects Done (the
// common void path) pays nothing. Deadline and Value delegate to the parent
// without locking so they stay allocation-free.
type incomingRequest struct {
	parent     context.Context
	realCtx    context.Context    // lazily created on first Done
	realCancel context.CancelFunc // cancels realCtx; nil until realCtx is created

	// request is the concrete request being dispatched. It is a value field so
	// the request body shares this struct's single allocation; the handler
	// receives &ir.request (an interior pointer, no extra alloc).
	request Request

	// rel and replied are value fields, not separate heap objects: folding them
	// into incomingRequest means one dispatch-path allocation (this struct) backs
	// the request context, the release token, and the replied flag together. The
	// releaser is reached via &ir.rel (an interior pointer, no extra alloc) for
	// the asyncKey{} value and the dispatch handoff; replied is reached via
	// &ir.replied. The merged struct stays GC-managed exactly as before, so a
	// handler may still retain the request context with no lifetime change.
	rel releaser
	id  ID

	mu      sync.Mutex
	replied repliedFlag

	isCall bool

	canceled bool // cancel was called before realCtx existed
}

// compile-time check that *incomingRequest satisfies context.Context.
var _ context.Context = (*incomingRequest)(nil)

// Deadline implements [context.Context] by delegating to the parent.
func (ir *incomingRequest) Deadline() (deadline time.Time, ok bool) {
	return ir.parent.Deadline()
}

// Value implements [context.Context]. It returns the request's [releaser] for
// the internal asyncKey so that [Async] can release the request without a
// separate context.WithValue wrapper allocation on the dispatch hot path; every
// other key delegates to the parent. It is kept lock-free because the
// synchronous dispatch path may read context values.
func (ir *incomingRequest) Value(key any) any {
	if _, ok := key.(asyncKey); ok && ir.rel.active {
		return &ir.rel
	}
	return ir.parent.Value(key)
}

// Done implements [context.Context]. The cancellation channel is created lazily
// the first time it is requested by delegating to a stdlib
// context.WithCancel(parent), so a handler that never selects on Done (the void
// hot path) never forces the allocation. A cancel that arrived before the first
// Done is replayed onto the freshly created context.
func (ir *incomingRequest) Done() <-chan struct{} {
	ir.mu.Lock()
	defer ir.mu.Unlock()
	if ir.realCtx == nil {
		ir.realCtx, ir.realCancel = context.WithCancel(ir.parent)
		if ir.canceled {
			ir.realCancel()
		}
	}
	return ir.realCtx.Done()
}

// Err implements [context.Context]. When the cancellation channel has been
// materialized it reports the delegate's error; otherwise it reports
// context.Canceled if cancel was already called, and finally falls back to the
// parent's error so a parent deadline or cancellation is visible even when Done
// was never observed.
func (ir *incomingRequest) Err() error {
	ir.mu.Lock()
	defer ir.mu.Unlock()
	switch {
	case ir.realCtx != nil:
		return ir.realCtx.Err()
	case ir.canceled:
		return context.Canceled
	default:
		return ir.parent.Err()
	}
}

// cloneRequestOwned replaces the request's borrowed method and params spans
// with owned copies, in place, so the request remains valid after the read
// loop reuses the transport frame. It runs at the hard-release (Async) escape
// point, on the releasing goroutine, strictly before the read loop can read
// the next frame.
func (ir *incomingRequest) cloneRequestOwned() {
	ir.request.method = strings.Clone(ir.request.method)
	ir.request.params = cloneBytes(ir.request.params)
}

// cancel cancels the request context. If the cancellation channel has not yet
// been materialized, the cancellation is recorded and replayed when Done first
// creates it. cancel is idempotent and safe for concurrent use; it is invoked by
// the read loop when the request completes and by write-error propagation.
func (ir *incomingRequest) cancel() {
	ir.mu.Lock()
	canceler := ir.realCancel
	ir.canceled = true
	ir.mu.Unlock()
	if canceler != nil {
		canceler()
	}
}

// updateInFlight runs f under stateMu to mutate the in-flight state, then closes
// the stream (outside stateMu) and the done channel if the connection has become
// idle while shutting down. All state mutation goes through here so that idle
// detection and shutdown observe a consistent view. Callbacks must not block
// (non-blocking channel operations only) and must not re-enter updateInFlight.
func (c *conn) updateInFlight(f func(s *inFlightState)) {
	var (
		toClose      io.Closer
		stopWatch    func() bool
		closeDoneNow bool
	)

	// Run the locked phase inside a closure with defer Unlock so any panic in f
	// (such as double Go or duplicate slot registration) never leaves stateMu
	// permanently locked.
	func() {
		c.stateMu.Lock()
		defer c.stateMu.Unlock()

		s := &c.state
		f(s)

		select {
		case <-c.done:
			return
		default:
		}

		shut := s.shuttingDown(ErrServerClosing) != nil
		if s.connClosing || s.failErr != nil || (s.idle() && shut) {
			toClose = c.claimCloserLocked()
		}
		if s.idle() && shut && !s.reading && s.closer == nil && (c.closeWait == nil || s.closeFinished) {
			stopWatch = s.stopWatch
			s.stopWatch = nil
			closeDoneNow = true
		}
	}()

	if toClose != nil {
		c.finishCloseStream(toClose)
	}
	if closeDoneNow {
		c.closeDoneOnce()
	}
	if stopWatch != nil {
		stopWatch()
	}
}

func (c *conn) closeDoneOnce() {
	c.stateMu.Lock()
	select {
	case <-c.done:
	default:
		close(c.done)
	}
	c.stateMu.Unlock()
}

// claimCloserLocked claims ownership of closing s.closer under stateMu.
func (c *conn) claimCloserLocked() io.Closer {
	if c.state.closer == nil {
		return nil
	}
	cl := c.state.closer
	c.state.closer = nil
	if c.closeWait == nil {
		c.closeWait = make(chan struct{})
	}
	return cl
}

// finishCloseStream invokes cl.Close outside stateMu, publishes the result, and
// closes done if the connection is now idle and no longer reading.
func (c *conn) finishCloseStream(cl io.Closer) {
	err := cl.Close()

	var (
		stopWatch    func() bool
		closeDoneNow bool
	)
	c.stateMu.Lock()
	s := &c.state
	s.closeErr = err
	s.closeFinished = true
	if c.closeWait != nil {
		close(c.closeWait)
	}
	select {
	case <-c.done:
	default:
		if s.idle() && s.shuttingDown(ErrServerClosing) != nil && !s.reading {
			stopWatch = s.stopWatch
			s.stopWatch = nil
			closeDoneNow = true
		}
	}
	c.stateMu.Unlock()

	if closeDoneNow {
		c.closeDoneOnce()
	}
	if stopWatch != nil {
		stopWatch()
	}
}

// MaxID is the largest request id a connection allocates: the upper bound of
// the LSP integer type, 2^31 - 1. Ids count up from 1; a connection whose next
// id would pass MaxID ends with [ErrIDsExhausted] instead of allocating it.
const MaxID = 1<<31 - 1

// sendCall encodes params, allocates the call's id, registers w as its waiter
// and writes the call frame. It reports whether w was registered; when the
// returned error is non-nil and registered is true, the caller must retire the
// waiter. No id is allocated for a call whose params fail to encode or that
// the connection refuses before registering it.
func (c *conn) sendCall(ctx context.Context, method string, params any, w *waiter) (id ID, registered bool, err error) {
	raw, err := marshalParams(c.codec, params)
	if err != nil {
		return ID{}, false, fmt.Errorf("jsonrpc2: marshaling call parameters: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return ID{}, false, err
	}

	var (
		shutErr   error
		exhausted bool
	)
	c.updateInFlight(func(s *inFlightState) {
		if shutErr = s.shuttingDown(ErrClientClosing); shutErr != nil {
			return
		}
		// The id is allocated under the state lock, together with the waiter's
		// registration, so the exhaustion check and the allocation are one step.
		next := c.seq.Load() + 1
		if next > MaxID {
			exhausted = true
			return
		}
		c.seq.Store(next)
		id = NewNumberID(next)
		s.outgoingCalls.Add(id, w)
	})
	if exhausted {
		c.terminate(ErrIDsExhausted)
		return ID{}, false, ErrIDsExhausted
	}
	if shutErr != nil {
		return ID{}, false, shutErr
	}

	if err := c.writeCall(ctx, id, method, raw); err != nil {
		return id, true, err
	}
	return id, true, nil
}

// Call implements [Conn]: it is Send followed by Await.
func (c *conn) Call(ctx context.Context, method string, params, result any) (ID, error) {
	p, err := c.send(ctx, method, params)
	if err != nil {
		return p.id, err
	}
	return p.id, p.Await(ctx, result)
}

// retireCall removes the outgoing call id from the numeric slots if it is still
// present, reporting whether this call performed the removal. Only the
// goroutine that removes the entry may fix the call's outcome.
func (c *conn) retireCall(id ID) (removed bool) {
	c.updateInFlight(func(s *inFlightState) {
		_, removed = s.outgoingCalls.Take(id)
	})
	return removed
}

// Send implements [Conn].
func (c *conn) Send(ctx context.Context, method string, params any) (Pending, error) {
	p, err := c.send(ctx, method, params)
	if err != nil {
		return nil, err
	}
	return p, nil
}

// send sends a call and returns its pending state. On an error the call is
// retired and nothing is left to await; p.id still reports the id allocated,
// if any.
func (c *conn) send(ctx context.Context, method string, params any) (*pendingCall, error) {
	// The waiter is a value field, so a call costs one allocation for its state
	// and one for its done channel.
	p := &pendingCall{table: c, codec: c.codec}
	p.w.done = make(chan struct{})
	id, registered, err := c.sendCall(ctx, method, params, &p.w)
	p.id = id
	if err != nil {
		if registered {
			c.retireCall(id)
		}
		return p, err
	}
	return p, nil
}

// Pending is a call that has been sent and whose outcome is not yet consumed.
// It is returned by [Conn.Send] once the call's frame is written.
//
// Its outcome is exactly one of: the response result, the peer's error
// response, the cancellation, or the error that ended the connection. A
// response that arrives before the caller awaits is kept. A Pending that is
// neither awaited nor cancelled holds its response until the connection ends,
// when it ends with the connection's error; it never holds [Conn.Close].
//
// A Pending is safe for concurrent use.
type Pending interface {
	// ID reports the id the call was sent under.
	ID() ID

	// Done returns a channel that is closed once the outcome is fixed: the
	// response arrived, the call was cancelled, or the connection ended.
	Done() <-chan struct{}

	// Await waits for the outcome and returns it, unmarshaling a result into
	// result (which may be nil to discard it) with the connection's [Codec].
	// ctx bounds the wait: when ctx is done first, Await cancels the call as
	// Cancel does and returns ctx.Err(); if the response arrived first, Await
	// returns the response. Await may be called more than once and returns the
	// same outcome each time.
	Await(ctx context.Context, result any) error

	// Cancel abandons the call. If its response has not arrived and the
	// connection has not ended, Cancel drops the pending call so that a later
	// response is discarded, makes Await return [context.Canceled], and reports
	// true; it reports true at most once per call. Otherwise it changes
	// nothing and reports false, and Await returns the outcome already fixed.
	Cancel() bool

	// OnCancel registers notify to run once, with the call's id, when the call
	// is cancelled while its response has not arrived: by Cancel or by the
	// context given to Await. It runs on the cancelling goroutine and must not
	// block. Register it before the Pending is shared; a later registration
	// replaces the earlier one.
	OnCancel(notify func(id ID))
}

// callTable is the owner of a sent call's registration: the connection (or
// client) whose outgoing call slots hold its waiter.
type callTable interface {
	// retireCall removes id from the table, reporting whether this call
	// performed the removal and so owns the outcome.
	retireCall(id ID) bool
}

// pendingCall is the [Pending] of every sent call: [Conn.Send]'s, and
// [PipelineClient.Send]'s.
type pendingCall struct {
	table    callTable
	codec    Codec
	id       ID
	w        waiter
	mu       sync.Mutex
	onCancel func(ID)
}

// ID implements [Pending].
func (p *pendingCall) ID() ID { return p.id }

// Done implements [Pending].
func (p *pendingCall) Done() <-chan struct{} { return p.w.done }

// Await implements [Pending].
func (p *pendingCall) Await(ctx context.Context, result any) error {
	select {
	case <-p.w.done:
	case <-ctx.Done():
		if !p.cancel(ctx.Err()) {
			// The response or the connection's end fixed the outcome first.
			<-p.w.done
		}
	}
	return p.outcome(result)
}

// Cancel implements [Pending].
func (p *pendingCall) Cancel() bool { return p.cancel(context.Canceled) }

// cancel retires the call with cause as its outcome if it is still awaiting a
// response, reporting whether it did. The lock-guarded removal makes it the
// single writer of the outcome when it wins.
func (p *pendingCall) cancel(cause error) bool {
	if !p.table.retireCall(p.id) {
		return false
	}
	p.w.err = cause
	close(p.w.done)
	p.mu.Lock()
	notify := p.onCancel
	p.mu.Unlock()
	if notify != nil {
		notify(p.id)
	}
	return true
}

// OnCancel implements [Pending].
func (p *pendingCall) OnCancel(notify func(id ID)) {
	p.mu.Lock()
	p.onCancel = notify
	p.mu.Unlock()
}

// outcome decodes the fixed outcome into result.
func (p *pendingCall) outcome(result any) error {
	w := &p.w
	if w.err != nil {
		return w.err
	}
	data := w.raw
	if resp := w.response; resp != nil {
		if resp.err != nil {
			return resp.err
		}
		data = resp.result
	}
	// The result bytes are the call's own copy, made once when the response
	// was read, so a raw destination takes them as they are instead of being
	// copied again. Only the shared null literal is copied.
	if dst, ok := result.(*RawMessage); ok && dst != nil && len(data) > 0 && &data[0] != &nullResult[0] {
		*dst = data
		return nil
	}
	if err := unmarshalResult(p.codec, data, result); err != nil {
		return fmt.Errorf("jsonrpc2: unmarshaling result: %w", err)
	}
	return nil
}

// Notify implements [Conn].
func (c *conn) Notify(ctx context.Context, method string, params any) error {
	raw, err := marshalParams(c.codec, params)
	if err != nil {
		return fmt.Errorf("jsonrpc2: marshaling notify parameters: %w", err)
	}

	var shutErr error
	c.updateInFlight(func(s *inFlightState) {
		shutErr = s.shuttingDown(ErrClientClosing)
	})
	if shutErr != nil {
		return shutErr
	}

	return c.writeNotification(ctx, method, raw)
}

// frameWriter is the optional, package-internal extension of [Stream] that
// frames a message from its concrete fields, so the connection hot path can emit
// a call, notification, or response without boxing a wire value into the
// [Message] interface (which forces a heap allocation per send). The built-in
// framers implement it; a [Stream] that does not is written through the boxed
// [Stream.Write] fallback.
type frameWriter interface {
	writeCall(ctx context.Context, id ID, method string, params RawMessage) (int64, error)
	writeNotification(ctx context.Context, method string, params RawMessage) (int64, error)
	writeResponse(ctx context.Context, id ID, result RawMessage, err error) (int64, error)
}

// writeCall frames and sends a call envelope from its concrete fields, avoiding
// the per-send Message box on framers that implement frameWriter.
func (c *conn) writeCall(ctx context.Context, id ID, method string, params RawMessage) error {
	if c.fw != nil {
		return c.guardedWrite(ctx, ErrClientClosing, func() (int64, error) {
			return c.fw.writeCall(ctx, id, method, params)
		})
	}
	return c.write(ctx, ErrClientClosing, callWire{id: id, method: method, params: params})
}

// writeNotification frames and sends a notification envelope from its concrete
// fields, avoiding the per-send Message box on framers that implement
// frameWriter.
func (c *conn) writeNotification(ctx context.Context, method string, params RawMessage) error {
	if c.fw != nil {
		return c.guardedWrite(ctx, ErrClientClosing, func() (int64, error) {
			return c.fw.writeNotification(ctx, method, params)
		})
	}
	return c.write(ctx, ErrClientClosing, notificationWire{method: method, params: params})
}

// writeResponse frames and sends a response envelope from its concrete fields,
// avoiding the per-send Message box on framers that implement frameWriter.
func (c *conn) writeResponse(ctx context.Context, id ID, result RawMessage, respErr error) error {
	if c.fw != nil {
		return c.guardedWrite(ctx, ErrServerClosing, func() (int64, error) {
			return c.fw.writeResponse(ctx, id, result, respErr)
		})
	}
	return c.write(ctx, ErrServerClosing, responseWire{id: id, result: result, err: respErr})
}

// guardedWrite performs the shutdown check, runs the stream write effect, and
// propagates an unattributable write failure into the in-flight state, sharing
// the body of write across the concrete frameWriter paths.
func (c *conn) guardedWrite(ctx context.Context, errClosing error, do func() (int64, error)) error {
	var shutErr error
	c.updateInFlight(func(s *inFlightState) {
		shutErr = s.shuttingDown(errClosing)
	})
	if shutErr != nil {
		return shutErr
	}

	_, err := do()
	c.afterWrite(ctx, err)
	return err
}

// write sends msg on the stream after checking that the connection is not
// shutting down, and propagates an unattributable write failure into the
// in-flight state so that in-flight incoming calls are canceled. It is the
// boxed-Message path used for foreign [Stream] implementations and by the batch
// collector; the connection's own call/notification/response sends use the
// concrete writeCall/writeNotification/writeResponse helpers above.
//
// The [Stream] contract already serializes concurrent writers and emits each
// frame contiguously, so write holds no additional lock across the I/O.
func (c *conn) write(ctx context.Context, errClosing error, msg Message) error {
	return c.guardedWrite(ctx, errClosing, func() (int64, error) {
		return c.stream.Write(ctx, msg)
	})
}

// afterWrite ends the connection on a failed write. A send refused before its
// frame reached the transport (its context done) wrote nothing and leaves the
// connection intact; any other failure means the transport is broken and the
// frame boundary may be lost, so the connection ends: calls awaiting a
// response return err and running handlers are cancelled.
func (c *conn) afterWrite(ctx context.Context, err error) {
	if err == nil {
		return
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return
	}
	if errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) || errors.Is(err, net.ErrClosed) {
		var closing bool
		c.updateInFlight(func(s *inFlightState) {
			closing = s.connClosing || (s.goCtx != nil && s.goCtx.Err() != nil)
		})
		if closing {
			return
		}
	}
	c.terminate(err)
}

// terminate ends the connection on a failure: it records err as the
// connection's terminating error (the first one wins), ends every call awaiting
// a response with err, cancels every running handler, and closes the stream so
// the read goroutine unwinds.
func (c *conn) terminate(err error) {
	c.updateInFlight(func(s *inFlightState) {
		if s.failErr == nil {
			s.failErr = err
		}
		s.endWork(err)
	})
}

// Go implements [Conn].
func (c *conn) Go(ctx context.Context, handler Handler) {
	if c.observe != nil {
		ctx = context.WithValue(ctx, observerKey{}, c.observe)
	}
	var start bool
	c.updateInFlight(func(s *inFlightState) {
		if s.reading {
			panic("jsonrpc2: Conn.Go called more than once")
		}
		if s.connClosing || s.readErr != nil || s.failErr != nil {
			return
		}
		c.handler = handler
		s.goCtx = ctx
		s.reading = true
		// Cancelling ctx ends the connection as Close does, even while the read
		// loop is blocked in a read that only closing the transport can end.
		// The watch is dropped once the connection has terminated.
		s.stopWatch = context.AfterFunc(ctx, c.shutdown)
		start = true
	})
	if start {
		go c.readIncoming(ctx)
	}
}

// readIncoming is the read goroutine. It reads frames from the stream,
// correlates responses to waiters, and dispatches requests to the handler until
// the stream returns an error.
//
// A single synchronous request is handled inline on this goroutine, so the
// common path spawns no goroutine. When such an inline handler releases itself
// with [Async], dispatch starts a fresh readIncoming goroutine to take over the
// reader role and reports handedOff=true; this goroutine then returns
// immediately, leaving the handler to finish concurrently and the successor
// reader to own loop termination. The reader role is therefore held by exactly
// one goroutine at a time, and the terminal cleanup below runs exactly once: on
// the goroutine that breaks the loop on a read error, never on a handed-off one.
func (c *conn) readIncoming(ctx context.Context) {
	var err error
	for {
		var (
			next nextRead
			rv   Request
		)
		next, err = c.readNext(ctx, &rv)
		if err != nil {
			break
		}
		if next.invalid != nil {
			// A well-framed body that is not one JSON-RPC message is answered
			// with a null-id error and skipped; the frame boundary is intact.
			c.writeInvalid(ctx, nil, next.invalid)
			continue
		}
		if next.resp != nil {
			c.deliverResponse(next.resp)
			continue
		}
		if next.hasRV {
			if c.handleRequest(ctx, &rv) {
				// The handler released itself with Async; a successor reader owns
				// loop termination from here.
				return
			}
			continue
		}
		if c.dispatch(ctx, next.req, next.msgs, next.batch) {
			// A handler released itself with Async; a successor reader has taken
			// over and owns loop termination. Do not run the terminal cleanup.
			return
		}
	}

	c.updateInFlight(func(s *inFlightState) {
		s.reading = false
		s.readErr = err
		s.readLocalShutdown = s.localShutdown()
		// With the reader stopped, outstanding outgoing calls can never be
		// answered and no answer can be written usefully: end the calls with the
		// terminating error and cancel the running handlers.
		s.endWork(err)
	})
}

// deliver fixes the waiter's outcome as resp. The waiter is delivered to
// exactly once, guarded by the outgoing call slots.
func (w *waiter) deliver(resp *Response) {
	w.response = resp
	w.signal()
}

// signal publishes the outcome already stored in w. The waiter is signalled
// exactly once, by whichever goroutine removed it from the outgoing call slots.
func (w *waiter) signal() { close(w.done) }

// deliverResult copies a borrowed-frame result out of the frame before the
// next read can invalidate it, and fixes it as the waiter's outcome. It is used
// only after the response has been removed from outgoingCalls, so the waiter is
// delivered exactly once. Decoding into the caller's value happens on the
// awaiting goroutine, off the read loop.
func (w *waiter) deliverResult(result RawMessage, respErr error) {
	if respErr != nil {
		w.err = respErr
	} else if isNullLiteral(result) {
		// A null result needs no copy: the shared literal is only ever read,
		// and a raw destination receives its own copy when the caller decodes.
		w.raw = nullResult
	} else {
		w.raw = cloneBytes(result)
	}
	w.signal()
}

// deliverResponse routes an incoming response to its waiting call. The lookup
// and removal happen together under the state lock so that the canceling Call
// and the read goroutine cannot both retire the same waiter.
func (c *conn) deliverResponse(resp *Response) {
	var w *waiter
	c.updateInFlight(func(s *inFlightState) {
		w, _ = s.outgoingCalls.Take(resp.id)
	})
	if w != nil {
		w.deliver(resp)
	}
	// An unmatched response (no pending call) is dropped: it answers a call that
	// was already canceled or never made.
}

// deliverNumberResponse routes an already-scanned numeric response to its waiter
// and unmarshals the borrowed result bytes before the next frame read.
func (c *conn) deliverNumberResponse(idNum int64, result RawMessage, respErr error) {
	id := NewNumberID(idNum)
	var w *waiter
	c.updateInFlight(func(s *inFlightState) {
		w, _ = s.outgoingCalls.Take(id)
	})
	if w != nil {
		w.deliverResult(result, respErr)
	}
	// An unmatched response (no pending call) is dropped: it answers a call that
	// was already canceled or never made.
}

// Close implements [Conn].
func (c *conn) Close() error {
	c.shutdown()
	<-c.done
	return c.closeError()
}

// shutdown ends the connection without waiting for it to terminate: it is
// Close's work, run by Close and when the context given to Go is cancelled.
func (c *conn) shutdown() {
	c.updateInFlight(func(s *inFlightState) {
		s.connClosing = true
		// Ending the connection is the caller's choice: waiting on a wedged peer
		// serves nothing, so calls awaiting a response end now, handlers are
		// asked to stop, and the stream closes at once. Closing it unblocks a
		// Read or Write stuck in the transport (a peer that stopped reading or
		// writing), so the read loop ends and a handler whose answer is stuck
		// completes; termination then waits only for handlers to honour their
		// context.
		s.endWork(ErrClientClosing)
	})
}

// closeError reports the stream's close error after stream closure has finished.
func (c *conn) closeError() error {
	c.stateMu.Lock()
	cw := c.closeWait
	finished := c.state.closeFinished
	err := c.state.closeErr
	c.stateMu.Unlock()
	if cw != nil && !finished {
		<-cw
		c.stateMu.Lock()
		err = c.state.closeErr
		c.stateMu.Unlock()
	}
	return err
}

// Done implements [Conn].
func (c *conn) Done() <-chan struct{} { return c.done }

// Err implements [Conn]. A clean end of stream ([io.EOF]) and the shutdown
// sentinels are reported as nil so that a graceful Close does not surface a
// spurious error.
//
// Cancellation contract: the connection treats cancellation of the context
// passed to [Conn.Go] as a request for a graceful local shutdown, not as a
// connection failure. When the read loop stops because that context is canceled
// or its deadline expires, [context.Canceled] and [context.DeadlineExceeded] are
// folded into the clean-close set and Err reports nil. Genuine transport failures
// (or errors returned by a notification handler when no local shutdown was
// requested) are still surfaced. [Conn.Close] remains the authoritative teardown
// and always reports nil on a clean shutdown.
func (c *conn) Err() error {
	var (
		failErr           error
		readErr           error
		closeErr          error
		readLocalShutdown bool
	)
	c.updateInFlight(func(s *inFlightState) {
		failErr = s.failErr
		readErr = s.readErr
		closeErr = s.closeErr
		readLocalShutdown = s.readLocalShutdown
	})

	var err error
	fromRead := false
	switch {
	case failErr != nil:
		err = failErr
	case readErr != nil && !errors.Is(readErr, io.EOF):
		err = readErr
		fromRead = true
	default:
		err = closeErr
	}

	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}
	if errors.Is(err, ErrServerClosing) || errors.Is(err, ErrClientClosing) {
		return nil
	}
	// Errors caused by closing our own stream or cancelling Go's context are
	// clean only when local shutdown was already active at the moment the read
	// loop observed the error. Later Close or cancel calls never erase an
	// earlier external transport failure.
	if fromRead && readLocalShutdown {
		switch {
		case errors.Is(err, io.ErrClosedPipe),
			errors.Is(err, os.ErrClosed),
			errors.Is(err, net.ErrClosed),
			errors.Is(err, context.Canceled),
			errors.Is(err, context.DeadlineExceeded):
			return nil
		}
	}
	return err
}
