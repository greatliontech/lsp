// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"context"
	"errors"
	"fmt"

	"github.com/greatliontech/lsp/jsonrpc2"
)

// CancelHandler returns a [jsonrpc2.Handler] that observes "$/cancelRequest"
// and passes every other message to handler. It is the LSP face of
// [jsonrpc2.CancelHandler], whose registration it uses.
//
// Each inbound call is registered under its id before handler runs, so a cancel
// read the instant handler releases the read loop finds it; its registration
// lasts until handler returns. A "$/cancelRequest" cancels the context of the
// registered call its id names; naming any other id does nothing. A call whose
// context was cancelled this way and whose handler returns that context's
// error ([context.Canceled], possibly wrapped) is answered with
// [ErrRequestCancelled].
//
// A "$/cancelRequest" notification whose params do not decode, or whose id is
// neither a number nor a string, is dropped and reported to the connection's
// error observer ([jsonrpc2.ReportError]); the same request sent as a call is
// answered with a parse error.
//
// CancelHandler itself never releases the read loop: the cancel is observed
// where it is read, in wire order, provided the chain runs CancelHandler on the
// read loop.
func CancelHandler(handler jsonrpc2.Handler) jsonrpc2.Handler {
	registered, canceller := jsonrpc2.CancelHandler(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		result, err := handler(ctx, req)
		if err != nil && errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), jsonrpc2.ErrCancelRequested) {
			return nil, ErrRequestCancelled
		}
		return result, err
	})

	return func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		if req.Method() != MethodCancelRequest {
			return registered(ctx, req)
		}
		id, err := cancelID(req.Params())
		if err != nil {
			if req.IsCall() {
				return nil, err
			}
			jsonrpc2.ReportError(ctx, err)
			return nil, nil
		}
		canceller(id)
		return nil, nil
	}
}

// cancelID decodes the id a $/cancelRequest names.
func cancelID(raw jsonrpc2.RawMessage) (jsonrpc2.ID, error) {
	var params CancelParams
	if err := Unmarshal(raw, &params); err != nil {
		return jsonrpc2.ID{}, replyParseError(err)
	}
	switch id := params.ID.(type) {
	case Integer:
		return jsonrpc2.NewNumberID(int64(id)), nil
	case String:
		return jsonrpc2.NewStringID(string(id)), nil
	default:
		return jsonrpc2.ID{}, replyParseError(fmt.Errorf("malformed cancel id %v", params.ID))
	}
}

// Handlers wraps handler with the standard LSP middleware chain: "$/cancelRequest"
// is observed on the read loop ([CancelHandler]), and every other message is
// released as it arrives ([jsonrpc2.AsyncHandler]), so handlers run
// concurrently and carry no mutual order. Each call is registered with the
// cancel observer before it is released.
func Handlers(handler jsonrpc2.Handler) jsonrpc2.Handler {
	return CancelHandler(jsonrpc2.AsyncHandler(handler))
}

// Send writes a call for method with params to conn and returns once the call's
// frame is written, without waiting for the response. ctx governs the send
// alone; a send refused before its frame reaches the transport returns the
// error, writes nothing (no "$/cancelRequest" either) and leaves nothing to
// await.
//
// Cancelling the returned call while its response has not arrived, by its
// Cancel or by the context given to its Await, returns at once and writes a
// "$/cancelRequest" carrying the call's id, at most once. The notification is
// written off the cancelling goroutine, so a stalled transport never holds the
// canceller; it is best-effort, and a connection that ends first writes
// nothing.
//
// Every request the [Server] and [Client] dispatchers make can be made this
// way, with the method constant and params type the dispatcher uses; Await
// decodes the result with conn's codec, which is [Codec] on the connections
// [NewServer] and [NewClient] build.
func Send(ctx context.Context, conn jsonrpc2.Conn, method string, params any) (jsonrpc2.Pending, error) {
	call, err := conn.Send(ctx, method, params)
	if err != nil {
		return nil, err
	}
	call.OnCancel(func(id jsonrpc2.ID) {
		done := conn.Done()
		if done != nil {
			select {
			case <-done:
				return
			default:
			}
		}
		go func() {
			notifyCtx := context.Background()
			if done != nil {
				var cancel context.CancelFunc
				notifyCtx, cancel = context.WithCancel(notifyCtx)
				defer cancel()
				go func() {
					select {
					case <-done:
						cancel()
					case <-notifyCtx.Done():
					}
				}()
			}
			_ = conn.Notify(notifyCtx, MethodCancelRequest, &CancelParams{ID: idToProgressToken(id)})
		}()
	})

	return call, nil
}

// Call invokes method on conn with params, decoding the response into result.
// It is [Send] followed by Await under ctx: if ctx is done while the call
// awaits its response, Call returns ctx.Err() at once and a "$/cancelRequest"
// is written for the call's id.
func Call(ctx context.Context, conn jsonrpc2.Conn, method string, params, result any) error {
	call, err := Send(ctx, conn, method, params)
	if err != nil {
		return err
	}

	return call.Await(ctx, result)
}

// idToProgressToken converts a request id into the [ProgressToken] union carried
// by [CancelParams]. Ids this end allocates lie in the LSP integer range
// ([jsonrpc2.MaxID]), so a numeric id converts without narrowing.
func idToProgressToken(id jsonrpc2.ID) ProgressToken {
	if n, ok := id.Number(); ok {
		return Integer(n) //nolint:gosec // bounded by jsonrpc2.MaxID
	}
	s, _ := id.StringValue()

	return String(s)
}

// cancelledAtDispatch is typed dispatch's outcome for a message whose context
// is already cancelled: a call is answered [ErrRequestCancelled] without
// running the method; a notification is dropped, because a cancelled context
// is this end's own shutdown (a cancelled connection context, or Close racing
// a released notification) and must not end the connection as a failure.
func cancelledAtDispatch(req *jsonrpc2.Request) (any, error) {
	if !req.IsCall() {
		return nil, nil
	}

	return nil, ErrRequestCancelled
}

// paramsError is the error typed dispatch returns for params that do not
// decode. It is a [jsonrpc2.ErrParse]: a call is answered with ParseError. For a
// notification, typed dispatch drops the message and reports the error to the
// connection's error observer instead of returning it.
type paramsError struct {
	err error
}

// Error implements error.
func (e *paramsError) Error() string { return jsonrpc2.ErrParse.Error() + ": " + e.err.Error() }

// Unwrap exposes [jsonrpc2.ErrParse] and the decode error.
func (e *paramsError) Unwrap() []error { return []error{jsonrpc2.ErrParse, e.err} }

// replyParseError returns the parse error for params that do not decode.
func replyParseError(err error) error {
	return &paramsError{err: err}
}

// typedHandler is the handler both ends dispatch through, over the end's
// typed dispatch: a call whose context is already cancelled is answered
// RequestCancelled and such a notification dropped (cancelledAtDispatch); a
// notification naming a request method of the end's own direction is dropped
// before its handler runs and reported (dropRequestMethodNotification); the
// typed dispatch runs, a notification whose params do not decode dropped and
// reported (dropUndecodable); a method the end's direction does not know goes
// to the fallback. One order of the dispatch's outcomes for both ends.
func typedHandler(dispatch func(ctx context.Context, req *jsonrpc2.Request) (result any, handled bool, err error), requests map[string]bool, fallback jsonrpc2.Handler) jsonrpc2.Handler {
	return func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		if ctx.Err() != nil {
			return cancelledAtDispatch(req)
		}
		if dropRequestMethodNotification(ctx, req, requests) {
			return nil, nil
		}

		result, handled, err := dispatch(ctx, req)
		if handled || err != nil {
			return result, dropUndecodable(ctx, req, err)
		}

		return fallback(ctx, req)
	}
}

// ErrRequestMethodNotification is wrapped by the report of a notification
// naming a request method, which typed dispatch drops before its handler runs
// (INV-T): the method's handler answers, and a notification has nothing to
// answer to.
const ErrRequestMethodNotification = constError("protocol: a request method sent as a notification")

// kindRequest is the meta-model's kind of a method whose handler answers.
const kindRequest = "request"

// requestMethodsOf is the set of the meta-model's request methods an end
// receives: those of the given direction, and those of both.
func requestMethodsOf(direction MessageDirection) map[string]bool {
	set := map[string]bool{}
	for _, m := range Methods {
		if m.Kind == kindRequest && (m.Direction == direction || m.Direction == DirectionBoth) {
			set[m.Method] = true
		}
	}
	return set
}

// serverRequestMethods and clientRequestMethods are the request methods the
// server end and the client end receive.
var (
	serverRequestMethods = requestMethodsOf(DirectionClientToServer)
	clientRequestMethods = requestMethodsOf(DirectionServerToClient)
)

// dropRequestMethodNotification drops a notification that names a request
// method among requests — the end's own direction's — reporting it to the
// connection's error observer, and tells whether it did: the method's handler
// would answer, and a notification cannot be answered, so the peer's message
// is its fault, not this end's (INV-T). A request method of the other
// direction is the fallback's, as any method the end's dispatch does not know.
func dropRequestMethodNotification(ctx context.Context, req *jsonrpc2.Request, requests map[string]bool) bool {
	if req.IsCall() || !requests[req.Method()] {
		return false
	}
	jsonrpc2.ReportError(ctx, fmt.Errorf("%w: dropped %s", ErrRequestMethodNotification, req.Method()))
	return true
}

// dropUndecodable turns a notification's params decode failure into a drop
// reported to the connection's error observer; every other error passes.
func dropUndecodable(ctx context.Context, req *jsonrpc2.Request, err error) error {
	var pe *paramsError
	if err != nil && !req.IsCall() && errors.As(err, &pe) {
		jsonrpc2.ReportError(ctx, fmt.Errorf("protocol: dropped %s notification: %w", req.Method(), err))
		return nil
	}

	return err
}
