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
	"runtime"
	"sync"
	"sync/atomic"
)

// PipelineClient is the pipelined client mode.
//
// It is outside the LSP binding's contract (docs/specs/binding.md): LSP peers
// use [Conn]. Its call table, ids and shutdown are its own; the [Pending] its
// Send returns is the same as Conn's, but the binding's rules on ids,
// cancellation and the connection's end are not promised for it.
//
// It supports concurrent client-driven calls and notifications, but it does not
// dispatch server-initiated requests. The response reader is client-only: for
// frame-capable streams it scans borrowed response views and unmarshals the
// result directly into the waiting call's destination before the next frame can
// invalidate the borrowed bytes.
type PipelineClient struct {
	stream Stream
	frames frameStream
	fw     frameWriter
	codec  Codec

	readErr  error
	writeErr error
	closeErr error
	done     chan struct{}

	writeQueue []pipelineQueuedCall
	calls      callSlots[*pipelineWaiter]

	seq atomic.Int64 // last allocated outgoing call id

	mu sync.Mutex

	writeQueueMu      sync.Mutex
	writeWG           sync.WaitGroup
	closeOnce         sync.Once
	stopWatch         func() bool
	goCtx             context.Context
	reading           bool
	closing           bool
	localClose        bool
	readLocalShutdown bool
	doneClosed        bool
	writeRunning      bool
	writeClosed       bool
}

// NewPipelineClient creates a pipelined client over stream.
func NewPipelineClient(stream Stream, opts ...Option) *PipelineClient {
	probe := &conn{codec: DefaultCodec}
	for _, opt := range opts {
		if opt != nil {
			opt(probe)
		}
	}
	frames, _ := stream.(frameStream)
	fw, _ := stream.(frameWriter)
	return &PipelineClient{
		stream: stream,
		frames: frames,
		fw:     fw,
		codec:  probe.codec,
		done:   make(chan struct{}),
	}
}

var _ Conn = (*PipelineClient)(nil)

// Call implements [Conn].
func (c *PipelineClient) Call(ctx context.Context, method string, params, result any) (ID, error) {
	raw, err := marshalParams(c.codec, params)
	if err != nil {
		return ID{}, fmt.Errorf("jsonrpc2: marshaling call parameters: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return ID{}, err
	}

	w := getPipelineWaiter(result)

	c.mu.Lock()
	if shutErr := c.shuttingDownLocked(); shutErr != nil {
		c.mu.Unlock()
		putPipelineWaiter(w)
		return ID{}, shutErr
	}
	next := c.seq.Load() + 1
	if next > MaxID {
		c.mu.Unlock()
		putPipelineWaiter(w)
		c.fail(ErrIDsExhausted)
		return ID{}, ErrIDsExhausted
	}
	c.seq.Store(next)
	idNum := next
	id := NewNumberID(idNum)
	c.calls.Add(id, w)
	queueWrite := c.frames != nil && c.calls.Len() > 1
	c.mu.Unlock()

	if queueWrite {
		c.enqueueCall(pipelineQueuedCall{ctx: ctx, id: idNum, method: method, params: raw})
	} else if err := c.writeCall(ctx, id, method, raw); err != nil {
		c.afterWrite(ctx, err)
		if c.retireCall(id) {
			putPipelineWaiter(w)
			return id, err
		}
		<-w.ready
		werr := w.err
		putPipelineWaiter(w)
		return id, werr
	}

	select {
	case <-w.ready:
		err := w.err
		putPipelineWaiter(w)
		if err != nil {
			return id, err
		}
		return id, nil
	case <-ctx.Done():
		if c.retireCall(id) {
			putPipelineWaiter(w)
			return id, ctx.Err()
		}
		<-w.ready
		werr := w.err
		putPipelineWaiter(w)
		return id, werr
	}
}

// Send implements [Conn]. The call's frame is written directly, never queued
// behind pipelined calls, so Send returns once it is on the transport.
func (c *PipelineClient) Send(ctx context.Context, method string, params any) (Pending, error) {
	raw, err := marshalParams(c.codec, params)
	if err != nil {
		return nil, fmt.Errorf("jsonrpc2: marshaling call parameters: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	p := &pendingCall{table: c, codec: c.codec}
	p.w.done = make(chan struct{})
	w := &pipelineWaiter{ready: make(chan struct{}, 1), call: &p.w}

	c.mu.Lock()
	if shutErr := c.shuttingDownLocked(); shutErr != nil {
		c.mu.Unlock()
		return nil, shutErr
	}
	next := c.seq.Load() + 1
	if next > MaxID {
		c.mu.Unlock()
		c.fail(ErrIDsExhausted)
		return nil, ErrIDsExhausted
	}
	c.seq.Store(next)
	p.id = NewNumberID(next)
	c.calls.Add(p.id, w)
	c.mu.Unlock()

	if err := c.writeCall(ctx, p.id, method, raw); err != nil {
		c.afterWrite(ctx, err)
		c.retireCall(p.id)
		return nil, err
	}
	return p, nil
}

// Notify implements [Conn].
func (c *PipelineClient) Notify(ctx context.Context, method string, params any) error {
	raw, err := marshalParams(c.codec, params)
	if err != nil {
		return fmt.Errorf("jsonrpc2: marshaling notify parameters: %w", err)
	}

	c.mu.Lock()
	shutErr := c.shuttingDownLocked()
	c.mu.Unlock()
	if shutErr != nil {
		return shutErr
	}

	err = c.writeNotification(ctx, method, raw)
	c.afterWrite(ctx, err)
	return err
}

type pipelineQueuedCall struct {
	ctx    context.Context
	method string
	params RawMessage
	id     int64
}

func (c *PipelineClient) enqueueCall(call pipelineQueuedCall) {
	c.writeQueueMu.Lock()
	if c.writeClosed {
		c.writeQueueMu.Unlock()
		return
	}
	c.writeQueue = append(c.writeQueue, call)
	start := !c.writeRunning
	if start {
		c.writeRunning = true
		c.writeWG.Add(1)
	}
	c.writeQueueMu.Unlock()
	if start {
		go c.writeQueuedCalls()
	}
}

func (c *PipelineClient) stopWriteQueue() {
	c.writeQueueMu.Lock()
	c.writeClosed = true
	clear(c.writeQueue)
	c.writeQueue = c.writeQueue[:0]
	c.writeQueueMu.Unlock()
}

func (c *PipelineClient) writeQueuedCalls() {
	defer c.writeWG.Done()
	// A just-started writer yields once so a burst of concurrent Call goroutines
	// can enqueue behind the first direct writer and be drained by one writer
	// goroutine instead of all contending on the stream write mutex. In the
	// single-call path Call writes directly and never reaches this goroutine.
	runtime.Gosched()

	var spare []pipelineQueuedCall
	for {
		c.writeQueueMu.Lock()
		calls := c.writeQueue
		if len(calls) == 0 {
			if cap(spare) > cap(c.writeQueue) {
				c.writeQueue = spare
			}
			c.writeRunning = false
			c.writeQueueMu.Unlock()
			return
		}
		c.writeQueue = spare[:0]
		c.writeQueueMu.Unlock()

		if err := c.writeQueuedCallFrames(context.Background(), calls); err != nil {
			clear(calls)
			c.writeQueueMu.Lock()
			clear(c.writeQueue)
			c.writeQueue = c.writeQueue[:0]
			c.writeRunning = false
			c.writeQueueMu.Unlock()
			c.afterWrite(context.Background(), err)
			return
		}
		clear(calls)
		spare = calls[:0]
	}
}

func (c *PipelineClient) writeQueuedCallFrames(ctx context.Context, calls []pipelineQueuedCall) error {
	for _, call := range calls {
		writeCtx := ctx
		if call.ctx != nil {
			writeCtx = call.ctx
		}
		if err := c.writeCall(writeCtx, NewNumberID(call.id), call.method, call.params); err != nil {
			if writeCtx.Err() != nil {
				if w := c.retireNumberCall(call.id); w != nil {
					w.deliver(writeCtx.Err())
				}
				continue
			}
			return err
		}
	}
	return nil
}

// Go implements [Conn]. PipelineClient is client-only, so the handler is
// ignored and the read loop only correlates responses.
func (c *PipelineClient) Go(ctx context.Context, _ Handler) {
	c.mu.Lock()
	switch {
	case c.reading:
		c.mu.Unlock()
		panic("jsonrpc2: PipelineClient.Go called more than once")
	case c.doneClosed:
		c.mu.Unlock()
		return
	case c.closing:
		c.mu.Unlock()
		c.stopWriteQueue()
		c.closeStreamOnce()
		c.mu.Lock()
		if !c.reading {
			c.closeDoneLocked()
		}
		c.mu.Unlock()
		return
	default:
		c.reading = true
		c.goCtx = ctx
		c.stopWatch = context.AfterFunc(ctx, c.shutdown)
		c.mu.Unlock()
	}
	go c.readResponses(ctx)
}

func (c *PipelineClient) localShutdownLocked() bool {
	return c.localClose || (c.goCtx != nil && c.goCtx.Err() != nil)
}

func (c *PipelineClient) shutdown() {
	c.mu.Lock()
	c.closing = true
	c.localClose = true
	c.drainCallsLocked(ErrClientClosing)
	c.mu.Unlock()

	c.stopWriteQueue()
	c.closeStreamOnce()

	c.mu.Lock()
	if !c.reading {
		c.closeDoneLocked()
	}
	c.mu.Unlock()
}

func (c *PipelineClient) closeStreamOnce() {
	c.closeOnce.Do(func() {
		err := c.stream.Close()
		c.mu.Lock()
		c.closeErr = err
		c.mu.Unlock()
	})
}

// Close implements [Conn].
func (c *PipelineClient) Close() error {
	c.shutdown()
	<-c.done
	c.writeWG.Wait()
	c.mu.Lock()
	err := c.closeErr
	c.mu.Unlock()
	return err
}

// Done implements [Conn].
func (c *PipelineClient) Done() <-chan struct{} { return c.done }

// Err implements [Conn].
func (c *PipelineClient) Err() error {
	c.mu.Lock()
	writeErr := c.writeErr
	readErr := c.readErr
	closeErr := c.closeErr
	readLocalShutdown := c.readLocalShutdown
	c.mu.Unlock()

	var err error
	fromRead := false
	switch {
	case writeErr != nil:
		err = writeErr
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

func (c *PipelineClient) writeCall(ctx context.Context, id ID, method string, params RawMessage) error {
	if c.fw != nil {
		_, err := c.fw.writeCall(ctx, id, method, params)
		return err
	}
	if c.frames != nil {
		_, err := c.frames.WriteFrame(ctx, appendCallFields(nil, id, method, params))
		return err
	}
	_, err := c.stream.Write(ctx, callWire{id: id, method: method, params: params})
	return err
}

func (c *PipelineClient) writeNotification(ctx context.Context, method string, params RawMessage) error {
	if c.fw != nil {
		_, err := c.fw.writeNotification(ctx, method, params)
		return err
	}
	if c.frames != nil {
		_, err := c.frames.WriteFrame(ctx, appendNotificationFields(nil, method, params))
		return err
	}
	_, err := c.stream.Write(ctx, notificationWire{method: method, params: params})
	return err
}

func (c *PipelineClient) readResponses(ctx context.Context) {
	var err error
	for {
		if err = c.readResponse(ctx); err != nil {
			break
		}
	}
	c.finishRead(err)
}

func (c *PipelineClient) readResponse(ctx context.Context) error {
	if c.frames == nil {
		msg, _, err := c.stream.Read(ctx)
		if err != nil {
			return err
		}
		resp, ok := msg.(*Response)
		if !ok {
			return fmt.Errorf("jsonrpc2: pipeline client received non-response %T", msg)
		}
		c.deliverResponse(resp.id, resp.result, resp.err)
		return nil
	}

	frame, _, err := c.frames.ReadFrame(ctx)
	if err != nil {
		return err
	}
	if isJSONArray(frame) {
		return c.deliverBatchResponse(frame)
	}
	if id, result, ok, _ := scanPipelineResultResponseNumber(frame); ok {
		c.deliverNumberResponse(id, result, nil)
		return nil
	}
	view, err := ScanMessageView(frame)
	if err != nil {
		return fmt.Errorf("jsonrpc2: decoding response: %w", err)
	}
	switch view.Kind {
	case MessageViewResponseResult:
		id, ok := view.ID.ID()
		if !ok {
			return ErrInvalidRequest
		}
		c.deliverResponse(id, RawMessage(view.Result), nil)
		return nil
	case MessageViewResponseError:
		id, ok := view.ID.ID()
		if !ok {
			return ErrInvalidRequest
		}
		respErr, ok := view.Error.Owned()
		if !ok {
			return ErrInvalidRequest
		}
		c.deliverResponse(id, nil, respErr)
		return nil
	default:
		return fmt.Errorf("jsonrpc2: pipeline client received non-response %s", view.Kind)
	}
}

const pipelineResultResponsePrefix = `{"jsonrpc":"2.0","id":`

func isJSONArray(frame []byte) bool {
	i := skipSpace(frame, 0)
	return i < len(frame) && frame[i] == '['
}

func scanPipelineResultResponseNumber(frame []byte) (id int64, result RawMessage, ok bool, err error) {
	i := skipSpace(frame, 0)
	id, result, next, ok, err := scanPipelineResultResponseNumberAt(frame, i)
	if !ok || err != nil {
		return 0, result, ok, err
	}
	if skipSpace(frame, next) != len(frame) {
		return 0, nil, false, ErrInvalidRequest
	}
	return id, result, true, nil
}

func scanPipelineResultResponseNumberAt(frame []byte, i int) (id int64, result RawMessage, next int, ok bool, err error) {
	if !hasLiteralAt(frame, i, pipelineResultResponsePrefix) {
		return 0, nil, i, false, nil
	}
	i += len(pipelineResultResponsePrefix)

	n, next, ok := parsePositiveInt64(frame, i)
	if !ok {
		return 0, nil, i, false, nil
	}
	i = next
	if !hasLiteralAt(frame, i, `,"result":`) {
		return 0, nil, i, false, nil
	}
	i += len(`,"result":`)

	valStart := i
	if hasLiteralAt(frame, i, "null") {
		i += len("null")
		i = skipSpace(frame, i)
		if i >= len(frame) || frame[i] != '}' {
			return 0, nil, i, false, ErrInvalidRequest
		}
		return n, RawMessage(frame[valStart : valStart+len("null")]), i + 1, true, nil
	}

	valEnd, ok := scanValue(frame, i)
	if !ok {
		return 0, nil, i, false, ErrParse
	}
	i = skipSpace(frame, valEnd)
	if i >= len(frame) || frame[i] != '}' {
		return 0, nil, i, false, ErrInvalidRequest
	}
	return n, RawMessage(frame[valStart:valEnd]), i + 1, true, nil
}

func (c *PipelineClient) deliverBatchResponse(frame []byte) error {
	if ok, err := c.deliverFastBatchResponse(frame); ok || err != nil {
		return err
	}

	i := skipSpace(frame, 0)
	spans, ok := scanArrayElements(frame, i)
	if !ok {
		return ErrInvalidRequest
	}
	for _, span := range spans {
		msg, err := DecodeMessage(span)
		if err != nil {
			return fmt.Errorf("jsonrpc2: decoding batch response: %w", err)
		}
		resp, ok := msg.(*Response)
		if !ok {
			return fmt.Errorf("jsonrpc2: pipeline client received non-response %T in batch", msg)
		}
		c.deliverResponse(resp.id, resp.result, resp.err)
	}
	return nil
}

func (c *PipelineClient) deliverFastBatchResponse(frame []byte) (ok bool, err error) {
	i := skipSpace(frame, 0)
	if i >= len(frame) || frame[i] != '[' {
		return false, nil
	}
	i = skipSpace(frame, i+1)
	if i < len(frame) && frame[i] == ']' {
		if skipSpace(frame, i+1) != len(frame) {
			return false, ErrInvalidRequest
		}
		return true, ErrInvalidRequest
	}
	var results []pipelineNumberResult
	for {
		id, result, next, ok, err := scanPipelineResultResponseNumberAt(frame, i)
		if !ok || err != nil {
			return false, nil
		}
		results = append(results, pipelineNumberResult{id: id, result: result})
		i = skipSpace(frame, next)
		if i >= len(frame) {
			return false, nil
		}
		switch frame[i] {
		case ',':
			i = skipSpace(frame, i+1)
			continue
		case ']':
			if skipSpace(frame, i+1) != len(frame) {
				return false, ErrInvalidRequest
			}
			for _, r := range results {
				c.deliverNumberResponse(r.id, r.result, nil)
			}
			return true, nil
		default:
			return false, nil
		}
	}
}

type pipelineNumberResult struct {
	result RawMessage
	id     int64
}

func hasLiteralAt(data []byte, i int, lit string) bool {
	if i < 0 || len(data)-i < len(lit) {
		return false
	}
	for j := range lit {
		if data[i+j] != lit[j] {
			return false
		}
	}
	return true
}

func parsePositiveInt64(data []byte, i int) (n int64, next int, ok bool) {
	if i >= len(data) || data[i] < '1' || data[i] > '9' {
		return 0, i, false
	}
	const maxInt64 = int64(1<<63 - 1)
	for i < len(data) {
		c := data[i]
		if c < '0' || c > '9' {
			break
		}
		digit := int64(c - '0')
		if n > (maxInt64-digit)/10 {
			return 0, i, false
		}
		n = n*10 + digit
		i++
	}
	return n, i, true
}

func (c *PipelineClient) deliverResponse(id ID, result RawMessage, respErr error) {
	w := c.takeCall(id)
	if w == nil {
		return
	}
	c.deliverWaiter(w, result, respErr)
}

func (c *PipelineClient) deliverNumberResponse(id int64, result RawMessage, respErr error) {
	w := c.takeNumberCall(id)
	if w == nil {
		return
	}
	c.deliverWaiter(w, result, respErr)
}

func (c *PipelineClient) deliverWaiter(w *pipelineWaiter, result RawMessage, respErr error) {
	if w.call != nil {
		w.call.deliverResult(result, respErr)
		return
	}
	if respErr != nil {
		w.deliver(respErr)
		return
	}
	if w.result == nil {
		w.deliver(nil)
		return
	}
	if err := unmarshalResult(c.codec, result, w.result); err != nil {
		w.deliver(fmt.Errorf("jsonrpc2: unmarshaling result: %w", err))
		return
	}
	w.deliver(nil)
}

func (c *PipelineClient) retireCall(id ID) bool {
	c.mu.Lock()
	_, ok := c.calls.Take(id)
	c.mu.Unlock()
	return ok
}

func (c *PipelineClient) retireNumberCall(id int64) *pipelineWaiter {
	c.mu.Lock()
	w, _ := c.calls.TakeNumber(id)
	c.mu.Unlock()
	return w
}

func (c *PipelineClient) takeCall(id ID) *pipelineWaiter {
	c.mu.Lock()
	w, _ := c.calls.Take(id)
	c.mu.Unlock()
	return w
}

func (c *PipelineClient) takeNumberCall(id int64) *pipelineWaiter {
	c.mu.Lock()
	w, _ := c.calls.TakeNumber(id)
	c.mu.Unlock()
	return w
}

func (c *PipelineClient) afterWrite(ctx context.Context, err error) {
	if err == nil {
		return
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return
	}
	if errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) || errors.Is(err, net.ErrClosed) {
		c.mu.Lock()
		closing := c.localShutdownLocked()
		c.mu.Unlock()
		if closing {
			return
		}
	}
	c.fail(err)
}

func (c *PipelineClient) fail(err error) {
	c.mu.Lock()
	if c.writeErr == nil {
		c.writeErr = err
	}
	c.closing = true
	c.drainCallsLocked(err)
	c.mu.Unlock()

	c.stopWriteQueue()
	c.closeStreamOnce()

	c.mu.Lock()
	if !c.reading {
		c.closeDoneLocked()
	}
	c.mu.Unlock()
}

func (c *PipelineClient) finishRead(err error) {
	c.mu.Lock()
	c.reading = false
	if c.readErr == nil {
		c.readErr = err
		c.readLocalShutdown = c.localShutdownLocked()
	}
	c.closing = true
	c.drainCallsLocked(err)
	c.mu.Unlock()

	c.stopWriteQueue()
	c.closeStreamOnce()

	c.mu.Lock()
	stopWatch := c.stopWatch
	c.stopWatch = nil
	c.closeDoneLocked()
	c.mu.Unlock()
	if stopWatch != nil {
		stopWatch()
	}
}

func (c *PipelineClient) shuttingDownLocked() error {
	switch {
	case c.closing:
		return ErrClientClosing
	case c.readErr != nil:
		return fmt.Errorf("%w: %w", ErrClientClosing, c.readErr)
	case c.writeErr != nil:
		return fmt.Errorf("%w: %w", ErrClientClosing, c.writeErr)
	case c.doneClosed:
		return ErrClientClosing
	default:
		return nil
	}
}

func (c *PipelineClient) drainCallsLocked(err error) {
	c.calls.Drain(func(_ ID, w *pipelineWaiter) {
		w.deliver(err)
	})
}

func (c *PipelineClient) closeDoneLocked() {
	if !c.doneClosed {
		close(c.done)
		c.doneClosed = true
	}
}

type pipelineWaiter struct {
	ready  chan struct{}
	result any
	err    error

	// call, when non-nil, is the waiter of a call made by Send: the outcome is
	// forwarded to it, and this waiter is never pooled.
	call *waiter
}

func (w *pipelineWaiter) deliver(err error) {
	if w.call != nil {
		w.call.err = err
		w.call.signal()
		return
	}
	w.err = err
	w.ready <- struct{}{}
}

var pipelineWaiterPool = sync.Pool{
	New: func() any {
		return &pipelineWaiter{ready: make(chan struct{}, 1)}
	},
}

func getPipelineWaiter(result any) *pipelineWaiter {
	w := pipelineWaiterPool.Get().(*pipelineWaiter)
	w.result = result
	return w
}

func putPipelineWaiter(w *pipelineWaiter) {
	select {
	case <-w.ready:
	default:
	}
	w.result = nil
	w.err = nil
	pipelineWaiterPool.Put(w)
}
