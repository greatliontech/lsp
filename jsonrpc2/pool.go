// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

import (
	"slices"
	"sync"
)

// encodeBufInitCap is the initial capacity of a pooled encode buffer. It is
// sized to hold a typical small envelope without a reallocation.
const encodeBufInitCap = 256

// encodeBufMaxCap bounds the capacity of buffers returned to the pool, so that
// an occasional very large message does not keep a large buffer pinned for the
// lifetime of the process.
const encodeBufMaxCap = 1 << 16

// encodeBufPool recycles the byte buffers used to append message envelopes.
var encodeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, encodeBufInitCap)
		return &b
	},
}

// getEncodeBuf returns a reset buffer from the pool.
func getEncodeBuf() *[]byte {
	bp := encodeBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

// putEncodeBuf returns bp to the pool unless its backing array has grown beyond
// encodeBufMaxCap, in which case it is dropped so the oversized array can be
// collected.
func putEncodeBuf(bp *[]byte) {
	if cap(*bp) > encodeBufMaxCap {
		return
	}
	encodeBufPool.Put(bp)
}

// cloneBytes returns a copy of src in a freshly allocated, right-sized slice. A
// nil src yields a nil result so that "absent" stays distinguishable from
// "present but empty".
func cloneBytes(src []byte) []byte {
	return slices.Clone(src)
}

// irPool recycles incomingRequest structs across the direct-return dispatch
// path. A pooled request is the per-request context, release token, replied
// flag, and request body in one allocation, so recycling it makes the
// synchronous dispatch path allocation-free.
var irPool = sync.Pool{
	New: func() any {
		return &incomingRequest{}
	},
}

// getIncomingRequest returns a reset request from the pool.
func getIncomingRequest() *incomingRequest {
	return irPool.Get().(*incomingRequest)
}

// putIncomingRequest recycles ir once its handler has returned and its
// context was cancelled (afterHandle): a request whose context nobody asked
// for is reset whole and returned to the pool; one whose context was
// materialized — a derivation, a watcher, a select on Done asked for it —
// keeps its context and leaves the pool for good, its body alone reset
// (INV-W). The runtime's cancellation propagation watches a derived
// context's parent from a goroutine of its own, which reads the parent's Done,
// Err and cause on its own schedule, after the handler returned: a request it
// may still watch cannot be given to the next message, or the watcher would
// read the next request's context — or, before this rule, a nil parent, and
// panic beyond recovery. Every derivation asks the parent for its Done at
// once, so a request whose context was never materialized has no watcher.
// Once Put returns, a pooled ir belongs to the pool and must not be touched;
// the result says whether it was pooled.
func putIncomingRequest(ir *incomingRequest) (pooled bool) {
	ir.mu.Lock()
	watched := ir.realCtx != nil
	ir.mu.Unlock()
	if watched {
		resetRequestBody(ir)
		return false
	}
	resetIncomingRequest(ir)
	irPool.Put(ir)
	return true
}

// resetIncomingRequest zeroes every field of ir so a recycled request carries
// no trace of its previous life.
func resetIncomingRequest(ir *incomingRequest) {
	ir.parent = nil
	ir.realCtx = nil
	ir.realCancel = nil
	ir.canceled = false
	resetRequestBody(ir)
}

// resetRequestBody zeroes what a handler could read of the request it ran —
// the body, the release token, the id, the answered flag — and leaves the
// context fields as they are. Under the jsonrpc2poison build tag the request
// body is scribbled with loud sentinels instead of zeroed, so a handler that
// illegally retained the request observes the poison rather than silently
// reading a recycled request's data.
func resetRequestBody(ir *incomingRequest) {
	ir.request = Request{}
	ir.rel = releaser{}
	ir.id = ID{}
	ir.replied.done.Store(false)
	ir.isCall = false
	poisonRequest(&ir.request)
}
