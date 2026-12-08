// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

import "context"

// SingleClient is the single-flight, caller-owned-read-loop client mode.
//
// It is an alias of [SyncClient] so the current low-latency synchronous client
// becomes the named baseline for the mode split without adding another runtime
// layer.
type SingleClient = SyncClient

// NewSingleClient creates a [SingleClient] over stream.
func NewSingleClient(stream Stream, opts ...Option) (*SingleClient, error) {
	return NewSyncClient(stream, opts...)
}

// Peer is the bidirectional JSON-RPC endpoint mode.
//
// It names the existing [Conn] capability set explicitly: both sides may send
// calls, notifications, and responses, with [Async] required for handlers that
// wait on server-initiated calls.
type Peer = Conn

// NewPeer creates a bidirectional peer endpoint over stream.
func NewPeer(stream Stream, opts ...Option) Peer {
	return NewConn(stream, opts...)
}

// Server is the server-oriented runtime mode.
//
// It currently uses [Conn] because the existing connection already provides the
// server read loop, preemption, async handler release, and batch dispatch. The
// separate name keeps server-only call sites from depending on client-mode
// constructors.
type Server = Conn

// NewServer creates a server endpoint over stream.
func NewServer(stream Stream, opts ...Option) Server {
	return NewConn(stream, opts...)
}

// BatchClient is the raw-frame batch client mode.
//
// It exposes only frame primitives so batch-mode callers can write a complete
// JSON-RPC batch array and read the response frame without passing through the
// single-message [Conn.Call] API. The supplied Stream must be frame-capable; the
// built-in framers satisfy this requirement.
type BatchClient struct {
	stream Stream
	frames frameStream
}

// NewBatchClient creates a raw-frame batch client over stream.
func NewBatchClient(stream Stream) (*BatchClient, error) {
	frames, ok := stream.(frameStream)
	if !ok {
		return nil, errFrameStreamRequired
	}
	return &BatchClient{stream: stream, frames: frames}, nil
}

// WriteFrame writes one already-encoded JSON frame.
func (c *BatchClient) WriteFrame(ctx context.Context, data []byte) (int64, error) {
	return c.frames.WriteFrame(ctx, data)
}

// ReadFrame reads one raw JSON response frame.
func (c *BatchClient) ReadFrame(ctx context.Context) (data []byte, n int64, err error) {
	return c.frames.ReadFrame(ctx)
}

// Close closes the underlying stream.
func (c *BatchClient) Close() error {
	return c.stream.Close()
}

// BatchServer is the batch-capable server endpoint mode.
//
// It names the existing Conn batch dispatch path explicitly. New batch-only
// server APIs can grow behind this type without changing single-client or peer
// constructors.
type BatchServer struct {
	Conn
}

// NewBatchServer creates a batch-capable server endpoint over stream.
func NewBatchServer(stream Stream, opts ...Option) *BatchServer {
	return &BatchServer{Conn: NewConn(stream, opts...)}
}

const errFrameStreamRequired = constError("jsonrpc2: batch mode requires a frame-capable stream")
