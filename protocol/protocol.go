// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"context"

	"github.com/greatliontech/lsp/jsonrpc2"
)

// Option configures a connection built by [NewServer] or [NewClient].
type Option func(*options)

// options is the configuration [Option] values build.
type options struct {
	chain   func(dispatch jsonrpc2.Handler) jsonrpc2.Handler
	observe func(error)
}

// WithHandlerChain sets the inbound handler chain the connection dispatches
// through. chain receives the typed dispatch to the local [Server] (for
// [NewServer]) or [Client] (for [NewClient]), whose fallback answers an
// unhandled call with MethodNotFound and drops an unhandled notification, and
// returns the handler the connection runs. The parts it may compose are public:
// [ServerHandler] and [ClientHandler] (typed dispatch), [CancelHandler]
// (cancel observation) and [jsonrpc2.Async] or [jsonrpc2.AsyncHandler]
// (release). A chain that dispatches without releasing handles each message on
// the read loop, in wire order.
//
// Without this option, or with a nil chain, the constructors install
// [Handlers]: $/cancelRequest is observed on the read loop and every other
// message is released as it arrives.
func WithHandlerChain(chain func(dispatch jsonrpc2.Handler) jsonrpc2.Handler) Option {
	return func(o *options) {
		o.chain = chain
	}
}

// WithErrorObserver installs observe as the connection's error observer: it
// receives the failures the connection survives, such as a notification whose
// params do not decode, which is dropped. Without an observer such failures are
// discarded. observe may be called from any handler goroutine and must not
// block.
func WithErrorObserver(observe func(error)) Option {
	return func(o *options) {
		o.observe = observe
	}
}

// build applies opts and returns the connection options and the handler chain
// around dispatch.
func build(opts []Option, dispatch jsonrpc2.Handler) ([]jsonrpc2.Option, jsonrpc2.Handler) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	connOpts := []jsonrpc2.Option{jsonrpc2.WithCodec(Codec{})}
	if o.observe != nil {
		connOpts = append(connOpts, jsonrpc2.WithErrorObserver(o.observe))
	}
	if o.chain == nil {
		return connOpts, Handlers(dispatch)
	}
	return connOpts, o.chain(dispatch)
}

// NewServer starts a connection over stream that serves server, and returns the
// context its handlers run under, the connection, and the [Client] dispatcher
// for the peer. The connection encodes and decodes payloads with [Codec].
// Handler contexts carry the Client dispatcher ([ClientFromContext]).
//
// The inbound handler chain is [Handlers] around [ServerHandler] unless
// [WithHandlerChain] supplies another.
//
//nolint:unparam // returned context mirrors NewClient and is part of the stable symmetric API; callers may embed and reuse it
func NewServer(ctx context.Context, server Server, stream jsonrpc2.Stream, opts ...Option) (context.Context, jsonrpc2.Conn, Client) {
	connOpts, handler := build(opts, ServerHandler(server, jsonrpc2.MethodNotFoundHandler))
	conn := jsonrpc2.NewConn(stream, connOpts...)
	client := ClientDispatcher(conn)
	ctx = WithClient(ctx, client)

	conn.Go(ctx, handler)

	return ctx, conn, client
}

// NewClient starts a connection over stream that serves client, and returns
// the context its handlers run under, the connection, and the [Server]
// dispatcher for the peer. The connection encodes and decodes payloads with
// [Codec]. Handler contexts carry the Server dispatcher ([ServerFromContext]).
//
// The inbound handler chain is [Handlers] around [ClientHandler] unless
// [WithHandlerChain] supplies another.
//
//nolint:unparam // returned context mirrors NewServer and is part of the stable symmetric API; callers may embed and reuse it
func NewClient(ctx context.Context, client Client, stream jsonrpc2.Stream, opts ...Option) (context.Context, jsonrpc2.Conn, Server) {
	connOpts, handler := build(opts, ClientHandler(client, jsonrpc2.MethodNotFoundHandler))
	conn := jsonrpc2.NewConn(stream, connOpts...)
	server := ServerDispatcher(conn)
	ctx = WithServer(ctx, server)

	conn.Go(ctx, handler)

	return ctx, conn, server
}
