# jsonrpc2

Forked from `go.lsp.dev/jsonrpc2` v1.0.1. See the [module README](../README.md).

Package `jsonrpc2` is a fast, allocation-conscious implementation of the
[JSON-RPC 2.0](https://www.jsonrpc.org/specification) wire protocol for Go,
designed for Language Server Protocol (LSP) and Model Context Protocol (MCP)
style transports.

## Overview

The library is built around a reflection-free wire core plus pluggable framing,
a swappable payload codec, and a bidirectional connection state machine:

- **Reflection-free envelope.** Message envelopes are encoded by appending
  directly into a pooled byte buffer and decoded with a single-pass span
  scanner, so the hot path performs no reflection and copies each payload at most
  once. Reflection is confined to the user payload (`params` / `result`) and only
  through a swappable codec.
- **Symmetric peer connection.** A `Conn` is a bidirectional peer that can both
  issue and answer calls, notifications, responses, and errors — the shape LSP
  requires.
- **Batch, cancellation, bounded shutdown.** JSON-RPC 2.0 batch arrays and
  per-request cancellation are supported. `Close` ends every call awaiting a
  response, cancels every running handler, closes the transport (unblocking a
  write stuck on a peer that stopped reading), and returns once the handlers
  have returned.
- **Two wire framings and a pluggable codec.** Newline-delimited JSON (MCP
  stdio) and LSP `Content-Length` header framing. The payload codec defaults to
  `encoding/json/v2` and can be swapped per connection.
- **Explicit fast-path modes.** `Conn`/`Peer` stay bidirectional, `SingleClient`
  is the serialized caller-owned-read-loop path, `PipelineClient` is a
  concurrent client-only mode, and `BatchClient` exposes raw frame batch I/O.

## Install

```sh
go get github.com/greatliontech/lsp/jsonrpc2@latest
```

The module requires Go 1.26 or later. The importable core depends only on
[`github.com/go-json-experiment/json`](https://github.com/go-json-experiment/json)
(encoding/json/v2), with no assembly, JIT, or heavy transitive dependencies
entering the core module graph.

## Runtime modes and borrowed views

Choose the smallest mode that matches the workload, because the fast paths are
not all interchangeable:

- `NewConn` / `NewPeer`: bidirectional JSON-RPC peer mode. Use it for LSP-style
  connections where either side may send calls, notifications, responses, and
  server-initiated requests.
- `NewSingleClient` / `NewSyncClient`: serialized single-flight client mode. The
  caller owns the read loop for each `Call`, so it avoids the background-reader
  hand-off, but only one call may be outstanding and server-initiated requests
  are not dispatched.
- `NewPipelineClient`: concurrent client-only mode. It uses generated numeric
  IDs, open-addressed call slots, pooled waiters, and a canonical success-response scanner
  for the common response shape. Start its response reader with `Go` once, and use
  `Conn`/`Peer` instead when the remote can initiate requests.
- `NewBatchClient`: raw-frame batch mode for callers that already build a JSON
  batch array and want to write/read one frame without routing each member
  through `Conn.Call`.

For parser-only experimental fast paths, `ScanMessageView`, `ScanFrameView`, and
`AppendRequestViews` return borrowed spans over caller-owned frame bytes. Those
views are valid only while the source frame remains valid and unmodified, so call
`Clone`/`Owned` before retaining data beyond the callback or read iteration. They
are not a default replacement for `DecodeMessage`/`ParseRequests`: the current
corpus proves zero allocations and targeted wins, but not a universal ns/op win
across invalid and small single-message inputs.

## Quickstart

### Client: issue a call

```go
package main

import (
	"context"
	"log"
	"net"

	"github.com/greatliontech/lsp/jsonrpc2"
)

func main() {
	ctx := context.Background()

	nc, err := net.Dial("tcp", "127.0.0.1:4389")
	if err != nil {
		log.Fatal(err)
	}

	// NewStream uses the LSP Content-Length header framing by default.
	conn := jsonrpc2.NewConn(jsonrpc2.NewStream(nc))
	conn.Go(ctx, jsonrpc2.MethodNotFoundHandler)
	defer conn.Close()

	type hoverParams struct {
		URI  string `json:"uri"`
		Line int    `json:"line"`
	}
	type hoverResult struct {
		Contents string `json:"contents"`
	}

	var res hoverResult
	if _, err := conn.Call(ctx, "textDocument/hover",
		hoverParams{URI: "file:///a.go", Line: 12}, &res); err != nil {
		log.Fatal(err)
	}
	log.Printf("hover: %s", res.Contents)

	// Notifications are fire-and-forget: no id, no response.
	if err := conn.Notify(ctx, "textDocument/didSave", hoverParams{URI: "file:///a.go"}); err != nil {
		log.Fatal(err)
	}
}
```

### Server: HandlerServer + Serve

A `Handler` answers each incoming call with its return values: the result (or
error) becomes the response. `HandlerServer` adapts a `Handler` into a `StreamServer`, and `Serve`
accepts connections from a `net.Listener`, driving each on its own goroutine.

```go
package main

import (
	"context"
	"log"
	"net"

	"github.com/greatliontech/lsp/jsonrpc2"
)

func handler(ctx context.Context, req *jsonrpc2.Request) (any, error) {
	switch req.Method() {
	case "textDocument/hover":
		// Decode params, do work, return a typed result.
		return map[string]string{"contents": "hello"}, nil
	default:
		// Answer unknown calls with the standard error.
		return jsonrpc2.MethodNotFoundHandler(ctx, req)
	}
}

func main() {
	ctx := context.Background()

	ln, err := net.Listen("tcp", "127.0.0.1:4389")
	if err != nil {
		log.Fatal(err)
	}

	server := jsonrpc2.HandlerServer(handler)

	// idleTimeout = 0 means "serve until ctx is canceled or accept fails".
	if err := jsonrpc2.Serve(ctx, ln, server, 0); err != nil {
		log.Fatal(err)
	}
}
```

`ListenAndServe(ctx, network, addr, server, idleTimeout)` is a convenience that
creates the listener for you (and removes the socket file for a `unix` network).

A request handler runs inline on the read goroutine by default, so handlers
observe requests in wire order. A handler that needs to overlap later requests
(a long-running call, or a server that calls back into the same connection) must
release itself with `jsonrpc2.Async(ctx)` or be wrapped with
`jsonrpc2.AsyncHandler`. `jsonrpc2.CancelHandler` adds cancellation by request
id.

## Framing options

A `Stream` adapts a byte transport (`io.ReadWriteCloser`) to message reads and
writes. Two framings are provided:

| Constructor | Framing | Compatible with |
|-------------|---------|-----------------|
| `NewStream` / `NewHeaderStream` | `Content-Length` header block then body | LSP, gopls |
| `NewNDJSONStream` / `NewRawStream` | one JSON value per line (`\n`-delimited) | MCP stdio transport |

```go
// LSP header framing (the gopls-compatible default).
conn := jsonrpc2.NewConn(jsonrpc2.NewStream(rwc))

// Newline-delimited JSON framing (MCP-compatible).
conn := jsonrpc2.NewConn(jsonrpc2.NewNDJSONStream(rwc))
```

Both framings write each message with a single `Write` (header and body, or
payload and its newline, are composed into one pooled buffer), avoiding the
two-syscall-per-message pattern.

## Pluggable codec

The envelope is never routed through a codec. Only the user payload (`params`
and `result`) is. The payload `Codec` is swappable per connection and defaults to
`encoding/json/v2`:

```go
// Default: encoding/json/v2 (pure Go, all platforms, no JIT/asm).
conn := jsonrpc2.NewConn(stream)

// Any Codec: for LSP payloads, the union-aware protocol.Codec.
conn := jsonrpc2.NewConn(stream, jsonrpc2.WithCodec(protocol.Codec{}))
```

A `RawMessage` passed as params/result, or decoded into a `*RawMessage`, bypasses
the codec entirely and is carried verbatim. A call's result is copied out of the
transport's buffer once, when the response is read. A `*RawMessage` destination
receives that copy itself, with no second copy, so awaiting the same call twice
into raw destinations hands out the same bytes.

## License

BSD-3-Clause. See [LICENSE](./LICENSE).
