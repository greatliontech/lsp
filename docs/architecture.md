# Architecture

`github.com/greatliontech/lsp` is a three-package Go module with a strict acyclic dependency order:

```text
uri          (stdlib only)
jsonrpc2     (stdlib + github.com/go-json-experiment/json)
protocol     (-> jsonrpc2, uri + github.com/go-json-experiment/json)
```

## Package Responsibilities

### `uri`

Canonical RFC 3986 / `vscode-uri`-compatible URI parsing, formatting, and filesystem path conversion.

- `Parse`, `ParseStrict`, `Canonicalize`, `From`, and `File` / `FileFor` produce canonical `URI` values whose string representation is deterministic so equal URIs compare equal as map keys.
- `FsPath` / `FsPathFor` convert between `file://` URIs and POSIX or Windows paths (including drive-letter normalization and UNC shares).
- `JoinPath`, `ResolvePath`, `Dirname`, `Basename`, `Extname`, and `URI.With` operate on canonical URIs without losing escaping invariants.
- `uri/internal/gentables` generates the ASCII escaping lookup tables.

### `jsonrpc2`

Reflection-free JSON-RPC 2.0 wire core, framing, and connection state machines.

- **Framing (`framer.go`, `channel_stream.go`):** `NewHeaderStream` (`Content-Length` framing with bounded 8 KiB header lines, 64 header line cap, duplicate `Content-Length` rejection, and incremental body reads up to 1 GiB), `NewNDJSONStream` (newline-delimited JSON), and `NewChannelStreamPair` (in-memory pooled frame transport with context-aware `writeLock`). Retained stream buffers drop back to `<= 64 KiB` after oversized frames.
- **Wire codec & scanner (`scan.go`, `wire.go`, `view.go`, `jsonstr.go`):** Single-pass span scanner and append-style envelope encoder for `*Call`, `*Notification`, `*Response`, and batch arrays, plus borrowed `MessageView` / `FrameView` fast paths.
- **Connections & modes (`conn.go`, `dispatch.go`, `batch.go`, `slots.go`, `syncclient.go`, `pipeline_client.go`, `handler.go`, `serve.go`):**
  - `Conn` / `Peer`: full bidirectional peer with split `Send`/`Await`, `Async` / `AsyncHandler`, per-request `CancelHandler`, open-addressed compacting `outgoingCallSlots`, and graceful shutdown via `Close`/`Done`/`Err`.
  - `SingleClient` / `SyncClient`: caller-driven serialized single-flight client.
  - `PipelineClient`: concurrent client-only mode with numeric IDs and write queue.
  - `BatchClient`: raw batch frame client.
- **Poison verification (`-tags jsonrpc2poison`):** Overwrites recycled frame buffers after synchronous handler return to catch illegal retention of borrowed request slices.

### `protocol`

Generated LSP 3.18 types, byte-level union-aware codec, RPC wiring, and position/edit helpers.

- **Code generation (`protocol/internal/genlsp`):** Reads `protocol/internal/genlsp/testdata/metaModel.json` (LSP 3.18.0) and emits `.gen.go` struct definitions, sealed-interface unions, byte-level encoders (`append_encoders.gen.go`, `encoders.gen.go`), and depth-bounded byte-level decoders (`decoders.gen.go`, `types_unions.gen.go`).
- **Codec (`json.go`, `codec.go`, `decode_runtime.go`, `decode_boxed_runtime.go`, `union_runtime.go`, `nullable.go`, `optional.go`):** Reflection-free `Marshal`, `AppendMarshal`, and `Unmarshal`, plus `Codec` implementing `jsonrpc2.Codec`. Decoders enforce a maximum nesting depth (`dvMaxDepth = 1000`), cap pre-allocation hints, and truncate huge invalid payloads in union errors.
- **RPC layer (`protocol.go`, `server.go`, `client.go`, `handler.go`, `log.go`, `context.go`):** Typed `Server` and `Client` interfaces, `ServerDispatcher`/`ClientDispatcher`, `ServerHandler`/`ClientHandler`, `CancelHandler` (`$/cancelRequest`), `Send`/`Call`, and per-stream `LoggingStream`.
- **Positions & edits (`positions.go`):** `NegotiatePositionEncoding` (`utf-8` > `utf-32` > `utf-16`), single-pass stateless `ByteOffsetToPosition`/`ByteRange`/`PositionToByteOffset`/`RangeToByteOffsets`, line-indexed `Mapper` with a single contiguous non-ASCII backing slab, `ApplyContentChanges`, and `ApplyTextEdits`.

## Specification

Wire and lifecycle invariants are specified in [docs/specs/binding.md](specs/binding.md).
