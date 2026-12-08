// Copyright 2024 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

// Package protocol contains Go types and the client/server RPC layer for the
// Language Server Protocol (LSP) version 3.18, with the types generated from the
// official LSP meta-model (metaModel.json).
//
// Union ("or") types in the protocol are represented as sealed Go interfaces:
// each arm is a distinct concrete type implementing a private marker method, so
// callers discriminate arms with a type switch. Decoding is performed by
// [Unmarshal], which dispatches each union to a discriminating decoder, and
// encoding is performed by [Marshal]. The LSPAny type is a raw JSON value
// (jsontext.Value).
//
// The RPC layer ([NewServer], [NewClient], the [Server] and [Client] interfaces,
// and their dispatchers) runs over github.com/greatliontech/lsp/jsonrpc2, with union-aware payload
// marshaling supplied by [Codec], a public value any connection can install.
// The constructors take the inbound handler chain ([WithHandlerChain]) and an
// error observer ([WithErrorObserver]), and a call can be made in two steps with
// [Send] and the returned call's Await.
//
// Generated DocumentUri and URI fields use github.com/greatliontech/lsp/uri.URI directly. The local
// [URI] type remains as a package-local compatibility and sealed-union bridge
// for arms such as [RelativePatternBaseURI], where Go requires a local receiver
// type for the generated marker method. Prefer github.com/greatliontech/lsp/uri.URI for ordinary
// fields and convert explicitly to protocol.URI only at those union boundaries.
//
// The generator lives in github.com/greatliontech/lsp/protocol/internal/genlsp.
//
// Byte-offset position mapping and document edit helpers
// ([NegotiatePositionEncoding], [ByteOffsetToPosition], [ByteRange],
// [PositionToByteOffset], [RangeToByteOffsets], [Mapper],
// [ApplyContentChanges], and [ApplyTextEdits]) convert between Go byte slices
// and LSP utf-8, utf-16, and utf-32 document coordinates.
package protocol
