// Copyright 2024 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
)

// Nullable wraps a value that is BOTH optional and JSON-nullable, distinguishing
// the three wire states the LSP specification assigns distinct meaning to:
//
//   - absent  — the zero Nullable; omitted on marshal via the ",omitzero" tag;
//   - null    — an explicit JSON null;
//   - value   — a present value.
//
// It is generated only for properties that are simultaneously optional and have
// a null arm (e.g. WorkspaceFoldersInitializeParams.workspaceFolders, where
// absent means "no workspace-folder support" and null means "supported, none
// open"). A plain pointer cannot represent all three states.
type Nullable[T any] struct {
	value T
	set   bool
	null  bool
}

// NewNullable returns a Nullable holding the present value v (set=true, null=false).
func NewNullable[T any](v T) Nullable[T] { return Nullable[T]{set: true, value: v} }

// NullNullable returns a Nullable that represents an explicit JSON null
// (set=true, null=true). This is the second non-zero tri-state; the third
// (absent) needs no constructor because it is the zero Nullable[T]{}.
func NullNullable[T any]() Nullable[T] { return Nullable[T]{set: true, null: true} }

// IsZero reports whether the value is absent. It drives the ",omitzero" tag so
// an unset Nullable is omitted entirely.
func (n Nullable[T]) IsZero() bool { return !n.set }

// IsNull reports whether the value is present as an explicit JSON null.
func (n Nullable[T]) IsNull() bool { return n.set && n.null }

// Get returns the wrapped value and whether a non-null value is present.
func (n Nullable[T]) Get() (T, bool) { return n.value, n.set && !n.null }

// MarshalJSONTo implements json.MarshalerTo, streaming the wrapped value (or
// null when absent or explicitly null) through enc so encoder options propagate
// without materializing intermediate bytes per field.
func (n Nullable[T]) MarshalJSONTo(enc *jsontext.Encoder) error {
	if !n.set || n.null {
		return enc.WriteToken(jsontext.Null)
	}
	return json.MarshalEncode(enc, &n.value)
}

// UnmarshalJSONFrom implements json.UnmarshalerFrom. It decodes into a fresh
// value on the caller's decoder — re-applying the union unmarshalers so a
// nested union value dispatches even when the decoder was not built by
// [Unmarshal] — and only updates the receiver on success.
func (n *Nullable[T]) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() == 'n' {
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		var zero T
		n.set = true
		n.null = true
		n.value = zero
		return nil
	}
	var v T
	if err := json.UnmarshalDecode(dec, &v, json.WithUnmarshalers(unionUnmarshalers)); err != nil {
		return err
	}
	n.set = true
	n.null = false
	n.value = v
	return nil
}
