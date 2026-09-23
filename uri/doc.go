// Copyright 2019 The Go Language Server Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package uri implements canonical URI parsing and formatting for Go, following
// vscode-uri.
//
// A [URI] holds the canonical form of what it was parsed from, so equal URIs
// spelled differently compare equal. The canonical form is vscode-uri's
// URI.parse(input).toString() with one deliberate difference: the scheme is
// lower-cased (RFC 3986 case normalisation), so FILE:///A is file:///A, where
// vscode-uri keeps the scheme's case and treats FILE as a scheme other than
// file.
package uri // import "github.com/greatliontech/lsp/uri"
