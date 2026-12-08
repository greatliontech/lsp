// Copyright 2024 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

// Regenerate the LSP types from the release/protocol/3.18.0 meta-model. The
// generator writes gofmt-formatted files. For offline regeneration from the
// checked-in meta-model, run:
//
//	go run ./internal/genlsp/cmd/genlsp -input internal/genlsp/testdata/metaModel.json -output . -pkg protocol

//go:generate go run github.com/greatliontech/lsp/protocol/internal/genlsp/cmd/genlsp -input https://raw.githubusercontent.com/microsoft/vscode-languageserver-node/refs/tags/release/protocol/3.18.0/protocol/metaModel.json -output . -pkg protocol
