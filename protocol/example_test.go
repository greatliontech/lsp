// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol_test

import (
	"fmt"

	"github.com/greatliontech/lsp/protocol"
)

func ExampleMarshal() {
	hover := &protocol.Hover{
		Contents: protocol.String("symbol documentation"),
	}
	data, err := protocol.Marshal(hover)
	if err != nil {
		panic(err)
	}
	var decoded protocol.Hover
	if err := protocol.Unmarshal(data, &decoded); err != nil {
		panic(err)
	}
	if s, ok := decoded.Contents.(protocol.String); ok {
		fmt.Println(string(s))
	}
	// Output:
	// symbol documentation
}

func ExampleNewMapper() {
	src := []byte("hello\n😀 world")
	m := protocol.NewMapper(src, protocol.PositionEncodingKindUTF16)
	pos := m.OffsetPosition(len("hello\n😀 "))
	fmt.Printf("line=%d character=%d\n", pos.Line, pos.Character)
	// Output:
	// line=1 character=3
}

func ExampleApplyContentChanges() {
	src := []byte("hello world")
	updated := protocol.ApplyContentChanges(src, []protocol.TextDocumentContentChangeEvent{
		&protocol.TextDocumentContentChangePartial{
			Range: protocol.Range{
				Start: protocol.Position{Line: 0, Character: 6},
				End:   protocol.Position{Line: 0, Character: 11},
			},
			Text: "LSP",
		},
	}, protocol.PositionEncodingKindUTF16)
	fmt.Println(string(updated))
	// Output:
	// hello LSP
}
