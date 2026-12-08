// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"strings"
	"testing"

	"github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
)

func TestOptionalAccessors(t *testing.T) {
	var opt Optional[string]
	if !opt.IsZero() {
		t.Fatal("zero Optional is present")
	}
	if got, ok := opt.Get(); ok || got != "" {
		t.Fatalf("zero Get() = %q, %v; want empty, false", got, ok)
	}

	opt.Set("")
	if opt.IsZero() {
		t.Fatal("present empty string reported zero")
	}
	if got, ok := opt.Get(); !ok || got != "" {
		t.Fatalf("present empty Get() = %q, %v; want empty, true", got, ok)
	}

	opt.Set("value")
	if got, ok := opt.Get(); !ok || got != "value" {
		t.Fatalf("present value Get() = %q, %v; want value, true", got, ok)
	}
	opt.Clear()
	if !opt.IsZero() {
		t.Fatal("cleared Optional is present")
	}
	if got, ok := opt.Get(); ok || got != "" {
		t.Fatalf("cleared Get() = %q, %v; want empty, false", got, ok)
	}
}

func TestOptionalJSON(t *testing.T) {
	t.Run("standalone absent marshals null", func(t *testing.T) {
		got, err := json.Marshal(Optional[string]{})
		if err != nil {
			t.Fatalf("marshal absent Optional: %v", err)
		}
		if string(got) != "null" {
			t.Fatalf("marshal absent Optional = %s, want null", got)
		}
	})

	t.Run("present zero survives omitzero", func(t *testing.T) {
		type holder struct {
			S Optional[string] `json:"s,omitzero"`
			B Optional[bool]   `json:"b,omitzero"`
		}
		got, err := json.Marshal(holder{S: NewOptional(""), B: NewOptional(false)})
		if err != nil {
			t.Fatalf("marshal holder: %v", err)
		}
		if string(got) != `{"s":"","b":false}` {
			t.Fatalf("marshal holder = %s, want present zero fields", got)
		}
	})

	t.Run("absent omits", func(t *testing.T) {
		type holder struct {
			S Optional[string] `json:"s,omitzero"`
		}
		got, err := json.Marshal(holder{})
		if err != nil {
			t.Fatalf("marshal holder: %v", err)
		}
		if string(got) != `{}` {
			t.Fatalf("marshal absent holder = %s, want {}", got)
		}
	})

	t.Run("null clears", func(t *testing.T) {
		opt := NewOptional("old")
		if err := json.Unmarshal([]byte(`null`), &opt); err != nil {
			t.Fatalf("unmarshal null: %v", err)
		}
		if !opt.IsZero() {
			t.Fatalf("unmarshal null left value present: %#v", opt)
		}
	})
}

func TestDecodeUint32From(t *testing.T) {
	var got CompletionItemKind
	if err := decodeUint32From(jsontext.NewDecoder(strings.NewReader(`3`)), &got); err != nil {
		t.Fatalf("decode uint32 enum: %v", err)
	}
	if got != CompletionItemKindFunction {
		t.Fatalf("decoded enum = %d, want %d", got, CompletionItemKindFunction)
	}
	if err := decodeUint32From(jsontext.NewDecoder(strings.NewReader(`null`)), &got); err != nil {
		t.Fatalf("decode null uint32 enum: %v", err)
	}
	if got != 0 {
		t.Fatalf("decoded null enum = %d, want 0", got)
	}
	if err := decodeUint32From(jsontext.NewDecoder(strings.NewReader(`"3"`)), &got); err == nil {
		t.Fatal("decode string uint32 enum succeeded")
	}
}

func TestIsZeroCommand(t *testing.T) {
	if !isZeroCommand(Command{}) {
		t.Fatal("zero Command reported non-zero")
	}
	tooltip := ""
	tests := []Command{
		{Title: "title"},
		{Tooltip: &tooltip},
		{Command: "cmd"},
		{Arguments: []LSPAny{[]byte(`1`)}},
	}
	for _, tc := range tests {
		if isZeroCommand(tc) {
			t.Fatalf("non-zero Command reported zero: %#v", tc)
		}
	}
}
