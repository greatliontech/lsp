// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"strings"
	"testing"

	"github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
)

func TestDecodeDiagnosticTagsFrom(t *testing.T) {
	got := NewDiagnosticTags(DiagnosticTagDeprecated)
	if err := decodeDiagnosticTagsFrom(jsontext.NewDecoder(strings.NewReader(`[1,2]`)), &got); err != nil {
		t.Fatalf("decode diagnostic tags: %v", err)
	}
	want := []DiagnosticTag{DiagnosticTagUnnecessary, DiagnosticTagDeprecated}
	if gotTags := got.Slice(); len(gotTags) != len(want) || gotTags[0] != want[0] || gotTags[1] != want[1] {
		t.Fatalf("diagnostic tags = %#v, want %#v", gotTags, want)
	}

	if err := decodeDiagnosticTagsFrom(jsontext.NewDecoder(strings.NewReader(`null`)), &got); err != nil {
		t.Fatalf("decode null diagnostic tags: %v", err)
	}
	if !got.IsZero() || got.Len() != 0 {
		t.Fatalf("null diagnostic tags = %#v, want nil", got)
	}

	if err := decodeDiagnosticTagsFrom(jsontext.NewDecoder(strings.NewReader(`["bad"]`)), &got); err == nil {
		t.Fatal("decode string diagnostic tag succeeded")
	}
}

func TestDiagnosticTagsAccessorsAndJSON(t *testing.T) {
	var tags DiagnosticTags
	if !tags.IsZero() || tags.Len() != 0 || tags.Slice() != nil {
		t.Fatalf("zero diagnostic tags = %#v, want empty", tags)
	}

	tags.Set([]DiagnosticTag{DiagnosticTagUnnecessary})
	if tags.IsZero() || tags.Len() != 1 {
		t.Fatalf("single diagnostic tag state = %#v, want one present", tags)
	}
	if got := tags.Slice(); len(got) != 1 || got[0] != DiagnosticTagUnnecessary {
		t.Fatalf("single diagnostic tag slice = %#v, want [1]", got)
	}

	tags.Set([]DiagnosticTag{DiagnosticTagUnnecessary, DiagnosticTagDeprecated})
	if tags.Len() != 2 {
		t.Fatalf("two diagnostic tag length = %d, want 2", tags.Len())
	}
	gotJSON, err := json.Marshal(tags)
	if err != nil {
		t.Fatalf("marshal diagnostic tags: %v", err)
	}
	if string(gotJSON) != `[1,2]` {
		t.Fatalf("marshal diagnostic tags = %s, want [1,2]", gotJSON)
	}

	tags.Clear()
	if !tags.IsZero() || tags.Len() != 0 {
		t.Fatalf("cleared diagnostic tags = %#v, want empty", tags)
	}
	if err := json.Unmarshal([]byte(`[2]`), &tags); err != nil {
		t.Fatalf("unmarshal diagnostic tags: %v", err)
	}
	if got := tags.Slice(); len(got) != 1 || got[0] != DiagnosticTagDeprecated {
		t.Fatalf("unmarshal diagnostic tags = %#v, want [2]", got)
	}
}

func TestEncodeProgressTokenTo(t *testing.T) {
	tests := map[string]struct {
		token ProgressToken
		want  string
	}{
		"string":  {token: String("token"), want: `"token"`},
		"integer": {token: Integer(42), want: `42`},
		"nil":     {token: nil, want: `null`},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var b strings.Builder
			enc := jsontext.NewEncoder(&b)
			if err := encodeProgressTokenTo(enc, tc.token); err != nil {
				t.Fatalf("encode progress token: %v", err)
			}
			if got := strings.TrimSpace(b.String()); got != tc.want {
				t.Fatalf("encoded progress token = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestEncodeDiagnosticTagsTo(t *testing.T) {
	var b strings.Builder
	enc := jsontext.NewEncoder(&b)
	tags := NewDiagnosticTags(DiagnosticTagUnnecessary, DiagnosticTagDeprecated)
	if err := encodeDiagnosticTagsTo(enc, tags); err != nil {
		t.Fatalf("encode diagnostic tags: %v", err)
	}
	if got, want := strings.TrimSpace(b.String()), `[1,2]`; got != want {
		t.Fatalf("encoded diagnostic tags = %s, want %s", got, want)
	}
}

func TestEncodePositionTo(t *testing.T) {
	var b strings.Builder
	enc := jsontext.NewEncoder(&b)
	if err := encodePositionTo(enc, Position{Line: 1, Character: 2}); err != nil {
		t.Fatalf("encode position: %v", err)
	}
	if got, want := strings.TrimSpace(b.String()), `{"line":1,"character":2}`; got != want {
		t.Fatalf("encoded position = %s, want %s", got, want)
	}
}

func TestEncodeRangeTo(t *testing.T) {
	var b strings.Builder
	enc := jsontext.NewEncoder(&b)
	rng := Range{Start: Position{Line: 1, Character: 2}, End: Position{Line: 3, Character: 4}}
	if err := encodeRangeTo(enc, rng); err != nil {
		t.Fatalf("encode range: %v", err)
	}
	want := `{"start":{"line":1,"character":2},"end":{"line":3,"character":4}}`
	if got := strings.TrimSpace(b.String()); got != want {
		t.Fatalf("encoded range = %s, want %s", got, want)
	}
}
