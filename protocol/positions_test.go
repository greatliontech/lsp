// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"bytes"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestNegotiatePositionEncoding(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		offered []PositionEncodingKind
		want    PositionEncodingKind
	}{
		{"nil defaults to utf-16", nil, PositionEncodingKindUTF16},
		{"empty defaults to utf-16", []PositionEncodingKind{}, PositionEncodingKindUTF16},
		{"unknown defaults to utf-16", []PositionEncodingKind{"utf-7"}, PositionEncodingKindUTF16},
		{"utf-16 only", []PositionEncodingKind{PositionEncodingKindUTF16}, PositionEncodingKindUTF16},
		{"utf-32 preferred over utf-16", []PositionEncodingKind{PositionEncodingKindUTF16, PositionEncodingKindUTF32}, PositionEncodingKindUTF32},
		{"utf-8 preferred over utf-32 and utf-16", []PositionEncodingKind{PositionEncodingKindUTF16, PositionEncodingKindUTF32, PositionEncodingKindUTF8}, PositionEncodingKindUTF8},
	}
	for _, tc := range cases {
		if got := NegotiatePositionEncoding(tc.offered); got != tc.want {
			t.Errorf("%s: NegotiatePositionEncoding(%v) = %q, want %q", tc.name, tc.offered, got, tc.want)
		}
	}
}

func TestByteOffsetAndPositionConversions(t *testing.T) {
	t.Parallel()

	// Covers '\t', '\r\n', lone '\r', 2-byte BMP 'é', invalid UTF-8 byte 0x80,
	// and 4-byte supplementary '𐐀' (2 UTF-16 code units, 1 UTF-32 code unit).
	text := []byte("a\tb\r\nc\rdé\n\x80f𐐀g\n")

	cases := []struct {
		off  int
		enc  PositionEncodingKind
		want Position
	}{
		{-5, PositionEncodingKindUTF16, Position{Line: 0, Character: 0}},
		{0, PositionEncodingKindUTF16, Position{Line: 0, Character: 0}},
		{2, PositionEncodingKindUTF16, Position{Line: 0, Character: 2}},
		{3, PositionEncodingKindUTF16, Position{Line: 0, Character: 3}}, // at '\r' of "\r\n"
		{4, PositionEncodingKindUTF16, Position{Line: 0, Character: 3}}, // at '\n' of "\r\n": clamps before '\r'
		{5, PositionEncodingKindUTF16, Position{Line: 1, Character: 0}}, // after "\r\n"
		{6, PositionEncodingKindUTF16, Position{Line: 1, Character: 1}}, // at lone '\r'
		{7, PositionEncodingKindUTF16, Position{Line: 2, Character: 0}}, // after lone '\r'
		{8, PositionEncodingKindUTF8, Position{Line: 2, Character: 1}},
		{8, PositionEncodingKindUTF32, Position{Line: 2, Character: 1}},
		{9, PositionEncodingKindUTF16, Position{Line: 2, Character: 1}}, // interior byte of 'é' clamps to scalar start
		{9, PositionEncodingKindUTF8, Position{Line: 2, Character: 1}},  // interior byte of 'é' clamps to scalar start
		{10, PositionEncodingKindUTF16, Position{Line: 2, Character: 2}},
		{10, PositionEncodingKindUTF8, Position{Line: 2, Character: 3}},
		{13, PositionEncodingKindUTF16, Position{Line: 3, Character: 2}}, // invalid 0x80 counts as 1 unit
		{14, PositionEncodingKindUTF16, Position{Line: 3, Character: 2}}, // interior bytes of '𐐀' clamp to scalar start
		{15, PositionEncodingKindUTF16, Position{Line: 3, Character: 2}},
		{16, PositionEncodingKindUTF16, Position{Line: 3, Character: 2}},
		{17, PositionEncodingKindUTF16, Position{Line: 3, Character: 4}}, // '𐐀' = 2 UTF-16 units
		{17, PositionEncodingKindUTF8, Position{Line: 3, Character: 6}},  // '𐐀' = 4 UTF-8 units
		{17, PositionEncodingKindUTF32, Position{Line: 3, Character: 3}}, // '𐐀' = 1 UTF-32 unit
		{19, PositionEncodingKindUTF16, Position{Line: 4, Character: 0}},
		{99, PositionEncodingKindUTF16, Position{Line: 4, Character: 0}}, // past EOF clamps to len(text)
		{17, "", Position{Line: 3, Character: 4}},                        // empty encoding defaults to utf-16
		{17, "utf-7", Position{Line: 3, Character: 4}},                   // unknown encoding defaults to utf-16
	}
	for _, tc := range cases {
		if got := ByteOffsetToPosition(text, tc.off, tc.enc); got != tc.want {
			t.Errorf("ByteOffsetToPosition(%d, %q) = %+v, want %+v", tc.off, tc.enc, got, tc.want)
		}
		m := NewMapper(text, tc.enc)
		if got := m.OffsetPosition(tc.off); got != tc.want {
			t.Errorf("Mapper.OffsetPosition(%d, %q) = %+v, want %+v", tc.off, tc.enc, got, tc.want)
		}
	}

	// Explicit "\r\r\n" and "\n\r" consecutive line-ending sequences.
	trickyCR := []byte("\r\r\n\n\rx")
	mCR := NewMapper(trickyCR, PositionEncodingKindUTF16)
	wantTricky := []Position{
		{Line: 0, Character: 0}, // 0: first '\r'
		{Line: 1, Character: 0}, // 1: '\r' of "\r\n"
		{Line: 1, Character: 0}, // 2: '\n' of "\r\n" (clamps before '\r')
		{Line: 2, Character: 0}, // 3: '\n'
		{Line: 3, Character: 0}, // 4: lone '\r'
		{Line: 4, Character: 0}, // 5: 'x'
		{Line: 4, Character: 1}, // 6: EOF
	}
	for off, want := range wantTricky {
		if got := ByteOffsetToPosition(trickyCR, off, PositionEncodingKindUTF16); got != want {
			t.Errorf("trickyCR ByteOffsetToPosition(%d) = %+v, want %+v", off, got, want)
		}
		if got := mCR.OffsetPosition(off); got != want {
			t.Errorf("trickyCR Mapper.OffsetPosition(%d) = %+v, want %+v", off, got, want)
		}
	}

	// PositionToByteOffset clipping, MaxUint32 bounds, and interior surrogate/rune advancement.
	revCases := []struct {
		pos  Position
		enc  PositionEncodingKind
		want int
	}{
		{Position{Line: 0, Character: 9}, PositionEncodingKindUTF16, 3},               // clips before "\r\n"
		{Position{Line: 1, Character: 9}, PositionEncodingKindUTF16, 6},               // clips before lone '\r'
		{Position{Line: 9, Character: 0}, PositionEncodingKindUTF16, 19},              // past EOF line -> len(text)
		{Position{Line: math.MaxUint32, Character: 0}, PositionEncodingKindUTF16, 19}, // MaxUint32 line -> len(text)
		{Position{Line: 0, Character: math.MaxUint32}, PositionEncodingKindUTF16, 3},  // MaxUint32 col -> line end
		{Position{Line: 3, Character: 3}, PositionEncodingKindUTF16, 17},              // interior surrogate -> end of '𐐀'
		{Position{Line: 3, Character: 3}, "utf-7", 17},                                // unknown encoding defaults to utf-16
		{Position{Line: 3, Character: 4}, PositionEncodingKindUTF8, 17},               // interior UTF-8 byte -> end of '𐐀'
		{Position{Line: 3, Character: 3}, PositionEncodingKindUTF32, 17},
	}
	for _, tc := range revCases {
		if got := PositionToByteOffset(text, tc.pos, tc.enc); got != tc.want {
			t.Errorf("PositionToByteOffset(%+v, %q) = %d, want %d", tc.pos, tc.enc, got, tc.want)
		}
		m := NewMapper(text, tc.enc)
		if got := m.PositionOffset(tc.pos); got != tc.want {
			t.Errorf("Mapper.PositionOffset(%+v, %q) = %d, want %d", tc.pos, tc.enc, got, tc.want)
		}
	}

	// Valid and inverted ByteRange / RangeToByteOffsets / Mapper.RangeOffsets.
	m8 := NewMapper(text, PositionEncodingKindUTF8)
	validRange := Range{Start: Position{Line: 2, Character: 1}, End: Position{Line: 3, Character: 6}}
	if s, e := RangeToByteOffsets(text, validRange, PositionEncodingKindUTF8); s != 8 || e != 17 {
		t.Errorf("RangeToByteOffsets valid = (%d, %d), want (8, 17)", s, e)
	}
	if s, e := m8.RangeOffsets(validRange); s != 8 || e != 17 {
		t.Errorf("Mapper.RangeOffsets valid = (%d, %d), want (8, 17)", s, e)
	}

	if got := ByteRange(text, 10, 5, PositionEncodingKindUTF8); got.Start != got.End {
		t.Errorf("inverted ByteRange must collapse to empty range at start, got %+v", got)
	}
	if got := ByteRange(text, -4, -1, PositionEncodingKindUTF8); got != (Range{}) {
		t.Errorf("negative ByteRange = %+v, want zero Range", got)
	}
	invRange := Range{
		Start: Position{Line: 2, Character: 1},
		End:   Position{Line: 0, Character: 1},
	}
	if s, e := RangeToByteOffsets(text, invRange, PositionEncodingKindUTF8); s != 8 || e != 8 {
		t.Errorf("inverted RangeToByteOffsets = (%d, %d), want (8, 8)", s, e)
	}
	if s, e := m8.RangeOffsets(invRange); s != 8 || e != 8 {
		t.Errorf("inverted Mapper.RangeOffsets = (%d, %d), want (8, 8)", s, e)
	}

	// Zero-value Mapper{} behaves identically to NewMapper(nil, utf-16) without panicking.
	var zeroMapper Mapper
	if zeroMapper.Encoding() != PositionEncodingKindUTF16 || zeroMapper.SourceLen() != 0 || zeroMapper.LineCount() != 1 {
		t.Fatalf("zero Mapper: enc=%q len=%d lines=%d", zeroMapper.Encoding(), zeroMapper.SourceLen(), zeroMapper.LineCount())
	}
	if got := zeroMapper.OffsetPosition(5); got != (Position{}) {
		t.Fatalf("zero Mapper.OffsetPosition(5) = %+v, want (0,0)", got)
	}
	if got := zeroMapper.OffsetRange(-2, 5); got != (Range{}) {
		t.Fatalf("zero Mapper.OffsetRange(-2, 5) = %+v, want empty Range", got)
	}
	if got := zeroMapper.PositionOffset(Position{Line: 0, Character: 4}); got != 0 {
		t.Fatalf("zero Mapper.PositionOffset = %d, want 0", got)
	}
	if s, e := zeroMapper.RangeOffsets(validRange); s != 0 || e != 0 {
		t.Fatalf("zero Mapper.RangeOffsets = (%d, %d), want (0, 0)", s, e)
	}
}

func TestMapperBufferIsolationAndDifferentialEquivalence(t *testing.T) {
	t.Parallel()

	buf := []byte("pure ascii\r\nnon-ascii 𐐀 line\rcrlf\n")
	m := NewMapper(buf, PositionEncodingKindUTF16)
	if m.Encoding() != PositionEncodingKindUTF16 || m.SourceLen() != len(buf) || m.LineCount() != 4 {
		t.Fatalf("Mapper metadata: enc=%q len=%d lines=%d", m.Encoding(), m.SourceLen(), m.LineCount())
	}
	for i := range buf {
		buf[i] = 'X'
	}
	if got := m.OffsetPosition(26); got != (Position{Line: 1, Character: 12}) {
		t.Fatalf("Mapper aliased caller buffer: got %+v, want {1, 12}", got)
	}

	fragments := [][]byte{
		[]byte("abc"),
		[]byte("\n"),
		[]byte("\r\n"),
		[]byte("\r"),
		[]byte("\r\r\n"),
		[]byte("\n\r"),
		[]byte("\t"),
		[]byte("é"),
		[]byte("€"),
		[]byte("𐐀"),
		{0x80},
		{0xC2},
		{0xE2, 0x82},
		{0xFF},
	}
	encodings := []PositionEncodingKind{
		PositionEncodingKindUTF8,
		PositionEncodingKindUTF16,
		PositionEncodingKindUTF32,
	}
	rng := rand.New(rand.NewPCG(0x5150_3138, 0x1234_5678))
	for iter := range 300 {
		nParts := rng.IntN(20)
		var doc []byte
		for range nParts {
			doc = append(doc, fragments[rng.IntN(len(fragments))]...)
		}
		for _, enc := range encodings {
			mapper := NewMapper(doc, enc)
			for off := -1; off <= len(doc)+1; off++ {
				wantPos := ByteOffsetToPosition(doc, off, enc)
				gotPos := mapper.OffsetPosition(off)
				if gotPos != wantPos {
					t.Fatalf("iter %d (%s) off=%d: Mapper=%+v != stateless=%+v (doc=%x)", iter, enc, off, gotPos, wantPos, doc)
				}
			}
			for line := uint32(0); line <= uint32(mapper.LineCount()+1); line++ {
				for col := uint32(0); col <= 12; col++ {
					p := Position{Line: line, Character: col}
					wantOff := PositionToByteOffset(doc, p, enc)
					gotOff := mapper.PositionOffset(p)
					if gotOff != wantOff {
						t.Fatalf("iter %d (%s) pos=%+v: Mapper=%d != stateless=%d (doc=%x)", iter, enc, p, gotOff, wantOff, doc)
					}
				}
			}
			s := rng.IntN(len(doc)+3) - 1
			e := rng.IntN(len(doc)+3) - 1
			if mapper.OffsetRange(s, e) != ByteRange(doc, s, e, enc) {
				t.Fatalf("iter %d (%s) OffsetRange(%d,%d) mismatch", iter, enc, s, e)
			}
			r := Range{
				Start: Position{Line: uint32(rng.IntN(mapper.LineCount() + 2)), Character: uint32(rng.IntN(12))},
				End:   Position{Line: uint32(rng.IntN(mapper.LineCount() + 2)), Character: uint32(rng.IntN(12))},
			}
			ms, me := mapper.RangeOffsets(r)
			ss, se := RangeToByteOffsets(doc, r, enc)
			if ms != ss || me != se {
				t.Fatalf("iter %d (%s) RangeOffsets(%+v): Mapper=(%d,%d) != stateless=(%d,%d)", iter, enc, r, ms, me, ss, se)
			}
		}
	}
}

func TestApplyContentChangesSequential(t *testing.T) {
	t.Parallel()

	// Nil input with no changes returns a non-nil empty slice.
	if nilRes := ApplyContentChanges(nil, nil, PositionEncodingKindUTF16); nilRes == nil || len(nilRes) != 0 {
		t.Fatalf("ApplyContentChanges(nil, nil) = %v, want non-nil empty slice", nilRes)
	}

	orig := []byte("hello 𐐀 world\r\nsecond\n")
	origCopy := bytes.Clone(orig)

	// Empty changes returns a detached copy that does not alias orig.
	detached := ApplyContentChanges(orig, nil, PositionEncodingKindUTF16)
	detached[0] = 'X'
	if !bytes.Equal(orig, origCopy) {
		t.Fatalf("ApplyContentChanges(orig, nil) aliased orig")
	}

	var nilWhole *TextDocumentContentChangeWholeDocument
	var nilPartial *TextDocumentContentChangePartial
	changes := []TextDocumentContentChangeEvent{
		nil,
		nilWhole,
		nilPartial,
		// Replace "𐐀" (UTF-16 cols 6..8 on line 0) with "go".
		&TextDocumentContentChangePartial{
			Range: Range{
				Start: Position{Line: 0, Character: 6},
				End:   Position{Line: 0, Character: 8},
			},
			Text: "go",
		},
		// Insert "!" at end of line 0 ("hello go world" -> col 14).
		&TextDocumentContentChangePartial{
			Range: Range{
				Start: Position{Line: 0, Character: 14},
				End:   Position{Line: 0, Character: 14},
			},
			Text: "!",
		},
	}
	got := ApplyContentChanges(orig, changes, PositionEncodingKindUTF16)
	if string(got) != "hello go world!\r\nsecond\n" {
		t.Fatalf("ApplyContentChanges partial = %q", got)
	}
	if !bytes.Equal(orig, origCopy) {
		t.Fatalf("ApplyContentChanges mutated caller input")
	}

	got2 := ApplyContentChanges(got, []TextDocumentContentChangeEvent{
		&TextDocumentContentChangeWholeDocument{Text: "alpha\nbeta"},
		&TextDocumentContentChangePartial{
			Range: Range{
				Start: Position{Line: 1, Character: 0},
				End:   Position{Line: 1, Character: 4},
			},
			Text: "BETA",
		},
	}, PositionEncodingKindUTF8)
	if string(got2) != "alpha\nBETA" {
		t.Fatalf("ApplyContentChanges whole+partial = %q", got2)
	}
}

func TestApplyTextEditsBatchOrderAndOverlapRejection(t *testing.T) {
	t.Parallel()

	if nilOut, err := ApplyTextEdits(nil, nil, PositionEncodingKindUTF8); err != nil || nilOut == nil || len(nilOut) != 0 {
		t.Fatalf("ApplyTextEdits(nil, nil) = (%v, %v), want non-nil empty slice", nilOut, err)
	}

	orig := []byte("first\r\nsecond\n𐐀third")
	origCopy := bytes.Clone(orig)

	edits := []TextEdit{
		{
			Range: Range{
				Start: Position{Line: 2, Character: 2},
				End:   Position{Line: 2, Character: 7},
			},
			NewText: "THIRD",
		},
		{
			Range: Range{
				Start: Position{Line: 0, Character: 0},
				End:   Position{Line: 0, Character: 0},
			},
			NewText: "A",
		},
		{
			Range: Range{
				Start: Position{Line: 0, Character: 0},
				End:   Position{Line: 0, Character: 0},
			},
			NewText: "B",
		},
		{
			Range: Range{
				Start: Position{Line: 0, Character: 0},
				End:   Position{Line: 0, Character: 5},
			},
			NewText: "FIRST",
		},
	}
	editsCopy := slices.Clone(edits)

	got, err := ApplyTextEdits(orig, edits, PositionEncodingKindUTF16)
	if err != nil {
		t.Fatalf("ApplyTextEdits error: %v", err)
	}
	if string(got) != "ABFIRST\r\nsecond\n𐐀THIRD" {
		t.Fatalf("ApplyTextEdits = %q, want %q", got, "ABFIRST\r\nsecond\n𐐀THIRD")
	}
	if !bytes.Equal(orig, origCopy) {
		t.Fatalf("ApplyTextEdits mutated caller text")
	}
	if !slices.Equal(edits, editsCopy) {
		t.Fatalf("ApplyTextEdits mutated caller edits slice: got %+v", edits)
	}

	// Empty edit list returns a detached copy that does not alias orig.
	emptyRes, err := ApplyTextEdits(orig, nil, PositionEncodingKindUTF8)
	if err != nil || !bytes.Equal(emptyRes, origCopy) {
		t.Fatalf("empty ApplyTextEdits = (%q, %v)", emptyRes, err)
	}
	emptyRes[0] = 'Z'
	if !bytes.Equal(orig, origCopy) {
		t.Fatalf("empty ApplyTextEdits aliased caller text")
	}

	// Inverted ranges are rejected even when Start and End would clip to the same byte offset!
	for _, inv := range []Range{
		{Start: Position{Line: 1, Character: 3}, End: Position{Line: 1, Character: 1}},   // ordinary inverted
		{Start: Position{Line: 0, Character: 50}, End: Position{Line: 0, Character: 20}}, // both past EOL
		{Start: Position{Line: 99, Character: 0}, End: Position{Line: 50, Character: 0}}, // both past EOF
		{Start: Position{Line: 2, Character: 3}, End: Position{Line: 2, Character: 1}},   // both inside 4-byte '𐐀' under utf-8
	} {
		if _, err := ApplyTextEdits(orig, []TextEdit{{Range: inv, NewText: "x"}}, PositionEncodingKindUTF8); !errors.Is(err, ErrInvalidTextEdit) {
			t.Errorf("ApplyTextEdits(%+v) err = %v, want ErrInvalidTextEdit", inv, err)
		}
	}

	// Overlapping ranges rejected (including two non-empty edits starting at the same offset).
	for _, pair := range [][]TextEdit{
		{
			{Range: Range{Start: Position{Line: 1, Character: 0}, End: Position{Line: 1, Character: 4}}, NewText: "x"},
			{Range: Range{Start: Position{Line: 1, Character: 2}, End: Position{Line: 1, Character: 6}}, NewText: "y"},
		},
		{
			{Range: Range{Start: Position{Line: 1, Character: 0}, End: Position{Line: 1, Character: 2}}, NewText: "x"},
			{Range: Range{Start: Position{Line: 1, Character: 0}, End: Position{Line: 1, Character: 4}}, NewText: "y"},
		},
	} {
		if _, err := ApplyTextEdits(orig, pair, PositionEncodingKindUTF8); !errors.Is(err, ErrInvalidTextEdit) {
			t.Errorf("overlapping edits %+v err = %v, want ErrInvalidTextEdit", pair, err)
		}
	}
}
