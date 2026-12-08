// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"cmp"
	"math"
	"slices"
	"unicode/utf8"
)

// ErrInvalidTextEdit reports an inverted or overlapping TextEdit range passed
// to ApplyTextEdits.
const ErrInvalidTextEdit = constError("protocol: invalid or overlapping text edit range")

// NegotiatePositionEncoding selects a connection's PositionEncodingKind from
// the client's offered list in server preference order: utf-8, utf-32, utf-16.
// When offered is empty or names none of the three standard encodings, utf-16
// (the mandatory LSP baseline) is returned.
func NegotiatePositionEncoding(offered []PositionEncodingKind) PositionEncodingKind {
	if slices.Contains(offered, PositionEncodingKindUTF8) {
		return PositionEncodingKindUTF8
	}
	if slices.Contains(offered, PositionEncodingKindUTF32) {
		return PositionEncodingKindUTF32
	}
	return PositionEncodingKindUTF16
}

func normalizePositionEncoding(enc PositionEncodingKind) PositionEncodingKind {
	switch enc {
	case PositionEncodingKindUTF8, PositionEncodingKindUTF32:
		return enc
	default:
		return PositionEncodingKindUTF16
	}
}

func runeColumnUnits(r rune, byteWidth int, enc PositionEncodingKind) uint32 {
	switch enc {
	case PositionEncodingKindUTF8:
		return uint32(byteWidth)
	case PositionEncodingKindUTF32:
		return 1
	default:
		if r >= 0x10000 {
			return 2
		}
		return 1
	}
}

func clampUint32(v int) uint32 {
	if v <= 0 {
		return 0
	}
	if uint64(v) > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}

func addClampedUint32(a, b uint32) uint32 {
	if math.MaxUint32-a < b {
		return math.MaxUint32
	}
	return a + b
}

func byteOffsetToPositionFrom(text []byte, line, lineStart, scanFrom, offset int, enc PositionEncodingKind) (Position, int, int) {
	if offset <= 0 {
		return Position{}, 0, 0
	}
	if offset > len(text) {
		offset = len(text)
	}

	for i := scanFrom; i < offset; i++ {
		switch text[i] {
		case '\n':
			line++
			lineStart = i + 1
		case '\r':
			if i+1 < len(text) && text[i+1] == '\n' {
				continue
			}
			line++
			lineStart = i + 1
		}
	}

	end := offset
	if offset > 0 && offset < len(text) && text[offset] == '\n' && text[offset-1] == '\r' {
		end = offset - 1
	}

	var col uint32
	for i := lineStart; i < end; {
		r, n := utf8.DecodeRune(text[i:])
		if i+n > end {
			break
		}
		col = addClampedUint32(col, runeColumnUnits(r, n, enc))
		i += n
	}
	return Position{
		Line:      clampUint32(line),
		Character: col,
	}, line, lineStart
}

// ByteOffsetToPosition converts a byte offset in text to a 0-based LSP
// Position under enc (defaulting unrecognized encodings to utf-16).
//
// Lines end at '\n', '\r\n', or a lone '\r'. Negative offsets clamp to (0, 0),
// offsets past len(text) clamp to the document's end, an offset between '\r'
// and '\n' of a CRLF pair clamps to the line's end before '\r', and an offset
// landing on an interior continuation byte of a valid multi-byte UTF-8 scalar
// clamps to that scalar's start. Each invalid UTF-8 byte counts as 1 unit.
func ByteOffsetToPosition(text []byte, offset int, enc PositionEncodingKind) Position {
	pos, _, _ := byteOffsetToPositionFrom(text, 0, 0, 0, offset, normalizePositionEncoding(enc))
	return pos
}

// ByteRange converts the half-open byte interval [start, end) in text to an
// LSP Range under enc, clamping end to start if end < start.
func ByteRange(text []byte, start, end int, enc PositionEncodingKind) Range {
	enc = normalizePositionEncoding(enc)
	if start < 0 {
		start = 0
	}
	if start > len(text) {
		start = len(text)
	}
	if end < start {
		end = start
	}
	if end > len(text) {
		end = len(text)
	}
	startPos, line, lineStart := byteOffsetToPositionFrom(text, 0, 0, 0, start, enc)
	if end == start {
		return Range{Start: startPos, End: startPos}
	}
	endPos, _, _ := byteOffsetToPositionFrom(text, line, lineStart, start, end, enc)
	return Range{Start: startPos, End: endPos}
}

func positionToByteOffsetFrom(text []byte, curLine uint32, curIdx int, curCol uint32, pos Position, enc PositionEncodingKind) (offset int, line uint32, col uint32) {
	i := curIdx
	line = curLine
	count := curCol
	if line < pos.Line {
		count = 0
		for line < pos.Line && i < len(text) {
			switch {
			case text[i] == '\r' && i+1 < len(text) && text[i+1] == '\n':
				i += 2
				line++
			case text[i] == '\n' || text[i] == '\r':
				i++
				line++
			default:
				i++
			}
		}
	}
	if i >= len(text) {
		return len(text), line, count
	}

	for i < len(text) && count < pos.Character {
		if text[i] == '\n' || text[i] == '\r' {
			break
		}
		r, n := utf8.DecodeRune(text[i:])
		count = addClampedUint32(count, runeColumnUnits(r, n, enc))
		i += n
	}
	return i, line, count
}

// PositionToByteOffset converts a 0-based LSP Position under enc into a
// scalar-aligned byte offset in [0, len(text)].
//
// Lines are counted at '\n', '\r\n', and lone '\r'. A line past the end of
// text returns len(text), a character offset past the end of its line clips to
// the line's end (before '\r' or '\n'), and a column landing inside a
// multi-unit UTF-16 surrogate pair or multi-byte UTF-8 scalar advances to the
// end of that scalar so returned offsets never split a valid UTF-8 rune.
func PositionToByteOffset(text []byte, pos Position, enc PositionEncodingKind) int {
	off, _, _ := positionToByteOffsetFrom(text, 0, 0, 0, pos, normalizePositionEncoding(enc))
	return off
}

// RangeToByteOffsets converts rng under enc into half-open byte offsets
// (start, end) in [0, len(text)], clamping end to start if rng.End precedes
// rng.Start.
func RangeToByteOffsets(text []byte, rng Range, enc PositionEncodingKind) (start, end int) {
	enc = normalizePositionEncoding(enc)
	start, line, col := positionToByteOffsetFrom(text, 0, 0, 0, rng.Start, enc)
	if comparePositions(rng.End, rng.Start) <= 0 {
		return start, start
	}
	end, _, _ = positionToByteOffsetFrom(text, line, start, col, rng.End, enc)
	if end < start {
		end = start
	}
	return start, end
}

type lineSpan struct {
	start int
	end   int
}

type nonASCIILine struct {
	line int
	raw  []byte
}

// Mapper indexes a document's LSP line boundaries once for repeated O(log L)
// byte-offset <-> Position/Range conversions under a fixed PositionEncodingKind.
//
// Pure-ASCII lines store zero auxiliary bytes and convert in O(1) column
// arithmetic; non-ASCII lines copy only their intra-line bytes so Mapper never
// retains a reference to the caller's slice.
type Mapper struct {
	srcLen   int
	enc      PositionEncodingKind
	lines    []lineSpan
	nonASCII []nonASCIILine
}

// NewMapper constructs an immutable Mapper over text for enc (defaulting
// unrecognized encodings to utf-16).
func NewMapper(text []byte, enc PositionEncodingKind) *Mapper {
	enc = normalizePositionEncoding(enc)

	lineBreaks := 0
	nonASCIICount := 0
	nonASCIIBytes := 0
	lineStart := 0
	hasHighByte := false
	for i := 0; i < len(text); i++ {
		b := text[i]
		if b == '\n' || b == '\r' {
			lineBreaks++
			if hasHighByte {
				nonASCIICount++
				nonASCIIBytes += i - lineStart
				hasHighByte = false
			}
			if b == '\r' && i+1 < len(text) && text[i+1] == '\n' {
				i++
			}
			lineStart = i + 1
			continue
		}
		if b >= 0x80 {
			hasHighByte = true
		}
	}
	if hasHighByte {
		nonASCIICount++
		nonASCIIBytes += len(text) - lineStart
	}

	lines := make([]lineSpan, 0, lineBreaks+1)
	var nonASCII []nonASCIILine
	var slab []byte
	if nonASCIICount > 0 {
		nonASCII = make([]nonASCIILine, 0, nonASCIICount)
		slab = make([]byte, 0, nonASCIIBytes)
	}

	lineStart = 0
	hasHighByte = false
	for i := 0; i < len(text); i++ {
		b := text[i]
		if b == '\n' || b == '\r' {
			lineIdx := len(lines)
			lines = append(lines, lineSpan{start: lineStart, end: i})
			if hasHighByte {
				off := len(slab)
				slab = append(slab, text[lineStart:i]...)
				nonASCII = append(nonASCII, nonASCIILine{
					line: lineIdx,
					raw:  slab[off:len(slab):len(slab)],
				})
				hasHighByte = false
			}
			if b == '\r' && i+1 < len(text) && text[i+1] == '\n' {
				i++
			}
			lineStart = i + 1
			continue
		}
		if b >= 0x80 {
			hasHighByte = true
		}
	}

	lastIdx := len(lines)
	lines = append(lines, lineSpan{start: lineStart, end: len(text)})
	if hasHighByte {
		off := len(slab)
		slab = append(slab, text[lineStart:]...)
		nonASCII = append(nonASCII, nonASCIILine{
			line: lastIdx,
			raw:  slab[off:len(slab):len(slab)],
		})
	}

	return &Mapper{
		srcLen:   len(text),
		enc:      enc,
		lines:    lines,
		nonASCII: nonASCII,
	}
}

// Encoding returns the normalized PositionEncodingKind used by m.
func (m *Mapper) Encoding() PositionEncodingKind {
	if m == nil {
		return PositionEncodingKindUTF16
	}
	return normalizePositionEncoding(m.enc)
}

// SourceLen returns the byte length of the indexed document.
func (m *Mapper) SourceLen() int {
	if m == nil {
		return 0
	}
	return m.srcLen
}

// LineCount returns the number of LSP lines in the indexed document (>= 1).
func (m *Mapper) LineCount() int {
	if m == nil {
		return 1
	}
	return max(1, len(m.lines))
}

func (m *Mapper) lookupLineByOffset(offset int) int {
	pos, found := slices.BinarySearchFunc(m.lines, offset, func(ls lineSpan, target int) int {
		return cmp.Compare(ls.start, target)
	})
	if found {
		return pos
	}
	return pos - 1
}

func (m *Mapper) lookupNonASCII(line int) ([]byte, bool) {
	pos, found := slices.BinarySearchFunc(m.nonASCII, line, func(nl nonASCIILine, target int) int {
		return cmp.Compare(nl.line, target)
	})
	if !found {
		return nil, false
	}
	return m.nonASCII[pos].raw, true
}

// OffsetPosition converts offset to an LSP Position identically to
// ByteOffsetToPosition(text, offset, m.Encoding()).
func (m *Mapper) OffsetPosition(offset int) Position {
	if m == nil || len(m.lines) == 0 {
		return Position{}
	}
	if offset > m.srcLen {
		offset = m.srcLen
	}
	if offset <= 0 {
		return Position{}
	}
	line := m.lookupLineByOffset(offset)
	ls := m.lines[line]
	rel := min(offset, ls.end) - ls.start

	raw, isComplex := m.lookupNonASCII(line)
	if !isComplex {
		return Position{
			Line:      clampUint32(line),
			Character: clampUint32(rel),
		}
	}

	enc := normalizePositionEncoding(m.enc)
	var col uint32
	for off := 0; off < rel; {
		r, n := utf8.DecodeRune(raw[off:])
		if off+n > rel {
			break
		}
		col = addClampedUint32(col, runeColumnUnits(r, n, enc))
		off += n
	}
	return Position{
		Line:      clampUint32(line),
		Character: col,
	}
}

// OffsetRange converts [start, end) to an LSP Range identically to
// ByteRange(text, start, end, m.Encoding()).
func (m *Mapper) OffsetRange(start, end int) Range {
	if m == nil || len(m.lines) == 0 {
		return Range{}
	}
	if start < 0 {
		start = 0
	}
	if end < start {
		end = start
	}
	return Range{
		Start: m.OffsetPosition(start),
		End:   m.OffsetPosition(end),
	}
}

// PositionOffset converts pos to a byte offset identically to
// PositionToByteOffset(text, pos, m.Encoding()).
func (m *Mapper) PositionOffset(pos Position) int {
	if m == nil || len(m.lines) == 0 {
		return 0
	}
	if uint64(pos.Line) >= uint64(len(m.lines)) {
		return m.srcLen
	}
	line := int(pos.Line)
	ls := m.lines[line]
	lineLen := ls.end - ls.start

	raw, isComplex := m.lookupNonASCII(line)
	if !isComplex {
		if uint64(pos.Character) >= uint64(lineLen) {
			return ls.end
		}
		return ls.start + int(pos.Character)
	}

	enc := normalizePositionEncoding(m.enc)
	var count uint32
	off := 0
	for off < len(raw) && count < pos.Character {
		r, n := utf8.DecodeRune(raw[off:])
		count = addClampedUint32(count, runeColumnUnits(r, n, enc))
		off += n
	}
	return ls.start + off
}

// RangeOffsets converts rng to half-open byte offsets identically to
// RangeToByteOffsets(text, rng, m.Encoding()).
func (m *Mapper) RangeOffsets(rng Range) (start, end int) {
	if m == nil || len(m.lines) == 0 {
		return 0, 0
	}
	start = m.PositionOffset(rng.Start)
	end = m.PositionOffset(rng.End)
	if end < start {
		end = start
	}
	return start, end
}

// ApplyContentChanges applies a sequence of LSP didChange content changes to
// text in slice order under enc, returning a freshly allocated byte slice
// without mutating text.
func ApplyContentChanges(text []byte, changes []TextDocumentContentChangeEvent, enc PositionEncodingKind) []byte {
	startIdx := 0
	var cur []byte
	for i := len(changes) - 1; i >= 0; i-- {
		if w, ok := changes[i].(*TextDocumentContentChangeWholeDocument); ok && w != nil {
			cur = []byte(w.Text)
			startIdx = i + 1
			break
		}
	}
	if startIdx == 0 {
		cur = slices.Clone(text)
	}
	if cur == nil {
		cur = []byte{}
	}
	for _, ch := range changes[startIdx:] {
		c, ok := ch.(*TextDocumentContentChangePartial)
		if !ok || c == nil {
			continue
		}
		start, end := RangeToByteOffsets(cur, c.Range, enc)
		oldLen := len(cur)
		newLen := oldLen - (end - start) + len(c.Text)
		if newLen > oldLen {
			if newLen > cap(cur) {
				cur = slices.Grow(cur, newLen-oldLen)
			}
			cur = cur[:newLen]
			copy(cur[start+len(c.Text):], cur[end:oldLen])
		} else {
			copy(cur[start+len(c.Text):], cur[end:oldLen])
			cur = cur[:newLen]
		}
		copy(cur[start:], c.Text)
	}
	if cap(cur) > 4096 && len(cur) < cap(cur)/4 {
		if len(cur) == 0 {
			return []byte{}
		}
		return slices.Clone(cur)
	}
	return cur
}

func comparePositions(a, b Position) int {
	if c := cmp.Compare(a.Line, b.Line); c != 0 {
		return c
	}
	return cmp.Compare(a.Character, b.Character)
}

// ApplyTextEdits applies a batch of non-overlapping LSP TextEdits defined
// simultaneously against text under enc, returning a freshly allocated byte
// slice without mutating text.
//
// Edits may be given in any order; zero-width insertions at the same offset
// are applied in their slice order per the LSP TextDocumentEdit specification.
// Any edit with End < Start or overlapping a prior edit's byte span returns
// ErrInvalidTextEdit.
func ApplyTextEdits(text []byte, edits []TextEdit, enc PositionEncodingKind) ([]byte, error) {
	if len(edits) == 0 {
		if text == nil {
			return []byte{}, nil
		}
		return slices.Clone(text), nil
	}

	m := NewMapper(text, enc)
	type resolvedEdit struct {
		start int
		end   int
		order int
		text  string
	}
	resolved := make([]resolvedEdit, len(edits))
	for i, e := range edits {
		if comparePositions(e.Range.End, e.Range.Start) < 0 {
			return nil, ErrInvalidTextEdit
		}
		resolved[i] = resolvedEdit{
			start: m.PositionOffset(e.Range.Start),
			end:   m.PositionOffset(e.Range.End),
			order: i,
			text:  e.NewText,
		}
	}

	slices.SortFunc(resolved, func(a, b resolvedEdit) int {
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}
		if c := cmp.Compare(a.end, b.end); c != 0 {
			return c
		}
		return cmp.Compare(a.order, b.order)
	})

	delta := 0
	prevEnd := 0
	for i, r := range resolved {
		if i > 0 && r.start < prevEnd {
			return nil, ErrInvalidTextEdit
		}
		prevEnd = r.end
		delta += len(r.text) - (r.end - r.start)
	}

	out := make([]byte, 0, max(0, len(text)+delta))
	cursor := 0
	for _, r := range resolved {
		out = append(out, text[cursor:r.start]...)
		out = append(out, r.text...)
		cursor = r.end
	}
	out = append(out, text[cursor:]...)
	return out, nil
}
