// Copyright 2026 The Go Language Server Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package uri

import (
	"slices"
	"strings"
	"unicode/utf8"
)

func percentDecode(s string) string {
	i := strings.IndexByte(s, '%')
	if i < 0 {
		return s
	}
	for ; i+2 < len(s); i++ {
		if s[i] == '%' && isAlnum(s[i+1]) && isAlnum(s[i+2]) {
			return percentDecodeFrom(s, i)
		}
	}
	return s
}

func percentDecodeFrom(s string, first int) string {
	var b strings.Builder
	b.Grow(len(s))
	b.WriteString(s[:first])
	for i := first; i < len(s); {
		if i+2 < len(s) && s[i] == '%' && isAlnum(s[i+1]) && isAlnum(s[i+2]) {
			start := i
			i += 3
			for i+2 < len(s) && s[i] == '%' && isAlnum(s[i+1]) && isAlnum(s[i+2]) {
				i += 3
			}
			writePercentRunGraceful(&b, s[start:i])
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

func writePercentRunGraceful(b *strings.Builder, run string) {
	// Fast path for a single valid ASCII percent-escape (e.g. %40, %3A, %20).
	if len(run) == 3 {
		hi := hexDecodeTable[run[1]]
		lo := hexDecodeTable[run[2]]
		if hi|lo < 0x80 {
			v := hi<<4 | lo
			if v < utf8.RuneSelf {
				b.WriteByte(v)
				return
			}
		}
		b.WriteString(run)
		return
	}

	triplets := len(run) / 3
	var bufArr [32]byte
	var okArr [32]bool
	var buf []byte
	var hexOK []bool
	if triplets <= len(bufArr) {
		buf = bufArr[:triplets]
		hexOK = okArr[:triplets]
	} else {
		buf = make([]byte, triplets)
		hexOK = make([]bool, triplets)
	}
	allHexOK := true
	allASCII := true
	for i, j := 0, 0; i < len(run); i, j = i+3, j+1 {
		hi := hexDecodeTable[run[i+1]]
		lo := hexDecodeTable[run[i+2]]
		if hi|lo < 0x80 {
			v := hi<<4 | lo
			buf[j] = v
			hexOK[j] = true
			if v >= utf8.RuneSelf {
				allASCII = false
			}
		} else {
			allHexOK = false
		}
	}

	if allHexOK && (allASCII || utf8.Valid(buf)) {
		b.Write(buf)
		return
	}

	firstValid := firstValidUTF8HexSuffix(buf, hexOK)
	if firstValid < 0 {
		b.WriteString(run)
		return
	}
	b.WriteString(run[:firstValid*3])
	b.Write(buf[firstValid:])
}

func firstValidUTF8HexSuffix(buf []byte, hexOK []bool) int {
	var validStart [5]bool
	validStart[len(buf)%len(validStart)] = true
	hexSuffixOK := true
	firstValid := -1

	for i := range slices.Backward(buf) {
		hexSuffixOK = hexOK[i] && hexSuffixOK
		ok := false
		if hexSuffixOK {
			r, size := utf8.DecodeRune(buf[i:])
			ok = (r != utf8.RuneError || size != 1) && validStart[(i+size)%len(validStart)]
		}
		validStart[i%len(validStart)] = ok
		if ok {
			firstValid = i
		}
	}
	return firstValid
}

func isAlnum(b byte) bool {
	return uriCharClass[b]&charClassAlnum != 0
}
