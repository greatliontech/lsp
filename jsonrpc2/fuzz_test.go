// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"testing"
)

func FuzzFramers(f *testing.F) {
	for _, seed := range [][]byte{
		[]byte("Content-Length: 2\r\n\r\n{}"),
		[]byte("Content-Length: 1073741824\r\n\r\n"),
		[]byte("Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}"),
		[]byte(": bad\r\nContent-Length: 2\r\n\r\n{}"),
		[]byte("Content-Type: application/vscode-jsonrpc; charset=utf-8\r\nContent-Length: 2\r\n\r\n{}"),
		[]byte("{\"jsonrpc\":\"2.0\",\"method\":\"m\"}\n"),
		[]byte("{\"jsonrpc\":\"2.0\",\"method\":\"m\"}\r\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}\n"),
		[]byte(""),
		[]byte("\r\n\r\n"),
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		ctx := context.Background()

		// Header stream must never panic and must bound retained buffer capacity.
		hs := NewHeaderStream(&bufReadWriteCloser{r: bytes.NewReader(data)}).(*headerStream)
		for range 8 {
			_, _, err := hs.ReadFrame(ctx)
			if err != nil {
				break
			}
		}
		if cap(hs.rbuf) > maxRetainedFrameBuf {
			t.Fatalf("headerStream retained oversized rbuf cap %d", cap(hs.rbuf))
		}

		// NDJSON stream must never panic on arbitrary input.
		ns := NewNDJSONStream(&bufReadWriteCloser{r: bytes.NewReader(data)}).(*ndjsonStream)
		for range 8 {
			_, _, err := ns.ReadFrame(ctx)
			if err != nil {
				break
			}
		}

		// Valid non-empty payloads (including oversized frames > maxRetainedFrameBuf)
		// round-trip cleanly with exact wire byte counts and bounded buffer retention.
		if len(data) > 0 && len(data) <= maxRetainedFrameBuf+8192 {
			var wire bytes.Buffer
			ws := NewHeaderStream(&bufReadWriteCloser{w: &wire}).(*headerStream)
			wn, err := ws.WriteFrame(ctx, data)
			if err != nil {
				t.Fatalf("header WriteFrame: %v", err)
			}
			if wn != int64(wire.Len()) {
				t.Fatalf("header WriteFrame count = %d, want %d", wn, wire.Len())
			}
			if cap(ws.wbuf) > maxRetainedFrameBuf {
				t.Fatalf("headerStream retained oversized wbuf cap %d", cap(ws.wbuf))
			}
			rs := NewHeaderStream(&bufReadWriteCloser{r: bytes.NewReader(wire.Bytes())}).(*headerStream)
			got, rn, err := rs.ReadFrame(ctx)
			if err != nil {
				t.Fatalf("header ReadFrame round-trip: %v", err)
			}
			if rn != wn {
				t.Fatalf("header ReadFrame count = %d, want %d", rn, wn)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("header round-trip mismatch: got %d bytes want %d", len(got), len(data))
			}
			if cap(rs.rbuf) > maxRetainedFrameBuf {
				t.Fatalf("headerStream retained oversized rbuf cap %d after round-trip", cap(rs.rbuf))
			}

			// NDJSON round-trip for newline-free payloads.
			if bytes.IndexByte(data, '\n') < 0 {
				wire.Reset()
				nws := NewNDJSONStream(&bufReadWriteCloser{w: &wire}).(*ndjsonStream)
				nwn, err := nws.WriteFrame(ctx, data)
				if err != nil {
					t.Fatalf("ndjson WriteFrame: %v", err)
				}
				if nwn != int64(wire.Len()) {
					t.Fatalf("ndjson WriteFrame count = %d, want %d", nwn, wire.Len())
				}
				if cap(nws.wbuf) > maxRetainedFrameBuf {
					t.Fatalf("ndjsonStream retained oversized wbuf cap %d", cap(nws.wbuf))
				}
				nrs := NewNDJSONStream(&bufReadWriteCloser{r: bytes.NewReader(wire.Bytes())}).(*ndjsonStream)
				ngot, nrn, err := nrs.ReadFrame(ctx)
				if err != nil {
					t.Fatalf("ndjson ReadFrame round-trip: %v", err)
				}
				if nrn != nwn {
					t.Fatalf("ndjson ReadFrame count = %d, want %d", nrn, nwn)
				}
				if !bytes.Equal(ngot, data) {
					t.Fatalf("ndjson round-trip mismatch: got %q want %q", ngot, data)
				}
			}
		}
	})
}

func FuzzParseRequestsAndViews(f *testing.F) {
	for _, seed := range [][]byte{
		[]byte(`{"jsonrpc":"2.0","method":"m","id":1}`),
		[]byte(`{"jsonrpc":"2.0","method":"m","params":[1,2]}`),
		[]byte(`{"jsonrpc":"2.0","id":1,"result":{"ok":true}}`),
		[]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"not found","data":null}}`),
		[]byte(`[{"jsonrpc":"2.0","method":"a","id":1},{"jsonrpc":"2.0","method":"b"}]`),
		[]byte(`[]`),
		[]byte(`[] trailing`),
		[]byte(`[1, "a", true, null]`),
		[]byte(`42`),
		[]byte(`"str"`),
		[]byte(`null`),
		[]byte(`{bad`),
		[]byte("{\"jsonrpc\":\"2.0\",\"method\":\"a\nb\",\"id\":1}"),
		[]byte(`{"jsonrpc":"2.0","id":1,"error":{}}`),
		[]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"m","data":1,"data":null}}`),
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		msg, derr := DecodeMessage(data)
		mv, verr := ScanMessageView(data)
		if (derr == nil) != (verr == nil) {
			t.Fatalf("DecodeMessage vs ScanMessageView disagree on %q: decode=%v view=%v", data, derr, verr)
		}

		fv, fverr := ScanFrameView(data)
		if (fverr == nil) != (verr == nil) {
			t.Fatalf("ScanFrameView vs ScanMessageView disagree on %q: frame=%v msg=%v", data, fverr, verr)
		}
		if fverr == nil && !bytes.Equal(fv.Bytes(), data) {
			t.Fatalf("ScanFrameView.Bytes() mismatch on %q", data)
		}

		validJSON := stdjson.Valid(data)
		trimmed := data[skipSpace(data, 0):]
		if derr == nil {
			encoded, err := EncodeMessage(msg)
			if err != nil {
				t.Fatalf("EncodeMessage(%T) failed: %v", msg, err)
			}
			reMsg, err := DecodeMessage(encoded)
			if err != nil {
				t.Fatalf("re-DecodeMessage(%q) failed: %v", encoded, err)
			}
			if msgKind(reMsg) != msgKind(msg) {
				t.Fatalf("re-DecodeMessage changed kind from %v to %v on %q", msgKind(msg), msgKind(reMsg), encoded)
			}
			owned, err := mv.Owned()
			if err != nil || owned == nil {
				t.Fatalf("MessageView.Owned failed on accepted input %q: (%v, %v)", data, owned, err)
			}
			ownedEnc, err := EncodeMessage(owned)
			if err != nil {
				t.Fatalf("EncodeMessage(Owned) failed on %q: %v", data, err)
			}
			if !bytes.Equal(ownedEnc, encoded) {
				t.Fatalf("MessageView.Owned semantic mismatch on %q:\n view=%s\n full=%s", data, ownedEnc, encoded)
			}
		} else {
			if errors.Is(derr, ErrParse) != errors.Is(verr, ErrParse) ||
				errors.Is(derr, ErrInvalidRequest) != errors.Is(verr, ErrInvalidRequest) {
				t.Fatalf("error class mismatch on %q: decode=%v view=%v", data, derr, verr)
			}
			if validJSON && len(trimmed) > 0 && trimmed[0] != '{' {
				if !errors.Is(derr, ErrInvalidRequest) {
					t.Fatalf("DecodeMessage(%q) on valid non-object JSON = %v, want ErrInvalidRequest", data, derr)
				}
			} else if !validJSON && (len(trimmed) == 0 || trimmed[0] != '{') {
				if !errors.Is(derr, ErrParse) {
					t.Fatalf("DecodeMessage(%q) on malformed non-object JSON = %v, want ErrParse", data, derr)
				}
			}
		}

		// ParseRequests and AppendRequestViews must agree element-for-element.
		pms, perr := ParseRequests(data)
		rvs, rverr := AppendRequestViews(nil, data)
		if (perr == nil) != (rverr == nil) {
			t.Fatalf("ParseRequests vs AppendRequestViews disagree on %q: parse=%v views=%v", data, perr, rverr)
		}
		if perr == nil {
			if len(pms) != len(rvs) {
				t.Fatalf("ParseRequests len %d != AppendRequestViews len %d on %q", len(pms), len(rvs), data)
			}
			for i := range pms {
				if pms[i].Batch != rvs[i].Batch {
					t.Fatalf("elem %d Batch mismatch on %q: %v vs %v", i, data, pms[i].Batch, rvs[i].Batch)
				}
				if (pms[i].Err == nil) != (rvs[i].Err == nil) ||
					errors.Is(pms[i].Err, ErrParse) != errors.Is(rvs[i].Err, ErrParse) ||
					errors.Is(pms[i].Err, ErrInvalidRequest) != errors.Is(rvs[i].Err, ErrInvalidRequest) {
					t.Fatalf("elem %d error mismatch on %q: %v vs %v", i, data, pms[i].Err, rvs[i].Err)
				}
				if pms[i].Err == nil {
					vo, err := rvs[i].View.Owned()
					if err != nil {
						t.Fatalf("elem %d view Owned failed on %q: %v", i, data, err)
					}
					pe, err1 := EncodeMessage(pms[i].Msg)
					ve, err2 := EncodeMessage(vo)
					if err1 != nil || err2 != nil || !bytes.Equal(pe, ve) {
						t.Fatalf("elem %d owned mismatch on %q: (%s,%v) vs (%s,%v)", i, data, pe, err1, ve, err2)
					}
				}
			}
		}

		// parseBatch must reject non-arrays with ErrParse and match ParseRequests on arrays.
		breqs, isBatch, berr := parseBatch(data)
		if len(trimmed) == 0 || trimmed[0] != '[' {
			if !errors.Is(berr, ErrParse) {
				t.Fatalf("parseBatch on non-array %q = %v, want ErrParse", data, berr)
			}
		} else {
			if (berr == nil) != (perr == nil) {
				t.Fatalf("parseBatch vs ParseRequests on array %q: batch=%v parse=%v", data, berr, perr)
			}
			if berr == nil {
				if len(pms) == 0 {
					if isBatch || len(breqs) != 1 {
						t.Fatalf("parseBatch on empty array %q = (len=%d, isBatch=%v), want (1, false)", data, len(breqs), isBatch)
					}
				} else if !isBatch || len(breqs) != len(pms) {
					t.Fatalf("parseBatch on array %q = (len=%d, isBatch=%v), want (%d, true)", data, len(breqs), isBatch, len(pms))
				}
			}
		}
	})
}
