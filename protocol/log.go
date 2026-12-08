// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package protocol

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/greatliontech/lsp/jsonrpc2"
)

// loggingStream represents a logging wrapper around a jsonrpc2.Stream.
type loggingStream struct {
	stream      jsonrpc2.Stream
	log         io.Writer
	logMu       sync.Mutex
	clientCalls map[jsonrpc2.ID]req
	serverCalls map[jsonrpc2.ID]req
}

// LoggingStream returns a stream that does LSP protocol logging.
func LoggingStream(stream jsonrpc2.Stream, w io.Writer) jsonrpc2.Stream {
	return &loggingStream{
		stream:      stream,
		log:         w,
		clientCalls: make(map[jsonrpc2.ID]req),
		serverCalls: make(map[jsonrpc2.ID]req),
	}
}

// Read implements jsonrpc2.Stream.Read.
func (s *loggingStream) Read(ctx context.Context) (jsonrpc2.Message, int64, error) {
	msg, count, err := s.stream.Read(ctx)
	if err == nil {
		s.logCommon(msg, true)
	}

	return msg, count, err
}

// Write implements jsonrpc2.Stream.Write.
func (s *loggingStream) Write(ctx context.Context, msg jsonrpc2.Message) (int64, error) {
	s.logCommon(msg, false)
	count, err := s.stream.Write(ctx, msg)

	return count, err
}

// Close implements jsonrpc2.Stream.Close.
func (s *loggingStream) Close() error {
	s.logMu.Lock()
	clear(s.clientCalls)
	clear(s.serverCalls)
	s.logMu.Unlock()
	return s.stream.Close()
}

type req struct {
	start  time.Time
	method string
}

const eor = "\r\n\r\n\r\n"

func (s *loggingStream) logCommon(msg jsonrpc2.Message, isRead bool) {
	if msg == nil || s.log == nil {
		return
	}

	// jsonrpc2.Conn may pass package-internal wire message types through
	// non-frameWriter streams. Decode via the public wire codec so they log
	// identically to Call/Notification/Response values.
	switch msg.(type) {
	case *jsonrpc2.Call, *jsonrpc2.Notification, *jsonrpc2.Response:
	default:
		raw, err := jsonrpc2.EncodeMessage(msg)
		if err != nil {
			return
		}
		decoded, err := jsonrpc2.DecodeMessage(raw)
		if err != nil {
			return
		}
		msg = decoded
	}

	s.logMu.Lock()
	defer s.logMu.Unlock()

	direction, pastTense := "Received", "Received"
	getCalls, setCalls := s.clientCalls, s.serverCalls
	if isRead {
		direction, pastTense = "Sending", "Sent"
		getCalls, setCalls = s.serverCalls, s.clientCalls
	}

	tm := time.Now()
	tmfmt := tm.Format("15:04:05.000 PM")

	var buf bytes.Buffer
	fmt.Fprintf(&buf, "[Trace - %s] ", tmfmt) // common beginning

	switch msg := msg.(type) {
	case *jsonrpc2.Call:
		if msg == nil {
			return
		}
		rawID := msg.ID()
		id := fmt.Sprint(rawID)
		method := strings.Clone(msg.Method())
		fmt.Fprintf(&buf, "%s request '%s - (%s)'.\n", direction, method, id)
		fmt.Fprintf(&buf, "Params: %s%s", msg.Params(), eor)
		setCalls[rawID] = req{method: method, start: tm}

	case *jsonrpc2.Notification:
		if msg == nil {
			return
		}
		fmt.Fprintf(&buf, "%s notification '%s'.\n", direction, msg.Method())
		fmt.Fprintf(&buf, "Params: %s%s", msg.Params(), eor)

	case *jsonrpc2.Response:
		if msg == nil {
			return
		}
		rawID := msg.ID()
		id := fmt.Sprint(rawID)
		cc := getCalls[rawID]
		delete(getCalls, rawID)
		if err := msg.Err(); err != nil {
			fmt.Fprintf(s.log, "[Error - %s] %s #%s %s%s", pastTense, tmfmt, id, err, eor)
			return
		}

		elapsed := tm.Sub(cc.start)
		fmt.Fprintf(&buf, "%s response '%s - (%s)' in %dms.\n",
			direction, cc.method, id, elapsed/time.Millisecond)
		fmt.Fprintf(&buf, "Result: %s%s", msg.Result(), eor)

	default:
		return
	}

	_, _ = s.log.Write(buf.Bytes())
}
