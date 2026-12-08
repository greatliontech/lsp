// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package jsonrpc2_test

import (
	"context"
	"fmt"

	"github.com/greatliontech/lsp/jsonrpc2"
)

func ExampleNewConn() {
	ctx := context.Background()
	clientStream, serverStream := jsonrpc2.NewChannelStreamPair(4)

	server := jsonrpc2.NewConn(serverStream)
	server.Go(ctx, func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		if req.Method() == "echo" {
			var msg string
			if err := jsonrpc2.DefaultCodec.Unmarshal(req.Params(), &msg); err != nil {
				return nil, err
			}
			return "echo: " + msg, nil
		}
		return jsonrpc2.MethodNotFoundHandler(ctx, req)
	})
	defer server.Close()

	client := jsonrpc2.NewConn(clientStream)
	client.Go(ctx, jsonrpc2.MethodNotFoundHandler)
	defer client.Close()

	var reply string
	if _, err := client.Call(ctx, "echo", "hello", &reply); err != nil {
		panic(err)
	}
	fmt.Println(reply)
	// Output:
	// echo: hello
}
