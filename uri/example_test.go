// Copyright 2026 The Go Language Server Authors. All rights reserved.
// SPDX-License-Identifier: BSD-3-Clause

package uri_test

import (
	"fmt"

	"github.com/greatliontech/lsp/uri"
)

func ExampleParse() {
	u, err := uri.Parse("FILE:///workspace/hello%20world.go")
	if err != nil {
		panic(err)
	}
	fmt.Println(u.String())
	fmt.Println(u.Scheme(), u.Path())
	// Output:
	// file:///workspace/hello%20world.go
	// file /workspace/hello world.go
}

func ExampleFileFor() {
	u := uri.FileFor(uri.PlatformPOSIX, "/workspace/mod@v1.2.3/main.go")
	fmt.Println(u.String())
	fmt.Println(uri.FsPathFor(u, uri.PlatformPOSIX, false))
	// Output:
	// file:///workspace/mod%40v1.2.3/main.go
	// /workspace/mod@v1.2.3/main.go
}

func ExampleJoinPath() {
	base, err := uri.Parse("file:///workspace/pkg")
	if err != nil {
		panic(err)
	}
	joined, err := uri.JoinPath(base, "sub", "file.go")
	if err != nil {
		panic(err)
	}
	fmt.Println(joined.String())
	fmt.Println(uri.Dirname(joined).String())
	// Output:
	// file:///workspace/pkg/sub/file.go
	// file:///workspace/pkg/sub
}
