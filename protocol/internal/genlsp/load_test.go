// Copyright 2026 The Go Language Server Authors
// SPDX-License-Identifier: BSD-3-Clause

package genlsp

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadFileURLWithEscapedPath(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	payload := []byte(`{"metaData":{"version":"3.17.0"}}`)
	for _, tc := range []struct {
		name     string
		filename string
		host     string
	}{
		{name: "space", filename: "with space.json"},
		{name: "literal percent", filename: "100% done.json"},
		{name: "literal percent20", filename: "a%20b.json"},
		{name: "uppercase localhost", filename: "meta.json", host: "LOCALHOST"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			full := filepath.Join(dir, tc.filename)
			if err := os.WriteFile(full, payload, 0o600); err != nil {
				t.Fatal(err)
			}
			u := &url.URL{Scheme: "file", Host: tc.host, Path: filepath.ToSlash(full)}
			if !strings.HasPrefix(u.Path, "/") {
				u.Path = "/" + u.Path
			}
			m, err := Load(t.Context(), u.String())
			if err != nil {
				t.Fatalf("Load(%s): %v", u.String(), err)
			}
			if m.MetaData.Version != "3.17.0" {
				t.Fatalf("version = %q, want 3.17.0", m.MetaData.Version)
			}
		})
	}
}

func TestReadHTTPSchemaRejectsOversizedPayload(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chunk := make([]byte, 1<<20)
		for range (maxHTTPSchemaBytes >> 20) + 1 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	_, err := readHTTPSchemaSourceWithLimit(t.Context(), srv.URL)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized HTTP schema err = %v, want exceeds error", err)
	}
}
