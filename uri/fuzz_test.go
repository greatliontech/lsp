// Copyright 2026 The Go Language Server Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package uri

import (
	"testing"
	"unicode/utf8"
)

func FuzzParseNoPanic(f *testing.F) {
	for _, seed := range []string{
		"file:///home/user/x.go",
		"https://host:8080/p?name=ferret#f",
		"https://User@HOST:8080/p",
		"file://shares/files/c%23/p.cs",
		"file://some/%A0.txt",
		"file:///c:/Users/a%20b/file.go",
		"file:///C%3A/Users/file.go",
		"foo:api/files/test",
		"file:////shares/files/p.cs",
		"http://[::1]:8080/path",
		"://bad",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		u, err := Parse(input)
		su, serr := ParseStrict(input)
		if serr == nil {
			if err != nil {
				t.Fatalf("ParseStrict(%q) succeeded (%q) while Parse failed (%v)", input, su, err)
			}
			if su != u {
				t.Fatalf("ParseStrict(%q) = %q, Parse = %q", input, su, u)
			}
		}
		c := Canonicalize(input)
		if utf8.ValidString(input) && err == nil {
			if c2 := Canonicalize(string(c)); c2 != c {
				t.Fatalf("Canonicalize not idempotent on %q: %q -> %q", input, c, c2)
			}
		}
	})
}

func FuzzParseRoundTripCanonical(f *testing.F) {
	for _, seed := range []string{
		"file:///home/user/x.go",
		"https://host:8443/p?name=ferret#f",
		"https://user:pass@Example.COM:443/a/b",
		"file://shares/files/c%23/p.cs",
		"file:///c:/work/a%20b.go",
		"foo:api/files/test",
		"untitled:untitled-1",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if !utf8.ValidString(input) {
			return
		}
		u, err := Parse(input)
		if err != nil {
			return
		}
		v, err := Parse(u.String())
		if err != nil {
			t.Fatalf("Parse(canonical %q) error = %v", u.String(), err)
		}
		if v.String() != u.String() {
			t.Fatalf("canonical round trip = %q, want %q", v.String(), u.String())
		}
		// Components -> From round trip must succeed and agree with canonical URI.
		rebuilt, err := From(u.Components())
		if err != nil {
			t.Fatalf("From(%q.Components()) error = %v", u, err)
		}
		if rebuilt != u {
			t.Fatalf("From(%q.Components()) = %q, want %q", u, rebuilt, u)
		}
		// Directory and path helpers must never panic.
		_ = Dirname(u)
		_ = Basename(u)
		_ = Extname(u)
		_, _ = JoinPath(u, "child", "..", "leaf.go")
		_, _ = ResolvePath(u, "../sibling.go")
	})
}

func FuzzFilePathAndTransform(f *testing.F) {
	for _, seed := range []string{
		"/home/user/project/file.go",
		`C:\Users\dev\a b\file.go`,
		`\\server\share\dir\file.txt`,
		`c:\`,
		"/",
		"relative/path.go",
		"/a/b/c#frag?q=1",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, path string) {
		for _, plat := range []Platform{PlatformPOSIX, PlatformWindows} {
			u := FileFor(plat, path)
			if !u.IsFile() {
				t.Fatalf("FileFor(%v, %q) = %q is not a file URI", plat, path, u)
			}
			// Re-parsing a FileFor URI from valid UTF-8 must preserve it canonically.
			if utf8.ValidString(path) {
				reparsed, err := Parse(u.String())
				if err != nil {
					t.Fatalf("Parse(FileFor(%v, %q) = %q): %v", plat, path, u, err)
				}
				if reparsed != u {
					t.Fatalf("reparse FileFor(%v, %q) = %q, want %q", plat, path, reparsed, u)
				}
			}
			_ = FsPathFor(u, plat, false)
			_ = FsPathFor(u, plat, true)
			if d := Dirname(u); !d.IsFile() {
				t.Fatalf("Dirname(%q) = %q is not a file URI", u, d)
			}
			q := "k=v"
			frag := "sec"
			w, err := u.With(Change{Query: &q, Fragment: &frag})
			if err != nil {
				t.Fatalf("(%q).With(query, fragment) error = %v", u, err)
			}
			if !w.IsFile() || w.Query() != q || w.Fragment() != frag {
				t.Fatalf("(%q).With = %q (file=%v q=%q frag=%q)", u, w, w.IsFile(), w.Query(), w.Fragment())
			}
		}
	})
}
