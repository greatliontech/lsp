// Copyright 2026 The Go Language Server Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package uri

import (
	"errors"
	"strings"
	"testing"
)

func TestWriteAuthorityPreventsSmugglingAndPreservesCanonicalRoundTrip(t *testing.T) {
	cases := []struct {
		name      string
		build     func(t *testing.T) URI
		wantAuth  string
		wantPath  string
		wantQuery string
		wantFrag  string
	}{
		{
			name: "encoded query in port suffix",
			build: func(t *testing.T) URI {
				u, err := Parse("http://host:80%3Ffoo/bar")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "host:80?foo",
			wantPath: "/bar",
		},
		{
			name: "encoded slash in port suffix",
			build: func(t *testing.T) URI {
				u, err := Parse("http://host:80%2Fevil/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "host:80/evil",
			wantPath: "/p",
		},
		{
			name: "encoded whitespace and CRLF in port suffix",
			build: func(t *testing.T) URI {
				u, err := Parse("http://host:80%20%0D%0A/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "host:80 \r\n",
			wantPath: "/p",
		},
		{
			name: "From with delimiter characters after colon in authority",
			build: func(t *testing.T) URI {
				u, err := From(Components{
					Scheme:    "http",
					Authority: "host:80/evil?q#f",
					Path:      "/p",
				})
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "host:80/evil?q#f",
			wantPath: "/p",
		},
		{
			name: "userinfo with query smuggling in host port tail",
			build: func(t *testing.T) URI {
				u, err := Parse("http://user:pass@host:80%3Ffoo/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "user:pass@host:80?foo",
			wantPath: "/p",
		},
		{
			name: "percent literal in port tail",
			build: func(t *testing.T) URI {
				u, err := Parse("http://host:80%253F/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "host:80%3f",
			wantPath: "/p",
		},
		{
			name: "empty port",
			build: func(t *testing.T) URI {
				u, err := Parse("http://host:/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "host:",
			wantPath: "/p",
		},
		{
			name: "portless IPv6 literal",
			build: func(t *testing.T) URI {
				u, err := Parse("http://[::1]/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "[::1]",
			wantPath: "/p",
		},
		{
			name: "IPv6 literal with port",
			build: func(t *testing.T) URI {
				u, err := Parse("http://[::1]:8080/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "[::1]:8080",
			wantPath: "/p",
		},
		{
			name: "IPv6 literal with zone ID",
			build: func(t *testing.T) URI {
				u, err := Parse("http://[fe80::1%25eth0]/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "[fe80::1%eth0]",
			wantPath: "/p",
		},
		{
			name: "IPv6 literal with slash-smuggling zone ID",
			build: func(t *testing.T) URI {
				u, err := Parse("http://[fe80::1%252F]/p")
				if err != nil {
					t.Fatal(err)
				}
				return u
			},
			wantAuth: "[fe80::1%2f]",
			wantPath: "/p",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u := tc.build(t)
			if got := u.Authority(); got != tc.wantAuth {
				t.Fatalf("Authority() = %q, want %q (uri=%q)", got, tc.wantAuth, u)
			}
			if got := u.Path(); got != tc.wantPath {
				t.Fatalf("Path() = %q, want %q (uri=%q)", got, tc.wantPath, u)
			}
			if got := u.Query(); got != tc.wantQuery {
				t.Fatalf("Query() = %q, want %q (uri=%q)", got, tc.wantQuery, u)
			}
			if got := u.Fragment(); got != tc.wantFrag {
				t.Fatalf("Fragment() = %q, want %q (uri=%q)", got, tc.wantFrag, u)
			}
			if strings.ContainsAny(string(u), " \r\n") {
				t.Fatalf("canonical URI contains unencoded space/CRLF: %q", u)
			}
			reparsed, err := Parse(u.String())
			if err != nil {
				t.Fatalf("Parse(u.String()) failed for %q: %v", u, err)
			}
			if reparsed != u {
				t.Fatalf("canonical round-trip mismatch: %q -> %q", u, reparsed)
			}
		})
	}

	// StringNoEncoding must also escape '?' and '#' inside non-port tails.
	u, err := From(Components{Scheme: "http", Authority: "host:80?q#f", Path: "/p"})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := u.StringNoEncoding(), "http://host:80%3Fq%23f/p"; got != want {
		t.Fatalf("StringNoEncoding() = %q, want %q", got, want)
	}
}

func TestIsCanonicalAuthorityPortlessIPv6FastPath(t *testing.T) {
	if !isCanonicalAuthority("[::1]") {
		t.Fatal("isCanonicalAuthority([::1]) = false, want true")
	}
	if !isCanonicalAuthority("[::1]:8080") {
		t.Fatal("isCanonicalAuthority([::1]:8080) = false, want true")
	}
	if !isCanonicalAuthority("host:") {
		t.Fatal("isCanonicalAuthority(host:) = false, want true")
	}
	if isCanonicalAuthority("host:80?foo") {
		t.Fatal("isCanonicalAuthority(host:80?foo) = true, want false")
	}
	if isCanonicalAuthority("host:80/evil") {
		t.Fatal("isCanonicalAuthority(host:80/evil) = true, want false")
	}
}

func TestFileForLeadingExtraSlashesNoPanic(t *testing.T) {
	cases := []struct {
		name     string
		platform Platform
		path     string
		want     URI
	}{
		{"posix triple slash", PlatformPOSIX, "///a/b", "file:///a/b"},
		{"posix quad slash", PlatformPOSIX, "////a/b", "file:///a/b"},
		{"posix five slashes", PlatformPOSIX, "/////a/b", "file:///a/b"},
		{"posix all slashes", PlatformPOSIX, "/////", "file:///"},
		{"posix authority with double-slash path", PlatformPOSIX, "//server//share", "file://server//share"},
		{"windows quad backslash", PlatformWindows, `\\\\a\b`, "file:///a/b"},
		{"windows five backslashes", PlatformWindows, `\\\\\a\b`, "file:///a/b"},
		{"windows all backslashes", PlatformWindows, `\\\\\`, "file:///"},
		{"windows authority with double-backslash path", PlatformWindows, `\\server\\share`, "file://server//share"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := FileFor(tc.platform, tc.path)
			if got != tc.want {
				t.Fatalf("FileFor(%v, %q) = %q, want %q", tc.platform, tc.path, got, tc.want)
			}
		})
	}
}

func TestDirnameDoubleLeadingSlashAndUncanonicalisableURIs(t *testing.T) {
	// posixDirname must preserve the root slash on "//a" and "///a".
	for _, p := range []string{"//a", "///a", "//a/"} {
		if got := posixDirname(p); got != "/" {
			t.Fatalf("posixDirname(%q) = %q, want %q", p, got, "/")
		}
	}
	u := MustParse("foo://host//a")
	if got, want := Dirname(u), URI("foo://host/"); got != want {
		t.Fatalf("Dirname(%q) = %q, want %q", u, got, want)
	}

	// Both INV-AC uncanonicalisable classes (ErrInvalidScheme and ErrPathAuthority)
	// must never panic in Dirname.
	for _, raw := range []URI{
		"bad!scheme:/a/b",
		"bad space:/x/y",
		"file:////foo/bar",
		"foo:////foo/bar",
		"foo:%2F%2Ffoo/bar",
	} {
		_ = Dirname(raw)
	}
	for _, raw := range []URI{
		"bad!scheme:/a/b",
		"bad space:/x/y",
		"foo:////foo/bar",
	} {
		if got := Dirname(raw); got != raw {
			t.Fatalf("Dirname(%q) = %q, want %q", raw, got, raw)
		}
	}
}

func TestConstErrorSentinels(t *testing.T) {
	// Compile-time check that all exported sentinels are immutable constants.
	const (
		_ = ErrMissingScheme
		_ = ErrInvalidScheme
		_ = ErrAuthorityPath
		_ = ErrPathAuthority
	)

	if errors.Is(errors.New(ErrMissingScheme.Error()), ErrMissingScheme) {
		t.Fatal("distinct error with same text matched ErrMissingScheme")
	}
	if _, err := ParseStrict("/no/scheme"); !errors.Is(err, ErrMissingScheme) {
		t.Fatalf("ParseStrict(/no/scheme) = %v, want ErrMissingScheme", err)
	}
	if _, err := From(Components{Scheme: "bad!scheme", Path: "/a"}); !errors.Is(err, ErrInvalidScheme) {
		t.Fatalf("From(invalid scheme) = %v, want ErrInvalidScheme", err)
	}
	if _, err := From(Components{Scheme: "custom", Authority: "host", Path: "rel"}); !errors.Is(err, ErrAuthorityPath) {
		t.Fatalf("From(authority+rel) = %v, want ErrAuthorityPath", err)
	}
	if _, err := From(Components{Scheme: "custom", Path: "//double"}); !errors.Is(err, ErrPathAuthority) {
		t.Fatalf("From(no-auth+//) = %v, want ErrPathAuthority", err)
	}
}
