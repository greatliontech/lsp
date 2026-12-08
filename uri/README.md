# uri

Forked from `go.lsp.dev/uri` v1.0.1. See the [module README](../README.md).

Package uri is a canonical `vscode-uri` parser and formatter for Go, with one
deliberate difference: the scheme is lower-cased (RFC 3986 case
normalisation), so `FILE:///A` is `file:///A`, where `vscode-uri` keeps the
scheme's case. Decoding text (`UnmarshalText`, and so JSON) keeps a string the
package cannot canonicalise verbatim instead of failing.

## Canonical escaping

Constructors such as `Parse`, `File`, `FileFor`, and `From` store the canonical
encoded form returned by `String`, text marshaling, and JSON marshaling. The
unreserved ASCII set `A-Z a-z 0-9 - . _ ~` stays raw everywhere. Other bytes are
escaped with uppercase percent triplets unless they are syntax characters that
are valid for the component being formatted.

| Component | Additional raw syntax | Examples |
| --- | --- | --- |
| Path | `/` | `@` -> `%40`, `:` -> `%3A`, `\` -> `%5C`, Unicode bytes -> UTF-8 percent triplets |
| Query and fragment | none | `=` -> `%3D`, `&` -> `%26`, `/` -> `%2F`, `@` -> `%40` |
| Authority host/port | `:`, `[`, `]` | `[::1]:8080` stays raw, and `/` in an authority part becomes `%2F` |
| Authority userinfo delimiter | `@` | `http://user:pass@host:8080/p` keeps the delimiter raw |

For example,
`FileFor(PlatformPOSIX, "/Users/me/go/pkg/mod/example.com/mod@v1.2.3/file.go")`
formats as `file:///Users/me/go/pkg/mod/example.com/mod%40v1.2.3/file.go`.
`StringNoEncoding()` returns the `vscode-uri` `toString(true)` style form and can
expose decoded characters such as `@`, `=`, `&`, or Unicode text. The direct
`URI("...")` compatibility path described below is not a constructor path, so it
is outside this canonicalization step.

Constructor-produced `URI` values compare by canonical string identity. Direct
`URI("...")` conversions remain available for compatibility, but they do not
validate or canonicalize input. To keep native Go equality and map keys safe,
decoded component accessors expose the same view as reparsing `vscode-uri`'s
`URI.parse(input).toString()` output for canonical values: original
parse-history-only casing such as `file://SERVER/...` authorities or
`file:///C:/...` drive letters is normalized in `Authority`, `Path`, and
`FsPath`.

Performance notes and reproducible benchmark commands are in
[docs/perf.md](docs/perf.md). The conformance vectors in
`testdata/vectors.json` were generated from `vscode-uri`.
