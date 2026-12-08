# Contributing to `lsp`

Thank you for contributing to `github.com/greatliontech/lsp`.

## Prerequisites

- Go 1.26 or later (matching `go.mod`).

## Architecture and contracts

- Review [docs/architecture.md](docs/architecture.md) for the three-package layout (`uri`, `jsonrpc2`, `protocol`) and code generation flow.
- Review [docs/specs/binding.md](docs/specs/binding.md) before changing wire framing, request IDs, cancellation, handler dispatch, codec semantics, or URI canonicalization.

## Verification

Run the standard verification checks before opening a pull request:

```sh
go build ./...
go vet ./...
GOOS=linux GOARCH=386 go vet ./...
GOOS=freebsd GOARCH=amd64 go vet ./...
go test -race -count=1 ./...
go test -tags jsonrpc2poison -race -count=1 ./jsonrpc2/...
```

When touching `protocol/internal/genlsp`, regenerate the LSP types offline and confirm no unexpected drift:

```sh
go run ./protocol/internal/genlsp/cmd/genlsp \
  -input protocol/internal/genlsp/testdata/metaModel.json \
  -output protocol \
  -pkg protocol
git diff --exit-code protocol/
test -z "$(git ls-files --others --exclude-standard -- protocol/)"
```

When changing parsers, framers, codecs, or position math, run targeted fuzz smoke tests (Go requires `-fuzz` to match a single target per invocation):

```sh
go test -run='^$' -fuzz='^FuzzParseNoPanic$' -fuzztime=5s ./uri
go test -run='^$' -fuzz='^FuzzParseRequestsAndViews$' -fuzztime=5s ./jsonrpc2
go test -run='^$' -fuzz='^FuzzPositionsAndEdits$' -fuzztime=5s ./protocol
```

## Commits and releases

This repository uses [Conventional Commits](https://www.conventionalcommits.org/) with automated semantic releases (`fix:` and `perf:` for patches, `feat:` for minor versions, `docs:`, `test:`, and `chore:` for non-releasing changes). Release tags are created automatically by CI after checks pass on `main`.
