.DEFAULT_GOAL := help

##@ test

.PHONY: test
test:  ## Run the package's tests.
	go test ./...

##@ generate

.PHONY: generate
generate:  ## Regenerate the protocol package from the release/protocol/3.18.0 meta-model (fetched).
	go generate .

.PHONY: generate/offline
generate/offline:  ## Regenerate the protocol package from the meta-model in the tree, without network access.
	go run ./internal/genlsp/cmd/genlsp -input internal/genlsp/testdata/metaModel.json -output . -pkg protocol

##@ help

.PHONY: help
help:  ## Show this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[33m<target>\033[0m\n"} /^[a-zA-Z_0-9\/%_-]+:.*?##/ { printf "  \033[1;32m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)
