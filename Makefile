.PHONY: test test-e2e bench bench-ci bench-compare lint fmt docs build

test:
	go test -v -race ./...

# Quickstart image the end-to-end suite runs against by default. CI overrides
# it to test the pin and, in a separate job, the latest upstream image.
# Pinned by digest (#546): the `testing` tag moves with every Quickstart
# release, so a tag alone let upstream changes break the nightly run. To bump,
# take the new digest of `testing` from Docker Hub and update it here, in
# internal/cli/testdata/e2e/docker-compose.yml and in .github/workflows/e2e.yml.
PRISM_E2E_IMAGE ?= stellar/quickstart:testing@sha256:ba6e77efbf5fff3496a3498d27ac0008a0bba62b8d6de49c7d9a2b0cc7a669e5

# End-to-end suite against a real network. Starts a local Stellar Quickstart
# container, streams from it, and removes it again. Opt-in because it needs
# Docker and the network, while `make test` stays offline and deterministic.
# Set PRISM_E2E_LOG_DIR to write container logs there when the suite fails.
test-e2e:
	PRISM_E2E=1 PRISM_E2E_IMAGE=$(PRISM_E2E_IMAGE) go test -tags e2e -race -count=1 ./internal/cli -run TestE2E -v

# Run the streaming benchmark suite. Each iteration processes 50,000 events
# through a fixed offline corpus; see docs/architecture.md for the metrics.
bench:
	go test -run '^$' -bench 'FiftyThousandEvents' -benchmem ./pkg/stream

lint:
	go tool golangci-lint run ./...

fmt:
	go fmt ./...

# Regenerate the committed CLI reference from the cobra command tree. The
# generated region in docs/cli/command_reference.md is replaced in place, so
# the hand-written guidance around it is preserved.
docs:
	go run ./cmd/prism gendocs markdown --dir docs/cli

build:
	go build ./...
