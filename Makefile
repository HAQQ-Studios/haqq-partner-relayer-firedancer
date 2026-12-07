PROTOC ?= $(shell command -v protoc 2>/dev/null)
CARGO_ENV := $(if $(PROTOC),PROTOC=$(PROTOC) PROTOC_INCLUDE=/usr/include,)

.PHONY: build test package check-public docker clean

build:
	$(CARGO_ENV) cargo build --release --bin haqq-partner-relayer-firedancer

test:
	$(CARGO_ENV) cargo test --workspace

package:
	$(CARGO_ENV) ./scripts/package-release.sh

check-public:
	./scripts/check-public-ready.sh

docker:
	DOCKER_BUILDKIT=1 docker build -t haqq/haqq-partner-relayer-firedancer:local .

clean:
	rm -rf dist
