GO     ?= go
BINARY := embercast


build:
	@mkdir -p bin
	$(GO) build -o ./bin/$(BINARY) ./cmd/embercast

test:
	$(GO) test ./...
