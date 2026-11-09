GO     ?= go
BINARY := embercast
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS ?= -X main.buildVersion=$(VERSION)

build:
	@mkdir -p bin
	$(GO) build -ldflags '$(LDFLAGS)' -o ./bin/$(BINARY) ./cmd/embercast

test:
	$(GO) test ./...
fmt:
	@$(GO) fmt ./...

install-services:
	brew bundle install --no-upgrade --file=./deploy/Brewfile
up-services:
	brew services start kafka prometheus grafana

down-services:
	brew services stop grafana prometheus kafka

ps-services:
	@brew services list | grep -E 'kafka|prometheus|grafana' || true

up: up-services
	@sleep 5
	@echo "TODO: create topics"

down: down-services

services:
	@echo "Grafana     http://localhost:3000"
	@echo "Prometheus  http://localhost:9090"
	@echo "Kafka       localhost:9092"

ps: ps-services
