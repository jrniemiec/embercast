GO     ?= go
BINARY := embercast
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS ?= -X main.buildVersion=$(VERSION)

# For the kafka-* targets: make kafka-peek TOPIC=wiki.edits N=10
KAFKA ?= localhost:9092
TOPIC ?= bsky.posts
N     ?= 5

.PHONY: build test fmt vet install-services up-services down-services ps-services ps up down services topics kafka-count kafka-peek kafka-tail

build:
	@mkdir -p bin
	$(GO) build -ldflags '$(LDFLAGS)' -o ./bin/$(BINARY) ./cmd/embercast

test:
	$(GO) test ./...
fmt:
	@$(GO) fmt ./...
vet:
	@$(GO) vet ./...

install-services:
	brew bundle install --no-upgrade --file=./deploy/Brewfile
up-services:
	brew services start kafka prometheus grafana

down-services:
	brew services stop grafana prometheus kafka

ps-services:
	@brew services list | grep -E 'kafka|prometheus|grafana' || true

topics: build
	bin/$(BINARY) topics create

topics-list: build
	@bin/$(BINARY) topics list

# Messages per partition (the end offsets).
kafka-count:
	@kafka-get-offsets --bootstrap-server $(KAFKA) --topic $(TOPIC) 2>/dev/null

# The first N messages, with partition, offset and key.
kafka-peek:
	@kafka-console-consumer --bootstrap-server $(KAFKA) --topic $(TOPIC) \
		--from-beginning --max-messages $(N) \
		--formatter-property print.key=true \
		--formatter-property print.partition=true \
		--formatter-property print.offset=true 2>/dev/null

# New messages as they arrive, one JSON line each: make kafka-tail | jq -r .text
kafka-tail:
	@kafka-console-consumer --bootstrap-server $(KAFKA) --topic $(TOPIC) 2>/dev/null

up: up-services
	@echo "waiting for Kafka..."
	@for i in $$(seq 1 30); do \
		nc -z localhost 9092 2>/dev/null && break; \
		sleep 1; \
	done
	make topics

down: down-services

services:
	@echo "Grafana     http://localhost:3000"
	@echo "Prometheus  http://localhost:9090"
	@echo "Kafka       localhost:9092"

ps: ps-services
