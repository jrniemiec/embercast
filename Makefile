GO     ?= go
BINARY := embercast
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS ?= -X main.buildVersion=$(VERSION)

# For the kafka-* targets: make kafka-peek TOPIC=wiki.edits N=10
KAFKA ?= localhost:9092
TOPIC ?= bsky.posts
N     ?= 5

# For logs and the archive-* targets: make logs C=work-archive
C       ?= read-bsky
LOGS    ?= local/logs
ARCHIVE ?= local/data/archive
TABLE   ?= bsky_posts

.PHONY: build test fmt vet install-services up-services down-services ps-services prometheus-config node-exporter-config grafana-config targets start stop kill restart status ps up down services topics kafka-count kafka-peek kafka-tail logs archive-files archive-count archive-schema duck sql git-repo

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
	brew services start kafka prometheus grafana node_exporter

down-services:
	brew services stop node_exporter grafana prometheus kafka

ps-services:
	@brew services list | grep -E 'kafka|prometheus|grafana|node_exporter' || true

# Point the brew Prometheus at deploy/prometheus/prometheus.yml and restart it.
# Run once after install-services, and again after moving the repo.
PROM_ARGS ?= $(shell brew --prefix)/etc/prometheus.args
prometheus-config:
	promtool check config deploy/prometheus/prometheus.yml
	@[ -f $(PROM_ARGS).orig ] || cp $(PROM_ARGS) $(PROM_ARGS).orig
	sed -i '' 's|^--config.file .*|--config.file $(CURDIR)/deploy/prometheus/prometheus.yml|' $(PROM_ARGS)
	brew services restart prometheus

# Have the brew node_exporter listen on localhost only (it listens on every
# interface by default) and restart it. Run once after install-services.
NODE_ARGS ?= $(shell brew --prefix)/etc/node_exporter.args
node-exporter-config:
	echo '--web.listen-address=127.0.0.1:9100' > $(NODE_ARGS)
	brew services restart node_exporter

# Point the brew Grafana at deploy/grafana/provisioning (data source and
# dashboard loader) and restart it. The loader needs an absolute path, so it
# is written here, not kept in git. Run once after install-services, and
# again after moving the repo.
GRAFANA_INI ?= $(shell brew --prefix)/etc/grafana/grafana.ini
GRAFANA_DASHBOARDS := deploy/grafana/provisioning/dashboards/embercast.yml
grafana-config:
	@[ -f $(GRAFANA_INI).orig ] || cp $(GRAFANA_INI) $(GRAFANA_INI).orig
	@mkdir -p deploy/grafana/provisioning/plugins deploy/grafana/provisioning/alerting
	sed -i '' 's|^;*provisioning = .*|provisioning = $(CURDIR)/deploy/grafana/provisioning|' $(GRAFANA_INI)
	@printf '%s\n' \
		'# Written by make grafana-config; do not edit.' \
		'apiVersion: 1' \
		'providers:' \
		'  - name: embercast' \
		'    folder: embercast' \
		'    type: file' \
		'    allowUiUpdates: true' \
		'    updateIntervalSeconds: 30' \
		'    options:' \
		'      path: $(CURDIR)/deploy/grafana/dashboards' \
		> $(GRAFANA_DASHBOARDS)
	brew services restart grafana

# The 11 long-running processes, in the background (deploy/procs.sh):
# make start, make stop P=match, make restart P=match, make status.
# restart copies bin/embercast over the process's binary: make build first.
P ?=
start stop kill restart status:
	@deploy/procs.sh $@ $(P)

# Every scrape target and whether it is up.
targets:
	@curl -s localhost:9090/api/v1/targets | jq -r '.data.activeTargets[] | "\(.health)\t\(.labels.instance)\t\(.lastError)"'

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

# Follow one process's log, one JSON line per entry (C=read-bsky, work-archive, ...).
logs:
	@tail -f $(LOGS)/$(C).jsonl | jq -c .

# Every archive file written, from the work archive log.
archive-files:
	@jq -c 'select(.msg == "archive file written") | {time, path, records, bytes}' \
		$(LOGS)/work-archive.jsonl

# Posts in the archive per publish day, counted from the Parquet files.
archive-count:
	@duckdb -c "SELECT dt, count(*) AS posts FROM read_parquet('$(ARCHIVE)/bsky_posts/*/*.parquet', \
		hive_partitioning=true) GROUP BY dt ORDER BY dt"

# DuckDB with the archive's views and macros loaded (archive/queries/init.sql):
# posts, mentions('word'), per_hour('word'), url(uri, author).
duck:
	@duckdb -init archive/queries/init.sql

# One query with the same views and macros: make sql Q="FROM mentions('quake') LIMIT 5"
sql:
	@duckdb -init archive/queries/init.sql -c "$(Q)"

# An archive table's columns and types, as DuckDB reads them: make archive-schema TABLE=bsky_posts
archive-schema:
	@duckdb -c "DESCRIBE SELECT * FROM '$(ARCHIVE)/$(TABLE)/*/*.parquet'"

up: up-services
	@echo "waiting for Kafka..."
	@for i in $$(seq 1 30); do \
		nc -z localhost 9092 2>/dev/null && break; \
		sleep 1; \
	done
	make topics

down: down-services

# Open the GitHub repo in the browser.
git-repo:
	@gh repo view jrniemiec/embercast --web

services:
	@echo "Grafana     http://localhost:3000"
	@echo "Prometheus  http://localhost:9090"
	@echo "Kafka       localhost:9092"

ps: ps-services
