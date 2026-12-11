GO     ?= go
BINARY := embercast
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS ?= -X main.buildVersion=$(VERSION)

# For the kafka-* targets: make kafka-peek TOPIC=wiki.edits N=10
KAFKA ?= localhost:9092
TOPIC ?= bsky.posts
N     ?= 5

# The prod home: configs, data, cursors, logs (local/embercast-prod-home.md).
EMBERCAST_HOME ?= $(HOME)/.embercast

# For logs and the archive-* targets: make logs C=work-archive-bsky.posts
C       ?= read-bsky
LOGS    ?= $(EMBERCAST_HOME)/logs
ARCHIVE ?= $(EMBERCAST_HOME)/data/archive
TABLE   ?= bsky_posts

.PHONY: build test fmt vet install-services up-services down-services ps-services prometheus-config node-exporter-config grafana-config install-models install-mlx up-ollama down-ollama up-mlx down-mlx targets start stop kill restart status show-pipeline ps up down launchd-install launchd-run launchd-uninstall services topics kafka-count kafka-peek kafka-tail logs archive-files archive-count archive-schema duck sql git-repo share-link funnel-on funnel-off funnel-status visitors visitors-follow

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
	@brew services list | grep -E 'kafka|prometheus|grafana|node_exporter|ollama' || true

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
	sed -i '' 's|^;*http_addr =.*|http_addr = 0.0.0.0|' $(GRAFANA_INI) # all addresses: the defaults bind 127.0.0.1, and an empty value keeps that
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

# Local models for the embedding and LLM benchmark
# (local/embercast-benchmark-local-llms.md). Ollama itself comes from
# ~/dev/mac (make ollama); make up-ollama starts it, now and at login.
# One model: make install-models PULL_MODELS=bge-m3
PULL_MODELS ?= nomic-embed-text qwen3-embedding:0.6b qwen3-embedding:4b bge-m3 embeddinggemma \
	qwen3:8b gemma3:12b llama3.1:8b
install-models:
	@command -v ollama >/dev/null || { echo "ollama is not installed: run make ollama in ~/dev/mac"; exit 1; }
	@ollama list >/dev/null 2>&1 || { echo "ollama is not running: make up-ollama"; exit 1; }
	@for m in $(PULL_MODELS); do ollama pull $$m || exit 1; done

# Kept out of up-services until the pipeline itself uses local models.
up-ollama:
	brew services start ollama
down-ollama:
	brew services stop ollama

# A Python venv with mlx-embeddings. MLX models download from Hugging Face
# on first use.
MLX_VENV ?= local/mlx
MLX_PYTHON ?= python3.13
install-mlx:
	@command -v $(MLX_PYTHON) >/dev/null || { echo "$(MLX_PYTHON) is not installed"; exit 1; }
	@[ -x $(MLX_VENV)/bin/python ] || $(MLX_PYTHON) -m venv $(MLX_VENV)
	$(MLX_VENV)/bin/pip install --quiet --upgrade pip mlx-embeddings

# The MLX embeddings server (deploy/mlx/server.py) in the background, on
# localhost:$(MLX_PORT). Log in local/logs/mlx.log.
MLX_PORT ?= 8090
MLX_PID  := local/run/mlx.pid
up-mlx:
	@[ -x $(MLX_VENV)/bin/python ] || { echo "no MLX venv: make install-mlx"; exit 1; }
	@if [ -f $(MLX_PID) ] && kill -0 $$(cat $(MLX_PID)) 2>/dev/null; then echo "mlx already running (pid $$(cat $(MLX_PID)))"; exit 0; fi; \
	mkdir -p local/run local/logs; \
	nohup $(MLX_VENV)/bin/python deploy/mlx/server.py -port $(MLX_PORT) >> local/logs/mlx.log 2>&1 & echo $$! > $(MLX_PID); \
	echo "mlx started (pid $$!, port $(MLX_PORT))"
down-mlx:
	@if [ -f $(MLX_PID) ] && kill $$(cat $(MLX_PID)) 2>/dev/null; then echo "mlx stopped"; else echo "mlx not running"; fi; \
	rm -f $(MLX_PID)

# The long-running processes, in the background (deploy/procs.sh). start,
# stop, kill and restart need P (a process name, or all) and E (its env):
# nothing is assumed.
#   make restart P=match E=prod      one process
#   make start P=all E=prod          every prod process
#   make start P=embed E=shadow      the shadow embed; P=cluster E=shadow
#                                    once the embed has caught up
#   make status                      every process, with its env; E=prod only that env
#   make show-pipeline               the running pipeline, from ps alone
# restart copies bin/embercast over the process's binary: make build first.
P ?=
E ?=
start stop kill restart status show-pipeline:
	@deploy/procs.sh $@ $(P) $(E)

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

# Follow one process's log, one JSON line per entry (C=read-bsky, work-archive-bsky.posts, ...).
logs:
	@tail -f $(LOGS)/$(C).jsonl | jq -c .

# Every archive file written, from the work archive log.
archive-files:
	@jq -c 'select(.msg == "archive file written") | {time, path, records, bytes}' \
		$(LOGS)/work-archive-bsky.posts.jsonl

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

# The link that opens the front page from the internet (Tailscale Funnel,
# web.public_token); warns when web or Funnel is not serving it. NAME=alice
# adds &user=alice: that visitor's requests are logged under the name.
share-link:
	@deploy/share-link.sh $(if $(NAME),-user $(NAME))

# Tailscale Funnel: publish web.public_addr's port to the internet (in the
# background, kept across reboots) and print the link; stop publishing;
# show what is published. on and off ask for the sudo password.
funnel-on:
	@port=$$(deploy/share-link.sh -port) && sudo tailscale funnel --bg $$port
	@deploy/share-link.sh

funnel-off:
	sudo tailscale funnel reset
	@tailscale funnel status

funnel-status:
	@tailscale funnel status

# Who used the public page: per visitor IP, first and last visit, pages,
# device; then refused requests. make visitors SINCE=2026-11-30 (default today)
visitors:
	@deploy/visitors.sh $(SINCE)

# The same as they come: one line per page view or refused request; Ctrl-C stops.
visitors-follow:
	@deploy/visitors.sh -f

# Everything up: brew services, topics, every embercast process not running
# (all envs). Safe to repeat; launchd runs the same script at login.
up:
	@deploy/up.sh

# make up at every login, through launchd (deploy/launchd/dev.embercast.up.plist).
# Install only copies the plist: launchd loads ~/Library/LaunchAgents at the
# next login, so installing starts nothing now. launchd-run runs it once now,
# as at login (output in $(EMBERCAST_HOME)/logs/up.log). Uninstall unloads and removes it.
LAUNCHD_LABEL = dev.embercast.up
LAUNCHD_PLIST = $(HOME)/Library/LaunchAgents/$(LAUNCHD_LABEL).plist
launchd-install:
	@mkdir -p $(EMBERCAST_HOME)/logs
	sed -e 's|@REPO@|$(CURDIR)|g' -e 's|@HOME@|$(EMBERCAST_HOME)|g' deploy/launchd/$(LAUNCHD_LABEL).plist > $(LAUNCHD_PLIST)
	plutil -lint $(LAUNCHD_PLIST)

launchd-run: # loading runs it (RunAtLoad); once loaded, kickstart runs it again
	@if launchctl print gui/$$(id -u)/$(LAUNCHD_LABEL) >/dev/null 2>&1; then \
		launchctl kickstart gui/$$(id -u)/$(LAUNCHD_LABEL); \
	else \
		launchctl bootstrap gui/$$(id -u) $(LAUNCHD_PLIST); \
	fi

launchd-uninstall:
	-launchctl bootout gui/$$(id -u)/$(LAUNCHD_LABEL)
	rm -f $(LAUNCHD_PLIST)

# Everything down, the reverse of make up: the embercast processes (all envs)
# first, so none is left running against a stopped Kafka, then the services.
down:
	deploy/procs.sh stop all prod
	deploy/procs.sh stop all fallback
	brew services stop node_exporter grafana prometheus kafka ollama

# Open the GitHub repo in the browser.
git-repo:
	@gh repo view jrniemiec/embercast --web

services:
	@echo "Grafana     http://localhost:3000"
	@echo "Prometheus  http://localhost:9090"
	@echo "Kafka       localhost:9092"

ps: ps-services
