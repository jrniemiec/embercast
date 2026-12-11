# embercast reference

Setup details, the pipeline, configuration and commands. See the
[README](../README.md) for what embercast is, and the [runbook](runbook.md)
for operating it.

---

## Contents

- [Requirements](#requirements)
- [Installation](#installation)
- [Pipeline](#pipeline)
- [Configuration](#configuration)
- [Focus areas](#focus-areas)
- [Web pages](#web-pages)
- [Observability](#observability)
- [Archive](#archive)
- [Cost](#cost)
- [Data layout](#data-layout)
- [CLI reference](#cli-reference)
- [Build reference](#build-reference)
- [Project structure](#project-structure)

---

## Requirements

**Go:** 1.26 or later to build from source.

**macOS with Homebrew.** `deploy/procs.sh`, launchd and `watch` are macOS
specific. Developed on an Apple-silicon Mac mini (48 GB).

**Services** (`make install-services` installs them from `deploy/Brewfile`):

| Service | Used for |
|---|---|
| Kafka | the topics between processes |
| Prometheus | metrics from every process |
| Grafana | dashboards |
| node_exporter | machine CPU, memory and disk |
| DuckDB | querying the archive |
| Ollama | local embeddings and titles (installed separately) |

**Models** (Ollama): `nomic-embed-text` and `qwen3:8b` for the default chain.

**API keys** (environment, or `~/.config/secrets.env` for launchd):

| Variable | Needed for |
|---|---|
| `OPENAI_API_KEY` | the OpenAI chain (fallback embed, `gpt-4o-mini`) |
| `ANTHROPIC_API_KEY` | only if a config selects an Anthropic model |

---

## Installation

```bash
git clone https://github.com/jrniemiec/embercast.git
cd embercast
make install-services       # Kafka, Prometheus, Grafana, node_exporter, DuckDB
make prometheus-config      # point Prometheus at deploy/prometheus/prometheus.yml
make node-exporter-config   # node_exporter on localhost only
make grafana-config         # data source and dashboards from deploy/grafana
ollama pull nomic-embed-text && ollama pull qwen3:8b
make build                  # ./bin/embercast
```

Config files live in `~/.embercast/config/` (the prod home, outside the
checkout; `EMBERCAST_HOME` moves it). `deploy/procs.sh` expects
two, one per chain:

| File | Chain | Used by |
|---|---|---|
| `~/.embercast/config/embercast-openai.jsonc` | OpenAI | readers, wikiwatch, archivers, watch, fallback embed and cluster |
| `~/.embercast/config/embercast-nomic.jsonc` | nomic (prod) | embed, cluster, cluster-tech, match, web |
| `~/.embercast/config/focus-tech.jsonc` | — | cluster-tech |

Start both from `examples/config/embercast.jsonc` and the focus file from
`examples/config/focus-tech.jsonc`. The nomic file differs in `embed` (Ollama
URL, `nomic-embed-text`, 768 dims, `clustering: ` prefix), `classify`
(Ollama, `qwen3:8b`), the cosine thresholds in `cluster` and `match`,
`metrics.ports` for embed and cluster, and `paths` (`~/.embercast/logs/nomic`,
`~/.embercast/run/nomic`), so both chains can run side by side.

---

## Pipeline

```
 Bluesky Jetstream ─► read bsky ─► bsky.posts ─┬─► embed (nomic) ─► bsky.vectors.nomic ─┬─► cluster ──────┐
                                               │                                        └─► cluster-tech ─┤
                                               ├─► embed (OpenAI) ─► bsky.vectors ─► cluster (fallback)   │
                                               └─► archive ─► Parquet               bsky.clusters.nomic ◄─┘
                                                                                             │
 Wikipedia stream ──► read wiki ─► wiki.edits ─┬─► wikiwatch ─► wiki.spikes ──► match ◄──────┘
                                               └─► archive ─► Parquet             │
                                                                                  ▼
                                                                   events ─► web (:8080)
 LLM calls (cluster, match) ─► llm.calls ─► archive ─► Parquet
```

| Process | Env | Reads → writes | State |
|---|---|---|---|
| `reader` | prod | Jetstream → `bsky.posts` | cursor file |
| `wiki` | prod | EventStreams → `wiki.edits` | cursor file |
| `embed` | prod | `bsky.posts` → `bsky.vectors.nomic` | consumer group |
| `cluster` | prod | `bsky.vectors.nomic` → `bsky.clusters.nomic` | memory, 2 h replay |
| `cluster-tech` | prod | same, through the tech focus filter | memory, 6 h replay |
| `wikiwatch` | prod | `wiki.edits` → `wiki.spikes` | memory, replay |
| `match` | prod | `bsky.clusters.nomic`, `wiki.spikes` → `events` | memory, 18 h replay |
| `archive`, `archive-wiki`, `archive-calls` | prod | `bsky.posts`, `wiki.edits`, `llm.calls` → Parquet | consumer group |
| `web` | prod | `events`, clusters, edits, calls, posts → HTML | memory, replay |
| `watch` | prod | log files → macOS notifications | — |
| `embed`, `cluster` | fallback | the OpenAI chain → `bsky.vectors`, `bsky.clusters` | as above |

Topics, partitions, retention and compaction are defined once in `bus/`
and created with `embercast topics create`:

| Topic | Partitions | Retention |
|---|---|---|
| `bsky.posts`, `wiki.edits` | 6, 3 | 72 h |
| `bsky.vectors`, `bsky.vectors.nomic` | 6 | 24 h |
| `bsky.clusters`, `bsky.clusters.nomic`, `wiki.spikes`, `llm.calls` | 1 | 7 days |
| `events` | 1 | compacted: newest version per event, kept for good |

---

## Configuration

JSONC, comments allowed. Built-in defaults, then the file (`-config`), then
flags. A key missing from the file keeps its default; an unknown key is an
error. `embercast -config <file> config` prints the result as JSON.

The main sections:

| Section | Controls |
|---|---|
| `kafka` | brokers, flush timeout |
| `bsky` | Jetstream hosts and failover, `lang`, `min_runes`, `min_latin`, timeouts, checkpoints |
| `wiki` | EventStreams URL, filters, timeouts |
| `embed` | endpoint, model, dims, prefix, batch, concurrency, price, daily budget |
| `cluster` | join `threshold`, `window`, `bucket`, `singleton_ttl`, `min_authors`, `replay`, titles |
| `burst` | rising start and end: `start_ratio`, `start_z`, `min_count`, `half_life`, `floor` |
| `wikiwatch` | spike thresholds per page |
| `classify` | LLM provider and model, prices, daily budget |
| `match` | join, merge and page cosines, replay, event summaries |
| `web` | `addr`, sparkline window, strip refresh |
| `metrics` | `/metrics` port per process |
| `paths`, `log` | log and run directories, log level, trace sampling |

`examples/config/embercast.jsonc` is the reference: every key, its default
and why.

---

## Focus areas

A focus file (`-focus`) runs another `work cluster` over the same vectors,
keeping only posts that match it, and publishes into the same clusters
topic with its own cluster IDs (`tech-…`).

```jsonc
{
  "name": "tech",
  "keywords": ["openai", "nvidia", "kubernetes", "data breach", "..."],
  "domains": ["theverge.com", "arstechnica.com", "..."],
  "feeds": { "aws": ["did:plc:…", "did:plc:…"] },   // bots → one cluster
  "threshold": 0.84,      // looser joins than the main clusterer
  "singleton_ttl": "3h",
  "min_authors": 3,
  "window": "6h",
  "bucket": "15m",        // burst scored over 15 min buckets ...
  "recent": 8,            // ... the last 2 h
  "floor": 0.125,
  "min_count": 4
}
```

Keywords match whole words and phrases; domains match link cards and links.
Feeds put an organisation's announcement bots into one fixed cluster, so
they cannot crowd out real stories.

---

## Web pages

`web` serves on `:8080`:

| Path | Page |
|---|---|
| `/` , `/front` | the front page: open stories as a newspaper, lead and briefs by category, a weather box for how busy the hour is; offers a reload when new stories arrive |
| `/front?day=YYYY-MM-DD` | the front page of a past day: the stories that ran that day, ranked the same way (last 30 days) |
| `/front/<id>` | one story: summary, chart, what people are saying, shared links, Wikipedia pages and edits, topics |
| `/table` | the Today table: every open event, live over server-sent events; filters for closed today, kind and focus |
| `/table?day=YYYY-MM-DD` | the table of a past day: the events the day's front page is made from, with their voices, editors and close time; kind and focus filters, not live (last 30 days) |
| `/table?focus=tech` | the same with only the tech focus area's events: the **Tech** link next to Front page and Table on every page |
| `/event/<id>` | one table row expanded |
| `/metrics` | Prometheus metrics |

The page is read-only and has no login on `:8080`. With `web.public_addr`
set (e.g. `127.0.0.1:8081`), web serves the same pages on a second
listener for the internet, published by Tailscale Funnel:

- Only with `web.public_token`: a link with `?key=<token>` sets a cookie
  (HttpOnly, Secure; it holds a hash of the token) and redirects to the
  same URL without the key. Anything else gets a plain 404.
- The cookie lasts `web.public_cookie` (default 720h, 30 days) from that
  visit; opening the link again starts it anew. A new token ends every
  cookie at once.
- No `/metrics` or `/debug/level`, and the table has no Grafana link.
- A link may add `&user=<name>` (letters, digits, `.` `_` `-`, up to 32):
  kept in a second cookie and logged as `user` with every request;
  `anonymous` without one, and a later link without it keeps the name. It
  is a label, not a login: anyone with the token can use any name.
- The request log shows the key as `key=hidden`.

---

## Observability

**Logs.** One JSON-lines file per process under `~/.embercast/logs/` (the nomic
chain under `~/.embercast/logs/nomic/`), plus `<name>.<env>.out` for stdout and
crashes. Every line has `component`, `env`, `pid` and `version`. Every
process writes a `stats` line each minute.

```bash
make logs C=read-bsky                 # follow a log, one JSON line per entry
make status                           # state, uptime, binary current/old, build, metrics
make targets                          # every Prometheus scrape target and its health
```

**Metrics.** Every process serves `/metrics` (ports in `metrics.ports`,
9101–9113; web on 8080), including `embercast_build_info` with the running
version. Prometheus scrapes them (`deploy/prometheus/prometheus.yml`).

**Dashboards.** Grafana at `localhost:3000`, folder *embercast*:
*Pipeline health* (rates, lag, errors, costs per process) and *Live events*.

**Notifications.** `watch` follows every log and shows a macOS notification
on errors, lost stream data, a reached LLM budget, reconnect storms and
workers gone silent.

---

## Archive

`work archive <topic>` writes Parquet files, one per Kafka partition and
period, partitioned by publish day, and commits offsets only after a file is
in place: a crash leaves neither a gap nor a duplicate.

```
~/.embercast/data/archive/
├── bsky_posts/dt=YYYY-MM-DD/p<partition>-o<offset>.parquet
├── wiki_edits/dt=YYYY-MM-DD/…
└── llm_calls/dt=YYYY-MM-DD/…
```

```bash
make duck                                       # DuckDB with views and macros loaded
make sql Q="FROM mentions('quake') LIMIT 5"     # one query
make archive-count                              # posts per day
```

`archive/queries/init.sql` defines the views (`posts`, ...) and macros
`mentions('word')`, `per_hour('word')` and `url(uri, author)`. Posts take
about 0.7 GB a day.

---

## Cost

The default chain is local and costs nothing per call. Every LLM and
embedding call is still counted — tokens, model and USD at the configured
prices — in `/metrics`, in the `llm.calls` topic and its archive. Daily
budgets (`embed.daily_usd`, `classify.daily_usd`) stop paid calls when reached,
and `watch` raises a notification. The OpenAI fallback embed costs about
$0.65 a day.

---

## Data layout

Everything runtime lives under `local/` (not in git).

```
local/
├── config/                 # embercast-openai.jsonc, embercast-nomic.jsonc, focus-tech.jsonc
├── logs/                   # <command>.jsonl per process, <name>.<env>.out, up.log
│   └── nomic/              # the nomic chain's logs
├── run/                    # cursors (bsky.cursor, wiki.cursor), locks
├── data/
│   ├── archive/            # Parquet: bsky_posts, wiki_edits, llm_calls
│   └── raw/                # -sink=file output, one JSONL per UTC day
└── bench/                  # golden sets for the benchmarks
bin/
├── embercast               # make build
└── embercast-<command>     # each process's own copy, put in place by restart
```

Kafka keeps the topics in Homebrew's data directory
(`/opt/homebrew/var/lib/kraft-combined-logs`).

---

## CLI reference

Pipeline processes need `-env`, `-config` and their topics and group as
flags; `deploy/procs.sh` has every full command line. `embercast help
<command>` shows a command's flags.

### Pipeline

```
embercast read bsky           Jetstream → -out topic, resuming from the cursor
  -sink kafka|file|stdout       where posts go (stdout: live, cursor untouched)
  -lang <tag>                   declared language to keep (bsky.lang)
embercast read wiki           EventStreams → -out topic, resuming from the cursor
embercast work embed          -in posts → -out vectors (consumer group)
  -since <dur>                  a new group starts this far back
embercast work cluster        -in vectors → -out clusters, rising ones titled
  -focus <file>                 keep only posts matching a focus file
  -replay <dur>                 how far back to rebuild state on start
embercast work wikiwatch      -in edits → -out spikes
embercast work match          -in clusters, -spikes → -out events
embercast work archive <topic>  topic → Parquet
embercast web                 the pages, from -in, -events, -edits, -calls, -posts
embercast watch               -logs <dirs>: notifications from the logs
```

### Tools

```
embercast topics create|delete|list|specs   topics from bus.Specs
embercast config                            the configuration in effect, as JSON
embercast bench embed                       score embedding models on the golden set
embercast bench llm                         replay recorded LLM calls against local models
embercast bench thresholds                  map cosine cutoffs between models
embercast eval                              compare two clusters topics: hits, lead time
embercast version
```

### Global flags

```
-config <file>        config file; required for pipeline processes
-env <label>          prod, shadow, fallback; on every log line and metric
-log-dir, -run-dir    override paths.log_dir, paths.run_dir
-log-level <level>    trace|debug|info|warn|error
-metrics-addr <addr>  where /metrics is served for this run
-v                    also log to stderr
```

---

## Build reference

```bash
make build                          # ./bin/embercast, version from git describe
make test                           # all tests
make fmt / make vet
make up / make down                 # everything up / down
make status                         # every process
make start|stop|kill|restart P=<name|all> E=<env>
make show-pipeline                  # the running pipeline, from ps
make logs C=<log>                   # follow a log
make topics                         # create missing topics
make kafka-count|kafka-peek|kafka-tail TOPIC=<topic>
make duck / make sql Q="..."        # the archive in DuckDB
make targets                        # Prometheus scrape targets
make launchd-install|launchd-run|launchd-uninstall
```

---

## Project structure

```
cmd/embercast/   the binary: one subcommand per process or tool
source/          readers: Bluesky Jetstream, Wikipedia EventStreams
bus/             Kafka: topics, producers, consumers and time readers
embed/           embedding client, text preparation, repeat cache
cluster/         rolling clusters, focus filter, feeds, rising detection
burst/           burst scoring against a baseline
classify/        LLM titles, labels and summaries; prices and budgets
wikiwatch/       Wikipedia edit spikes
match/           sightings into events: join, confirm, merge, close
event/           the event model
web/             front page, day pages, story pages, Today table, SSE
archive/         Parquet writer, schemas, DuckDB queries
metrics/         Prometheus registry and server
bench/           embedding and LLM benchmarks
eval/            comparing cluster chains
internal/        config, logging, version
deploy/          procs.sh, up.sh, launchd, Prometheus, Grafana, Brewfile
examples/config/ reference config files
```
