# The Embercast

> A live newspaper written by the internet.

![The Embercast front page](docs/images/front.png)

Embercast follows public streams of what people are posting and editing,
finds the subjects that suddenly draw attention, and lays them out as a
front page. Stories are not chosen by editors or taken from news feeds.
A story is selected when discussion of it rises sharply above its usual
level.

Local models (Ollama) embed over 1.3M posts a day on one machine, then
summarize and classify the topics they form, with OpenAI kept as a
fallback. Clustering and burst detection surface emerging stories within
minutes.

![The Live events dashboard in Grafana](docs/images/grafana.png)

**[What it shows](#what-it-shows) · [How it works](#how-it-works) ·
[Design](#design) · [Quick start](#quick-start) ·
[Reference](docs/reference.md) · [Runbook](docs/runbook.md)**

---

## The name

Most topics never take off: a few posts appear and then stop. Some take
off: within minutes hundreds of people are writing about the same thing.
Embercast watches every one of these early signals, the embers, and
publishes (casts) the ones that catch.

---

## What it shows

**Speed.** A story reaches the front page as soon as its volume starts
rising, usually minutes after it begins trending.

**How attention changes.** The page updates as stories rise, peak and
fade. A story's position reflects how much it is being discussed now.

**Past days.** Every day keeps its own front page, ranked the same way,
so you can see what the internet was talking about yesterday or last week.

![The front page of a past day](docs/images/day.png)

**Story pages.** Every story has its own page: what people are saying,
the most shared links, related Wikipedia pages and edits, and the topics
it is made of.

![A story page](docs/images/story.png)

**The table.** A technical view of the same data: every event with its
sources, volumes, first-seen times, and filters by kind and day.

**Amplified topics.** Embercast can raise its sensitivity for chosen
subjects, so that smaller stories in that area also rise. This edition
boosts technology news. The **Tech** link shows those stories on their own.

![The table, Tech view](docs/images/table.png)

---

## Sources

Sources plug in as separate readers. This edition reads the Bluesky
firehose (over 1.3 million English posts a day) and the English Wikipedia
edit stream. More sources are being added.

---

## How it works

```
 Bluesky Jetstream ─► read ─► embed ─► cluster ─► burst ─► title ─┐
                                                                  ├─► match ─► events ─► front page
 Wikipedia edits ───► read ─────────► watch for editor spikes ────┘
```

1. **Read.** Each source has its own reader. This edition has two: one
   follows the Bluesky firehose (Jetstream), the other the Wikipedia edit
   stream. They keep English posts with enough text and publish them to
   Kafka. Each resumes from a saved cursor after a restart.
2. **Embed.** Every post becomes a 768-dimension vector with
   `nomic-embed-text`, running locally on Ollama.
3. **Cluster.** A post joins the most similar open cluster above a cosine
   threshold, or starts a new one. Clusters live in a rolling one-hour
   window; clusters that receive no new posts expire.
4. **Burst.** Each cluster's rate is compared with its own baseline. A
   sharp jump (several times the usual rate, and a high z-score) marks it
   **rising**, and a local LLM (`qwen3:8b`) gives it a title, summary, kind
   and category.
5. **Match.** Sightings from different sources (rising clusters, Wikipedia
   editor spikes) join into events by meaning: a sighting joins the most
   similar open event or opens a new one. Events fade, close, and merge
   when two turn out to be one story.
6. **Publish.** The web server lays out the open events as a newspaper
   (lead story, side stories, briefs by section) and offers a reload when
   new stories appear.

A **focus clusterer** runs the same steps over tech posts only, with its
own keywords and looser limits, so smaller tech stories rise too. An
organisation's announcement bots are folded into one cluster so they do
not dominate it.

---

## Design

**Throughput.** About 2,600 Bluesky events a minute in, with peaks of up
to seven times that; over 1.3 million posts a day embedded, clustered and
titled on one Mac mini (M4 Pro, 48 GB unified memory) with local models.
The original OpenAI chain still runs alongside, for backup and evaluation.

**Model selection and tuning.** Embedding models were scored on a golden
set built from the archive (story separation, nearest neighbours, speed)
before the switch from OpenAI to local `nomic-embed-text`. Cosine cutoffs
were mapped between the two models at the same wrong-join rate. The `eval`
command compares two cluster chains on the same posts by hit rate and lead
time. Focus limits were chosen by replaying a day of posts through ten
variants.

**Recovery.** Readers resume from cursors within the sources' replay
windows (Jetstream about 38 h, Wikipedia about 7 days). Stateful workers
rebuild their memory by replaying the last hours of Kafka and publish
nothing until they have caught up. Workers that rebuild anyway read by
time, with no consumer group, so a Kafka restart cannot leave them with
stale offsets.

**Input validation.** Posts declared English but written in another script
are dropped. A Jetstream host once fell 7 to 12 hours behind and served
day-old posts as new; the reader now detects this (200 consecutive stale
posts) and switches to another host.

**Process layout.** Readers, embedder, clusterers, Wikipedia watcher,
matcher, archivers and the web server each run as a separate process with
its own log and metrics, connected by Kafka topics. Every process takes
its env, config, topics and group on the command line, with no implicit
defaults.

**Observability.** JSON logs with a stats line per minute, Prometheus
metrics from every process, Grafana dashboards, macOS notifications for
errors and stalls, and USD cost on every LLM and embedding call. Every
post, edit and LLM call is archived as Parquet and queryable with DuckDB.

**Scope.** Detection only: no forecasting, no model training, no paid or
restricted sources.

| | |
|---|---|
| Language | Go, one binary (`embercast <command>`) |
| Streams | Bluesky Jetstream, Wikimedia EventStreams |
| Transport | Kafka (franz-go) |
| Models | Ollama: `nomic-embed-text`, `qwen3:8b`; OpenAI fallback |
| Storage | Kafka topics, Parquet archive, DuckDB |
| Observability | Prometheus, Grafana, JSON logs, macOS notifications |
| Web | server-rendered HTML, server-sent events, no JavaScript framework |

---

## Quick start

Needs macOS with Homebrew, Go 1.26 and Ollama.

```bash
git clone https://github.com/jrniemiec/embercast.git
cd embercast
make install-services prometheus-config node-exporter-config grafana-config
ollama pull nomic-embed-text && ollama pull qwen3:8b
make build
make up                     # services, topics, then every process
open http://localhost:8080
```

Two config files go in `~/.embercast/config/` first; the
[reference](docs/reference.md#installation) explains them. `make status`
shows every process; the [runbook](docs/runbook.md) covers the rest.

---

## Documentation

- [Reference](docs/reference.md) — installation, pipeline and topics,
  configuration, focus areas, web pages, observability, archive, cost,
  data layout, CLI and build reference, project structure
- [Runbook](docs/runbook.md) — daily commands, deploying, health checks,
  troubleshooting
