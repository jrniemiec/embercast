# The Embercast

> A live newspaper written by the internet. Every Bluesky post and every
> Wikipedia edit, clustered, matched and ranked as stories break.

![The Embercast front page](docs/images/front.png)

Embercast reads the whole public Bluesky firehose — about 1.3 million
English posts a day — and every English Wikipedia edit, and turns them into
a front page of the stories people are talking about **right now**. No
newsroom, no RSS feeds, no editors: a story makes the page because
thousands of people suddenly start posting about the same thing, and it is
**confirmed** when Wikipedia editors rush to the same article.

It runs on one Mac mini, on local models, at zero cost per call.

**[How it works](#how-it-works) · [What it caught](#what-it-caught) ·
[Engineering](#engineering) · [Quick start](#quick-start) ·
[Reference](docs/reference.md) · [Runbook](docs/runbook.md)**

---

## Where there's smoke, there's fire

Social posts are fast but noisy: **smoke**. Wikipedia edits are slower but
trustworthy: **fire**. Neither alone is enough.

- A topic on Bluesky whose volume jumps far above its usual level is
  **rising**: something is happening.
- A Wikipedia article that suddenly draws many editors is a **spike**:
  something happened that matters.
- When both point at the same story, the event is **confirmed**, and the
  page shows who saw it first, by how much, and what people are saying.

---

## What it caught

Real stories from the week of November 24, 2026: when the Bluesky topic
started rising, and when Wikipedia editors confirmed it (UTC).

| Story | Rising on Bluesky | Confirmed by Wikipedia | Head start |
|---|---|---|---|
| U.S. Army to detonate 5 tons of lead azide in Iowa | Nov 25 03:19 | Nov 25 13:24 | 10 h |
| Marc Márquez announces MotoGP retirement | Nov 27 10:03 | Nov 27 10:44 | 41 min |
| Poundland collapse threatens 11,000 jobs | Nov 25 16:00 | Nov 25 16:39 | 39 min |
| Thanksgiving storms leave millions without power | Nov 27 15:43 | Nov 27 16:13 | 30 min |
| Macy's parade postponed to Saturday due to weather | Nov 25 20:54 | Nov 25 21:22 | 28 min |
| New Zealand election leaves a hung parliament | Nov 27 01:19 | Nov 27 01:29 | 10 min |
| Duran Duran guitarist Andy Taylor dies at 65 | Nov 25 21:30:07 | Nov 25 21:30:12 | 5 s |

Sometimes Wikipedia is first — Martha Firestone Ford's article was being
edited ten minutes before Bluesky caught on — and the event records that
too.

Every story has its own page: what people are saying, the most shared
links, the Wikipedia pages and edits, and the topics it is made of.

![A story page](docs/images/story.png)

And every past day has its own front page, ranked the same way:

![The front page of a past day](docs/images/day.png)

---

## How it works

```
 Bluesky Jetstream ─► read ─► embed ─► cluster ─► burst ─► title ─┐
                                                                  ├─► match ─► events ─► front page
 Wikipedia edits ───► read ─────────► watch for editor spikes ────┘
```

1. **Read.** Two readers follow the Bluesky firehose (Jetstream) and the
   Wikipedia edit stream, keep English posts with enough text, and publish
   them to Kafka. Each resumes from a saved cursor: a restart loses nothing.
2. **Embed.** Every post becomes a 768-number vector with
   `nomic-embed-text`, running locally on Ollama.
3. **Cluster.** A post joins the most similar open cluster above a cosine
   threshold, or starts a new one. Clusters live in a rolling one-hour
   window; ones nobody joins expire.
4. **Burst.** Each cluster's rate is compared with its own baseline. A
   sharp jump — several times the usual, and a high z-score — makes it
   **rising**, and a local LLM (`qwen3:8b`) gives it a title, summary, kind
   and category.
5. **Match.** Rising clusters and Wikipedia spikes join into events by
   meaning: a sighting joins the most similar open event or opens one. A
   second kind of source confirms it. Events fade, close, and merge when
   two turn out to be one story.
6. **Publish.** The web server lays out the open events as a newspaper —
   lead story, side stories, briefs by section — and offers a reload when
   new stories break.

A **focus clusterer** runs the same steps over tech posts only, with its
own keywords and looser limits, so smaller tech stories rise too; an
organisation's announcement bots are folded into one cluster so they
cannot take over.

---

## Engineering

**One machine, the whole firehose, zero per-call cost.** About 2,600
Bluesky events a minute in, 1.3 million posts a day embedded, clustered and
titled on one Mac mini (48 GB) with local models. The OpenAI chain it started
with still runs alongside as a fallback.

**Tuned on data, not guessed.** Embedding models were scored on a
golden set built from the archive (story separation, nearest neighbours, speed)
before the switch from OpenAI to local `nomic-embed-text`; cosine cutoffs
were mapped between the two models at the same wrong-join rate; and an
`eval` command compares two cluster chains on the same posts — hit rate and
lead time. Focus limits were chosen by replaying a day of posts through ten
variants.

**Restarts lose nothing.** Readers resume from cursors within the
sources' replay windows (Jetstream ~38 h, Wikipedia ~7 days). Stateful
workers rebuild their memory by replaying the last hours of Kafka and
publish nothing until they have caught up. Workers that rebuild anyway read
by time, with no consumer group, so a Kafka restart cannot leave them with
stale offsets.

**Survives bad upstream data.** Posts declared English but written in
another script are dropped. When a Jetstream host fell 7 to 12 hours
behind and served day-old posts as new, the reader learned to spot it — two
hundred stale posts in a row — and move to a healthy host on its own.

**Small processes, one binary.** Readers, embedder, clusterers, Wikipedia
watcher, matcher, archivers and the web server each run as their own
process with their own log and metrics, connected by Kafka topics. Every
process states its env, config, topics and group on its command line;
nothing is assumed.

**Observable from day one.** JSON logs with a stats line per minute,
Prometheus metrics from every process, Grafana dashboards, macOS
notifications for errors and stalls, and USD cost on every LLM and
embedding call. Every post, edit and LLM call is archived as Parquet and
queryable with DuckDB.

**Detects, doesn't predict.** No forecasting, no training, no paid or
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

Two config files go in `local/config/` first; the
[reference](docs/reference.md#installation) explains them. `make status`
shows every process; the [runbook](docs/runbook.md) covers the rest.

---

## Documentation

- [Reference](docs/reference.md) — installation, pipeline and topics,
  configuration, focus areas, web pages, observability, archive, cost,
  data layout, CLI and build reference, project structure
- [Runbook](docs/runbook.md) — daily commands, deploying, health checks,
  troubleshooting
