# embercast runbook

Day-to-day operation and troubleshooting on the Mac mini. Commands run from
the repo root. See the [README](../README.md) for what each process does.

---

## Contents

- [Daily commands](#daily-commands)
- [Starting and stopping](#starting-and-stopping)
- [Deploying a change](#deploying-a-change)
- [After a reboot](#after-a-reboot)
- [Health checks](#health-checks)
- [Troubleshooting](#troubleshooting)
- [Environments](#environments)
- [Disk and retention](#disk-and-retention)
- [Remote access](#remote-access)

---

## Daily commands

```bash
make status                 # every process: STATE, UPTIME, BINARY current/old, BUILD, METRICS
make up                     # start whatever is not running (safe to repeat)
make restart P=web E=prod   # one process
make logs C=read-bsky       # follow a log (nomic chain: LOGS=local/logs/nomic C=work-cluster)
make targets                # Prometheus scrape targets and their health
open http://localhost:8080  # front page
open http://localhost:3000  # Grafana
```

`make status` columns:

| Column | Meaning |
|---|---|
| STATE | running or stopped |
| UPTIME | since the process started |
| BINARY | `current`: the process runs the same file as `bin/embercast`; `old`: rebuilt since, restart to pick it up |
| BUILD | the version the process reports on `/metrics` (`git describe`, `-dirty` for uncommitted changes) |
| METRICS | whether `/metrics` answers, and its port |

---

## Starting and stopping

| Goal | Command |
|---|---|
| Everything up | `make up` |
| Everything down | `make down` (prod, then fallback, then the brew services) |
| One process | `make start\|stop\|restart P=<name> E=<env>` |
| One env | `make stop P=all E=fallback` |
| A process that ignores SIGTERM | `make kill P=<name> E=<env>` |

`stop` sends SIGTERM and waits up to 30 s for the process to flush and
commit. Never kill embercast processes by pattern (`pkill`): prod and
fallback run the same binaries.

Process names (`P=`): `reader`, `wiki`, `embed`, `cluster`, `cluster-tech`,
`wikiwatch`, `match`, `archive`, `archive-wiki`, `archive-calls`, `watch`,
`web`. `embed` and `cluster` exist in both `prod` and `fallback`.

Each process's output goes to `local/logs/<name>.<env>.out` (crashes,
panics) and its log to `<log_dir>/<command>.jsonl`: `local/logs/` for the
processes on `embercast-openai.jsonc` (readers, wikiwatch, archivers, watch,
fallback), `local/logs/nomic/` for those on `embercast-nomic.jsonc` (embed,
cluster, cluster-tech, match, web).

---

## Deploying a change

```bash
make test
make build                          # bin/embercast
make restart P=<name> E=prod        # copies bin/embercast into place and restarts
make status                         # BINARY current, BUILD the new version
```

`restart` puts a fresh copy in place by rename, so building never touches
a running process. Which processes to restart:

| Changed | Restart |
|---|---|
| `source/` | `reader`, `wiki` |
| `embed/` | `embed` (prod; fallback too if wanted) |
| `cluster/`, `burst/`, `classify/` | `cluster`, `cluster-tech` |
| `wikiwatch/` | `wikiwatch` |
| `match/`, `event/` | `match`, then `web` |
| `web/` | `web` |
| `archive/` | `archive`, `archive-wiki`, `archive-calls` |
| `internal/config/` | every process that loads the changed keys |
| a config file only | the processes using that file |

Stateful processes (cluster, wikiwatch, match, web) replay their input on
start and publish nothing until `replay caught up` in their log: a few
seconds to a minute.

A config file with a key the running binary does not know fails at start
("unknown field"): build before restarting.

---

## After a reboot

launchd runs `make up` at login (`dev.embercast.up`), output in
`local/logs/up.log`. It starts the brew services, waits for Kafka and
Ollama, keeps the prod LLM loaded in Ollama, creates missing topics, then
starts every process.

```bash
tail -30 local/logs/up.log
make status
```

If something is missing, run `make up` again. Logging in as another macOS
user does not affect processes running under yours.

---

## Health checks

| Check | How | Healthy |
|---|---|---|
| All up | `make status` | every row running, METRICS up |
| Bluesky flowing | `make logs C=read-bsky`, stats line | `kept` ~900/min, `clamped` near 0 |
| Wikipedia flowing | `make logs C=read-wiki` | stats line every minute |
| Nothing behind | Grafana *Pipeline health*, consumer lag | near 0 |
| Clusters sane | `LOGS=local/logs/nomic make logs C=work-cluster` | ~25k clusters, ~50–60 rising |
| Stories arriving | front page | new stories through the day |
| Ollama | `ollama ps` | `qwen3:8b` and `nomic-embed-text` loaded |
| Disk | `df -h /` | well over 10% free |

`watch` raises a macOS notification on errors, lost stream data, a reached
LLM budget, reconnect storms and workers gone silent.

---

## Troubleshooting

### A process is stopped

```bash
make status
tail -50 local/logs/<name>.prod.out           # crash or panic
make logs C=<command>                         # LOGS=local/logs/nomic for the nomic chain
make start P=<name> E=prod
```

### BINARY shows old

The binary was rebuilt after the process started. `make restart P=<name>
E=prod`. BUILD shows what is actually running.

### Bluesky is late, or stories look stale

Check the reader:

```bash
jq -c 'select(.msg == "stats") | {time, kept, clamped, dropped}' local/logs/read-bsky.jsonl | tail -5
jq -c 'select(.msg | test("failover|resumed|disconnected")) | {time, msg, url, lost}' local/logs/read-bsky.jsonl | tail -10
```

- Many `too old` drops, or `source failover`: a Jetstream host has fallen
  behind and serves old posts. The reader leaves such a host on its own
  (200 old posts in a row). To pin a good host, reorder `bsky.urls` in
  `local/config/embercast-openai.jsonc` and `make restart P=reader E=prod`.
- `lost` above `lost_warn` in `source resumed`: data was skipped; nothing to
  do but note it.
- `kept` far above ~900/min with fresh posts: a real surge, or spam (see
  below).

On 2026-11-29 the us-west hosts served posts 7–12 hours old for a day and
then caught up at 7× speed; see the reader's `behindAfter` comment.

### High CPU in cluster

The cluster processes compare every post with every open cluster, so CPU
grows with posts × clusters. A surge or a replay of old posts can take them
from ~30% to several cores.

```bash
LOGS=local/logs/nomic make logs C=work-cluster     # posts, clusters, rising per minute
```

If clusters is far above ~25k, it comes back down as the extra clusters
age out of the window (1 h, singletons 30 min). Restarting does not help:
the replay reads the same posts again and loses the burst baselines.
Ollama CPU rises too while it titles the extra rising clusters.

### Kafka was restarted

Embed and the archivers resume from their consumer group. Cluster, match,
wikiwatch and web read by time with no group and carry on. `make up`
prints a warning when it started Kafka under running processes; check their
logs for errors, and restart only those that show any.

### Ollama is slow or titles are missing

```bash
ollama ps                                  # loaded models
brew services restart ollama
make up                                    # reloads the prod LLM with keep_alive
```

Ollama unloads idle models after 5 minutes; `make up` loads the classify
model with `keep_alive: -1`.

### LLM or embedding budget reached

`watch` notifies; the metric `embercast_llm_budget_reached` or
`embercast_embed_budget_reached` is 1. Raise `classify.daily_usd` or
`embed.daily_usd`, or wait for the next day.

### Foreign-language stories

The reader keeps posts declared English whose letters are at least
`bsky.min_latin` (0.5) Latin. Latin-script languages (Spanish, German...)
still get through when declared English.

### Weather and announcement bots on the front page

Bot posts labelled news can take top places. In the tech focus, add an
organisation's bot accounts as a feed (`feeds` in `focus-tech.jsonc`) to
group them into one cluster.

### The front page is empty or old

```bash
make status                                # web and match running
LOGS=local/logs/nomic make logs C=web      # replay caught up, errors
LOGS=local/logs/nomic make logs C=work-match
make restart P=web E=prod
```

### A day page has no stories

History goes back as far as the events topic (from 2026-11-23) and 30 days
at most.

---

## Environments

| Env | What | Config |
|---|---|---|
| `prod` | the readers, nomic embed and clusters, match, archivers, web, watch | both files (see README) |
| `fallback` | the OpenAI embed and cluster, kept as a standby; nothing reads its output | `embercast-openai.jsonc` |

The fallback costs about $0.65/day in OpenAI embeddings plus some CPU and
Ollama title calls. To save that: `make stop P=all E=fallback`; `make up`
starts it again at the next login unless removed from `deploy/up.sh`.

---

## Disk and retention

| Data | Size | Kept |
|---|---|---|
| Parquet archive | ~0.7 GB/day (posts) | for good; delete old `dt=` directories by hand |
| Kafka topics | ~13 GB | by topic retention (24 h – 7 days); `events` compacted, for good |
| Logs | small | for good; rotate by hand |

---

## Remote access

| From | URL | Login |
|---|---|---|
| the mini | `http://localhost:8080` | none |
| the LAN | `http://mini.local:8080` | none |
| the internet | `https://mini.<tailnet>.ts.net/?key=<token>` | the token, then a cookie |

The internet path: web serves the pages without `/metrics` and the Grafana
link on `web.public_addr` (`127.0.0.1:8081`, local only), behind
`web.public_token`; Tailscale Funnel publishes that port. Visitors install
nothing.

```bash
make funnel-on        # publish public_addr's port (survives reboots), print the link
make funnel-status    # what is published
make funnel-off       # stop publishing
make share-link       # the link again
make share-link NAME=alice   # a personal link: alice's requests are logged as user alice
```

They run `sudo tailscale funnel --bg 8081`, `tailscale funnel status` and
`sudo tailscale funnel reset`.

Share the link `make share-link` prints (`https://<host>/?key=<token>`,
the token from `local/config/embercast-nomic.jsonc`); it warns when web or
Funnel is not serving it. The first visit sets a cookie that lasts
`web.public_cookie` (720h) and drops the key from the address bar; opening
the link again renews it. Without it every path is a 404.

To lock everyone out, change the token and restart web; old links and
cookies stop working:

```bash
openssl rand -hex 24                            # paste into web.public_token in both
                                                # embercast-nomic.jsonc and embercast-openai.jsonc
make restart P=web E=prod
```

Who used it: web logs every request with `public` (served by the public
listener), `remote` (there, the visitor's IP as Tailscale forwards it) and
`user` (the name the link gave, `anonymous` without one; self-declared):

```bash
make visitors                       # today: per user, first and last visit, pages, IPs, devices; refused requests
make visitors SINCE=2026-11-30      # since a date
make visitors-follow                # live: each page view or refused request as it comes
jq -c 'select(.msg=="request served" and .public) | {time, remote, url, status}' local/logs/nomic/web.jsonl | tail -20
```

Check from outside (phone off Wi-Fi), or locally:

```bash
T=<token>
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8081/          # 404
curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:8081/?key=$T" # 303
```

Tailscale's account is the free Personal plan, signed in with Google;
first-time Funnel needs approving at the link `tailscale funnel` prints.
