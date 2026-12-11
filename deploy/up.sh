#!/bin/bash
# deploy/up.sh: bring everything up: the brew services, the topics, then
# every embercast process that is not running, in all envs. Safe to repeat:
# what runs is left alone. make up runs it; so does launchd at login
# (dev.embercast.up).
set -u
cd "$(dirname "$0")/.."
log() { echo "$(date '+%F %T') $*"; }

# The API keys: from a terminal they are already set (.bashrc); launchd
# reads no shell profile, so a key not set comes from ~/.config/secrets.env.
# Only the keys the pipeline uses are exported, so the processes do not
# inherit the file's other secrets.
for k in OPENAI_API_KEY ANTHROPIC_API_KEY; do
	[ -n "$(printenv "$k")" ] && continue # set already
	[ -r ~/.config/secrets.env ] || continue
	# shellcheck disable=SC1090
	v=$(. ~/.config/secrets.env >/dev/null 2>&1; printenv "$k")
	[ -n "$v" ] && export "$k=$v"
done
unset v

# 1. Services. If Kafka is down while embercast processes still run, those
#    keep state from before the Kafka restart and need a restart themselves.
#    Checked before anything starts, so this run's own starts do not count.
kafka_was_down=0
nc -z localhost 9092 2>/dev/null || kafka_was_down=1
running_before=$(pgrep -f '^bin/embercast-' | wc -l | tr -d ' ')
brew services start kafka prometheus grafana node_exporter ollama >/dev/null 2>&1

# 2. Wait for the two the pipeline needs, up to 5 minutes each.
wait_for() { # name, command
	local i
	for i in $(seq 1 60); do
		eval "$2" >/dev/null 2>&1 && {
			log "$1 up"
			return 0
		}
		sleep 5
	done
	log "$1 not up after 5 min; nothing started"
	exit 1
}
wait_for kafka 'nc -z localhost 9092'
wait_for ollama 'curl -sf localhost:11434/api/tags'

# 2b. Keep the prod LLM loaded: Ollama unloads a model after 5 idle min, and
#     the next call waits for the reload. A request with no prompt only loads
#     it; keep_alive -1 keeps it until Ollama stops.
H=${EMBERCAST_HOME:-$HOME/.embercast} # the prod home (local/embercast-prod-home.md)
conf=$H/config/embercast-nomic.jsonc
llm=$(bin/embercast -config "$conf" config 2>/dev/null | jq -r 'select(.classify.provider == "ollama") | .classify.model')
if [ -n "$llm" ]; then
	if curl -sf -m 120 localhost:11434/api/generate -d "{\"model\":\"$llm\",\"keep_alive\":-1}" >/dev/null; then
		log "ollama keeps $llm loaded"
	else
		log "ollama: could not load $llm"
	fi
fi

# 3. Topics: creates the missing ones, leaves the rest. No build: a reboot
#    runs the binaries already in bin/.
bin/embercast topics create

# 4. Processes: deploy/procs.sh start skips any already running.
for env in prod fallback; do
	deploy/procs.sh start all "$env"
done
deploy/procs.sh status

if [ "$kafka_was_down" = 1 ] && [ "$running_before" -gt 0 ]; then
	log "Kafka was started by this run while $running_before embercast processes ran:"
	log "they keep state from before it. Restart cluster, match, wikiwatch and web"
	log "(match and web last), e.g. make restart P=match E=prod"
fi
