#!/usr/bin/env bash
# procs.sh start|stop|kill|restart <name|all> <env>
# procs.sh status|graph
#
# Runs embercast's long-running processes in the background. start, stop,
# kill and restart need both a process name and an env (prod, shadow,
# fallback): one process, or all of one env. Nothing is assumed: a missing
# name or env is an error. status lists every process; graph draws the
# running pipeline from ps alone.
#
# Each process's command line says everything about it: -env (a label, on
# every log line and metric), -config, the topics it reads and writes, and
# its consumer group. Nothing has a default, so no binary, config file or
# topic name says what is production: -env does.
#
# Binaries are named by command, not by process: both clusters run
# bin/embercast-cluster. A restart puts a new copy of bin/embercast in place
# by rename, so rebuilding bin/embercast never touches a running process,
# and a process started before the rename keeps running its own file.
#
# Processes are found by their full command line, not pid files: nothing
# goes stale. Each entry's command line is unique, and so is its name
# within its env.
set -u
cd "$(dirname "$0")/.."

OPENAI=local/config/embercast-openai.jsonc
NOMIC=local/config/embercast-nomic.jsonc

# name | command. A process is its name and its -env: "cluster" in prod and
# "cluster" in shadow are two processes. The name is for P= and the .out
# file (<name>.<env>.out) only; ps shows the binary and the command. Spaces
# in the command are free (collapsed to one). Start the shadow cluster once
# the shadow embed's backfill (-since) has caught up
# (local/embercast-embed-switch.md).
PROCS="
reader        | read bsky                 -env prod   -config $OPENAI -out bsky.posts
wiki          | read wiki                 -env prod   -config $OPENAI -out wiki.edits
embed         | work embed                -env prod   -config $OPENAI -in bsky.posts         -out bsky.vectors        -group embercast.embed
cluster       | work cluster              -env prod   -config $OPENAI -in bsky.vectors       -out bsky.clusters       -group embercast.cluster       -replay 2h
wikiwatch     | work wikiwatch            -env prod   -config $OPENAI -in wiki.edits         -out wiki.spikes         -group embercast.wikiwatch
match         | work match                -env prod   -config $OPENAI -in bsky.clusters -spikes wiki.spikes -out events -group embercast.match
archive       | work archive bsky.posts   -env prod   -config $OPENAI -group embercast.archive
archive-calls | work archive llm.calls    -env prod   -config $OPENAI -group embercast.archive.calls
archive-wiki  | work archive wiki.edits   -env prod   -config $OPENAI -group embercast.archive.edits
watch         | watch                     -env prod   -config $OPENAI
web           | web                       -env prod   -config $OPENAI -in bsky.clusters
embed         | work embed                -env shadow -config $NOMIC  -in bsky.posts         -out bsky.vectors.nomic  -group embercast.embed.nomic   -since 2h
cluster       | work cluster              -env shadow -config $NOMIC  -in bsky.vectors.nomic -out bsky.clusters.nomic -group embercast.cluster.nomic -replay 2h
"
LOGS=${LOGS:-local/logs}
STOP_WAIT=${STOP_WAIT:-30} # seconds a process gets to flush and commit after SIGTERM

trim() { sed 's/^ *//; s/ *$//'; }

# entries: one line per process, "<name>.<env>|<command>": its id, which
# every function below takes, and its command.
entries() {
	echo "$PROCS" | awk -F'|' 'NF == 2 {
		n = $1; gsub(/ /, "", n); env = ""; k = split($2, w, " ")
		for (i = 1; i < k; i++) if (w[i] == "-env") env = w[i + 1]
		print n "." env "|" $2
	}'
}
ids() { entries | cut -d'|' -f1; }
name_of() { echo "${1%.*}"; }
env_of() { echo "${1##*.}"; }

# cmd_of: the process's command, spaces collapsed, as ps shows it.
cmd_of() {
	local c
	c=$(entries | awk -F'|' -v id="$1" '$1 == id { print $2 }')
	# shellcheck disable=SC2086 # unquoted on purpose: collapses the spaces
	echo $c
}

# flag_of: the value of one flag in the entry's command, or "".
flag_of() { cmd_of "$1" | awk -v f="-$2" '{ for (i = 1; i < NF; i++) if ($i == f) { print $(i + 1); exit } }'; }

# component: the command words before the first flag ("work archive llm.calls"),
# the name metrics.ports and the log file use.
component() { cmd_of "$1" | awk '{ for (i = 1; i <= NF && $i !~ /^-/; i++) printf "%s%s", (i > 1 ? " " : ""), $i }'; }

# bin_of: the binary, named by command: "work cluster" -> bin/embercast-cluster,
# "read bsky" -> bin/embercast-read-bsky, "web" -> bin/embercast-web.
bin_of() {
	cmd_of "$1" | awk '{
		if ($1 == "work") b = $2; else if ($1 == "read") b = "read-" $2; else b = $1
		print "bin/embercast-" b
	}'
}

# pid_of: the pid of the process running exactly this entry's command line; "".
pid_of() {
	local want
	want="$(bin_of "$1") $(cmd_of "$1")"
	ps -axo pid=,args= | awk -v want="$want" '{ pid = $1; $1 = ""; sub(/^ /, ""); if ($0 == want) { print pid; exit } }'
}

# select_procs: the ids an action applies to: name in env, or all of env.
# Both are required.
select_procs() {
	local name=${1:-} env=${2:-} envs id
	envs=$(ids | sed 's/.*\.//' | sort -u | tr '\n' ' ')
	if [ -z "$name" ] || [ -z "$env" ]; then
		echo "name a process (or all) and an env: P=<name|all> E=<env>; envs: $envs" >&2
		return 2
	fi
	if ! ids | grep -q "\.$env\$"; then
		echo "unknown env $env; one of: $envs" >&2
		return 2
	fi
	if [ "$name" = all ]; then
		ids | grep "\.$env\$"
		return
	fi
	id="$name.$env"
	if ! ids | grep -qx "$id"; then
		echo "no process $name in $env; there: $(ids | grep "\.$env\$" | sed 's/\.[^.]*$//' | tr '\n' ' ')" >&2
		return 2
	fi
	echo "$id"
}

# install puts bin/embercast at the entry's binary: copy, then rename into
# place. Copying over a binary in place keeps its file, and macOS kills the
# next process started from it (Killed: 9) while it still has the old
# code signature cached, as it does when another process runs the file.
install() {
	local b
	b=$(bin_of "$1")
	cp bin/embercast "$b.tmp" && mv -f "$b.tmp" "$b"
}

start() {
	local n=$1 pid b
	pid=$(pid_of "$n")
	if [ -n "$pid" ]; then
		echo "$n: already running (pid $pid)"
		return
	fi
	b=$(bin_of "$n")
	[ -x "$b" ] || install "$n"
	mkdir -p "$LOGS"
	# shellcheck disable=SC2046 # the command is words and flags
	nohup "$b" $(cmd_of "$n") >>"$LOGS/$n.out" 2>&1 </dev/null &
	pid=$!
	nohup caffeinate -s -w "$pid" >/dev/null 2>&1 </dev/null & # the Mac stays awake while it runs
	sleep 1
	if kill -0 "$pid" 2>/dev/null; then
		echo "$n: started (pid $pid)"
		echo "  $b $(cmd_of "$n")"
	else
		echo "$n: exited at once; last lines of $LOGS/$n.out:"
		tail -5 "$LOGS/$n.out" | sed 's/^/  /'
		return 1
	fi
}

stop() {
	local n=$1 pid i
	pid=$(pid_of "$n")
	if [ -z "$pid" ]; then
		echo "$n: not running"
		return
	fi
	kill -TERM "$pid"
	for ((i = 0; i < STOP_WAIT; i++)); do
		kill -0 "$pid" 2>/dev/null || { echo "$n: stopped"; return; }
		sleep 1
	done
	kill -KILL "$pid" 2>/dev/null
	echo "$n: killed after ${STOP_WAIT}s"
}

killp() {
	local n=$1 pid
	pid=$(pid_of "$n")
	if [ -z "$pid" ]; then
		echo "$n: not running"
		return
	fi
	kill -KILL "$pid"
	echo "$n: killed"
}

restart() {
	stop "$1"
	install "$1"
	start "$1"
}

# started: the process's start time, in Unix seconds.
started() { LC_ALL=C date -j -f '%a %b %e %T %Y' "$(ps -o lstart= -p "$1" | trim)" +%s 2>/dev/null; }

# status prints one line per process: env, state, pid, uptime, whether it
# runs old code, and /metrics. Old: its binary was replaced after it started
# (another process's restart), or bin/embercast is newer (not installed yet).
status() {
	local n pid up b age port code conf
	printf '%-14s %-8s %-8s %-6s %-12s %-8s %s\n' NAME ENV STATE PID UPTIME BINARY METRICS
	for n in $(ids); do
		pid=$(pid_of "$n")
		if [ -z "$pid" ]; then
			printf '%-14s %-8s %-8s\n' "$(name_of "$n")" "$(env_of "$n")" stopped
			continue
		fi
		up=$(ps -o etime= -p "$pid" | trim)
		b=$(bin_of "$n")
		age=current
		if [ "$(stat -f %m "$b")" -gt "$(started "$pid")" ] || [ "$b" -ot bin/embercast ]; then
			age=old
		fi
		conf=$(flag_of "$n" config)
		if [ "$(component "$n")" = web ]; then
			port=$(bin/embercast -config "$conf" config 2>/dev/null | jq -r '.web.addr' | sed 's/.*://')
		else
			port=$(bin/embercast -config "$conf" config 2>/dev/null | jq -r --arg c "$(component "$n")" '.metrics.ports[$c] // empty')
		fi
		code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "localhost:$port/metrics")
		[ "$code" = 200 ] && code="up :$port" || code="down :$port"
		printf '%-14s %-8s %-8s %-6s %-12s %-8s %s\n' "$(name_of "$n")" "$(env_of "$n")" running "$pid" "$up" "$age" "$code"
	done
}

# graph draws the running pipeline from ps alone: every bin/embercast-*
# process, what it reads and writes, then each topic with its writers and
# readers, in pipeline order. web reads more topics than its -in; only the
# command line is shown.
graph() {
	ps -axo pid=,args= | awk '$2 ~ /^bin\/embercast-/' | awk '
	{
		pid = $1; words = ""; env = "-"; cfg = "-"; ins = ""; out = ""
		for (i = 3; i <= NF && $i !~ /^-/; i++) words = words (words == "" ? "" : " ") $i
		if (words ~ /^work archive /) { split(words, w, " "); ins = w[3]; words = "work archive" }
		for (; i <= NF; i++) {
			if ($i !~ /^-/) continue
			f = $i; sub(/^-+/, "", f); v = ""
			if (index(f, "=")) { v = substr(f, index(f, "=") + 1); f = substr(f, 1, index(f, "=") - 1) }
			else if (i < NF && $(i + 1) !~ /^-/) { v = $(i + 1); i++ }
			if (f == "env") env = v
			else if (f == "config") { cfg = v; sub(/.*\//, "", cfg) }
			else if (f == "in" || f == "spikes") ins = ins (ins == "" ? "" : ",") v
			else if (f == "out") out = v
		}
		n++; P[n] = sprintf("%-8s %-6s %-16s %-24s %-34s %s", env, pid, words, cfg, (ins == "" ? "-" : ins), (out == "" ? "-" : out))
		label = words " (" env ")"
		if (out != "") { W[out] = W[out] (W[out] == "" ? "" : ", ") label; T[out] = 1; src[n] = ins; dst[n] = out }
		k = split(ins, a, ",")
		for (j = 1; j <= k; j++) { R[a[j]] = R[a[j]] (R[a[j]] == "" ? "" : ", ") label; T[a[j]] = 1 }
	}
	END {
		printf "%-8s %-6s %-16s %-24s %-34s %s\n", "ENV", "PID", "COMMAND", "CONFIG", "IN", "OUT"
		for (i = 1; i <= n; i++) print P[i]
		# depth: a topic written by a process with no input is 0; else one
		# more than the deepest input of its writer.
		for (t in T) D[t] = 0
		for (pass = 0; pass < 10; pass++)
			for (i = 1; i <= n; i++) if (dst[i] != "") {
				k = split(src[i], a, ","); d = 0
				for (j = 1; j <= k; j++) if (D[a[j]] + 1 > d) d = D[a[j]] + 1
				if (d > D[dst[i]]) D[dst[i]] = d
			}
		print ""
		printf "%-22s %-32s %s\n", "TOPIC", "WRITTEN BY", "READ BY"
		for (d = 0; d < 10; d++)
			for (t in T) if (D[t] == d) line[d] = line[d] t "\n"
		for (d = 0; d < 10; d++) {
			m = split(line[d], ts, "\n")
			for (j = 1; j < m; j++) for (k = j + 1; k < m; k++) if (ts[k] < ts[j]) { x = ts[j]; ts[j] = ts[k]; ts[k] = x }
			for (j = 1; j < m; j++) { t = ts[j]
				printf "%-22s %-32s %s\n", t, (t in W ? W[t] : "-"), (t in R ? R[t] : "-") }
		}
	}'
}

action=${1:-}
case $action in
start | stop | restart) ;;
kill) action=killp ;;
status)
	status
	exit
	;;
graph)
	graph
	exit
	;;
*)
	echo "usage: $0 start|stop|kill|restart <name|all> <env>; $0 status|graph" >&2
	exit 2
	;;
esac
procs=$(select_procs "${2:-}" "${3:-}") || exit 2
for n in $procs; do "$action" "$n"; done
