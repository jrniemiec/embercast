#!/usr/bin/env bash
# procs.sh start|stop|kill|restart|status [name]
#
# Runs embercast's long-running processes in the background, each from its
# own copy of the binary (bin/embercast-<name>), so rebuilding bin/embercast
# never touches a running process. Without a name, the action applies to
# all of them, in the order below.
#
# Processes are found by command line, not pid files: nothing goes stale,
# and processes started by hand in a terminal are found too.
set -u
cd "$(dirname "$0")/.."

# name | command. The words before the first flag are the process name the
# log file, runlock and metrics.ports use. A process with -config uses that
# file's paths and metrics.ports, so two copies of one command (embed and
# embed-nomic) keep their logs, locks and ports apart.
#
# embed-nomic and cluster-nomic are the nomic-embed-text shadow chain
# (local/embercast-embed-switch.md). Start cluster-nomic once embed-nomic's
# backfill (-since) has caught up.
NOMIC=local/config/embercast-nomic.jsonc
PROCS="
reader|read bsky
wiki|read wiki
embed|work embed
cluster|work cluster -replay 2h
wikiwatch|work wikiwatch
match|work match
archive|work archive
archive-calls|work archive llm.calls
archive-wiki|work archive wiki.edits
watch|watch
web|web
embed-nomic|work embed -config $NOMIC -in bsky.posts -out bsky.vectors.nomic -group embercast.embed.nomic -since 2h
cluster-nomic|work cluster -config $NOMIC -in bsky.vectors.nomic -out bsky.clusters.nomic -group embercast.cluster.nomic -replay 2h
"
LOGS=${LOGS:-local/logs}
STOP_WAIT=${STOP_WAIT:-30} # seconds a process gets to flush and commit after SIGTERM

names() { echo "$PROCS" | awk -F'|' 'NF == 2 { print $1 }'; }
cmd_of() { echo "$PROCS" | awk -F'|' -v n="$1" '$1 == n { print $2 }'; }

# component: the command words before the first flag ("work cluster").
component() { cmd_of "$1" | awk '{ for (i = 1; i <= NF && $i !~ /^-/; i++) printf "%s%s", (i > 1 ? " " : ""), $i }'; }

# config_of: the process's -config flag ("-config <file>"), or "".
config_of() { cmd_of "$1" | grep -o -- '-config [^ ]*'; }

# pid of the running process, under any bin/embercast-* binary; "" if none.
# Two processes run the same command words (work embed, work cluster) with
# different -config, so the -config must match too: none for production.
pid_of() {
	local c conf pid args
	c=$(component "$1" | sed 's/\./\\./g')
	conf=$(config_of "$1")
	pgrep -fl "^bin/embercast-[a-z-]+ $c( -|\$)" | while read -r pid args; do
		case "$args" in
		*" -config "*) [ -n "$conf" ] && [[ "$args" == *" $conf"* ]] && { echo "$pid"; break; } ;;
		*) [ -z "$conf" ] && { echo "$pid"; break; } ;;
		esac
	done
}

# install puts bin/embercast at bin/embercast-<name>: copy, then rename into
# place. Copying over a binary in place keeps its file, and macOS kills the
# next process started from it (Killed: 9) while it still has the old
# code signature cached, as it does when another process runs the file.
install() {
	cp bin/embercast "bin/.embercast-$1.tmp" && mv -f "bin/.embercast-$1.tmp" "bin/embercast-$1"
}

start() {
	local n=$1 pid cmd
	cmd=$(cmd_of "$n")
	pid=$(pid_of "$n")
	if [ -n "$pid" ]; then
		echo "$n: already running (pid $pid)"
		return
	fi
	[ -x "bin/embercast-$n" ] || install "$n"
	mkdir -p "$LOGS"
	# shellcheck disable=SC2086 # cmd is words and flags
	nohup "bin/embercast-$n" $cmd >>"$LOGS/$n.out" 2>&1 </dev/null &
	pid=$!
	nohup caffeinate -s -w "$pid" >/dev/null 2>&1 </dev/null & # the Mac stays awake while it runs
	sleep 1
	if kill -0 "$pid" 2>/dev/null; then
		echo "$n: started (pid $pid)"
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

# status prints one line per process: state, pid, uptime, whether the
# running binary is older than bin/embercast, and /metrics.
status() {
	local ports web n pid up bin age port code
	web=$(bin/embercast config 2>/dev/null | jq -r '.web.addr' | sed 's/.*://')
	printf '%-14s %-8s %-6s %-12s %-28s %s\n' NAME STATE PID UPTIME BINARY METRICS
	for n in $(names); do
		pid=$(pid_of "$n")
		if [ -z "$pid" ]; then
			printf '%-14s %-8s\n' "$n" stopped
			continue
		fi
		up=$(ps -o etime= -p "$pid" | tr -d ' ')
		bin=$(ps -o args= -p "$pid" | awk '{ print $1 }')
		age=current
		[ "$bin" -ot bin/embercast ] && age=old
		[ "$bin" = "bin/embercast-$n" ] || age="$age, ${bin#bin/}"
		if [ "$n" = web ]; then
			port=$web
		else
			# shellcheck disable=SC2046 # "-config <file>" is two words, or none
			ports=$(bin/embercast $(config_of "$n") config 2>/dev/null | jq -c '.metrics.ports')
			port=$(echo "$ports" | jq -r --arg c "$(component "$n")" '.[$c] // empty')
		fi
		code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "localhost:$port/metrics")
		[ "$code" = 200 ] && code="up :$port" || code="down :$port"
		printf '%-14s %-8s %-6s %-12s %-28s %s\n' "$n" running "$pid" "$up" "$age" "$code"
	done
}

action=${1:-}
case $action in
start | stop | restart) ;;
kill) action=killp ;;
status)
	status
	exit
	;;
*)
	echo "usage: $0 start|stop|kill|restart|status [name]" >&2
	exit 2
	;;
esac
if [ -n "${2:-}" ]; then
	[ -n "$(cmd_of "$2")" ] || { echo "unknown process $2; one of: $(names | tr '\n' ' ')" >&2; exit 2; }
	"$action" "$2"
else
	for n in $(names); do "$action" "$n"; done
fi
