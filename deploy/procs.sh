#!/usr/bin/env bash
# procs.sh start|stop|kill|restart <name|all> <env>
# procs.sh status|show-pipeline
#
# Runs embercast's long-running processes in the background. start, stop,
# kill and restart need both a process name and an env (prod, shadow,
# fallback): one process, or all of one env. Nothing is assumed: a missing
# name or env is an error. status lists every process; show-pipeline
# draws the running pipeline from ps alone.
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
embed         | work embed                -env fallback -config $OPENAI -in bsky.posts         -out bsky.vectors        -group embercast.embed
cluster       | work cluster              -env fallback -config $OPENAI -in bsky.vectors       -out bsky.clusters       -calls llm.calls -group embercast.cluster       -replay 2h
wikiwatch     | work wikiwatch            -env prod   -config $OPENAI -in wiki.edits         -out wiki.spikes         -group embercast.wikiwatch
match         | work match                -env prod   -config $NOMIC -in bsky.clusters.nomic -spikes wiki.spikes -out events -calls llm.calls -group embercast.match
archive       | work archive bsky.posts   -env prod   -config $OPENAI -group embercast.archive
archive-calls | work archive llm.calls    -env prod   -config $OPENAI -group embercast.archive.calls
archive-wiki  | work archive wiki.edits   -env prod   -config $OPENAI -group embercast.archive.edits
watch         | watch                     -env prod   -config $OPENAI -logs local/logs,local/logs/nomic
web           | web                       -env prod   -config $NOMIC -in bsky.clusters.nomic -events events -edits wiki.edits -calls llm.calls -posts bsky.posts
embed         | work embed                -env prod   -config $NOMIC  -in bsky.posts         -out bsky.vectors.nomic  -group embercast.embed.nomic   -since 2h
cluster       | work cluster              -env prod   -config $NOMIC  -in bsky.vectors.nomic -out bsky.clusters.nomic -calls llm.calls -group embercast.cluster.nomic -replay 2h
cluster-tech  | work cluster              -env prod   -config $NOMIC  -focus local/config/focus-tech.jsonc -in bsky.vectors.nomic -out bsky.clusters.nomic -calls llm.calls -group embercast.cluster.tech -replay 6h -metrics-addr :9113
"
LOGS=${LOGS:-local/logs}
PROMETHEUS=${PROMETHEUS:-localhost:9090}
GRAFANA=${GRAFANA:-localhost:3000}
OLLAMA=${OLLAMA:-localhost:11434}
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

# port_of: the process's /metrics port: its -metrics-addr if given, else
# from its -config (web serves /metrics on its page's port).
port_of() {
	local conf addr
	addr=$(flag_of "$1" metrics-addr)
	if [ -n "$addr" ]; then echo "${addr##*:}"; return; fi
	conf=$(flag_of "$1" config)
	if [ "$(component "$1")" = web ]; then
		bin/embercast -config "$conf" config 2>/dev/null | jq -r '.web.addr' | sed 's/.*://'
	else
		bin/embercast -config "$conf" config 2>/dev/null | jq -r --arg c "$(component "$1")" '.metrics.ports[$c] // empty'
	fi
}

# status prints one line per process: env, state, pid, uptime, whether it
# runs old code, and /metrics. Old: its binary was replaced after it started
# (another process's restart), or bin/embercast is newer (not installed yet).
status() {
	local n pid up b age port code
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
		port=$(port_of "$n")
		code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "localhost:$port/metrics")
		[ "$code" = 200 ] && code="up :$port" || code="down :$port"
		printf '%-14s %-8s %-8s %-6s %-12s %-8s %s\n' "$(name_of "$n")" "$(env_of "$n")" running "$pid" "$up" "$age" "$code"
	done
}

# monitoring: Prometheus, which scrapes every process's /metrics (how many
# of its embercast targets answer, and which do not), Grafana, which reads
# Prometheus, and Ollama, the model server (the models loaded now).
monitoring() {
	local h targets down n port who
	echo
	echo "  monitoring"
	if targets=$(curl -sf -m 2 "$PROMETHEUS/api/v1/targets"); then
		h=$(echo "$targets" | jq -r '[.data.activeTargets[] | select(.labels.job == "embercast")] | "\(map(select(.health == "up")) | length) of \(length) up"')
		down=""
		for port in $(echo "$targets" | jq -r '.data.activeTargets[] | select(.labels.job == "embercast" and .health != "up") | .labels.instance | sub(".*:"; "")'); do
			who=""
			for n in $(ids); do
				[ "$(port_of "$n")" = "$port" ] || continue
				who=" $(component "$n") ($(env_of "$n"), $([ -n "$(pid_of "$n")" ] && echo "running, no metrics" || echo "not running"))"
			done
			down="$down${down:+,} :$port$who"
		done
		printf '   %-11s %-7s %-5s ─▶ /metrics: %s%s\n' prometheus ":${PROMETHEUS##*:}" up "$h" "${down:+; down$down}"
	else
		printf '   %-11s %-7s %s\n' prometheus ":${PROMETHEUS##*:}" down
	fi
	if curl -sf -m 2 "$GRAFANA/api/health" >/dev/null; then
		printf '   %-11s %-7s %-5s ─▶ prometheus\n' grafana ":${GRAFANA##*:}" up
	else
		printf '   %-11s %-7s %s\n' grafana ":${GRAFANA##*:}" down
	fi
	if h=$(curl -sf -m 2 "$OLLAMA/api/ps"); then
		printf '   %-11s %-7s %-5s    loaded: %s\n' ollama ":${OLLAMA##*:}" up "$(echo "$h" | jq -r '[.models[].name] | if length == 0 then "none" else join(", ") end')"
	else
		printf '   %-11s %-7s %s\n' ollama ":${OLLAMA##*:}" down
	fi
}

# show_pipeline draws the running pipeline from ps alone: every bin/embercast-*
# process, what it reads and writes, then each topic with its writers and
# readers, in pipeline order, then a diagram per env. -calls is an output of cluster and match, and
# an input of web, like its -events, -edits and -posts.
show_pipeline() {
	ps -axo pid=,args= | awk '$2 ~ /^bin\/embercast-/' | awk '
	# The diagram, one block per env. Main lines run from each source (a
	# process with no input, or whose inputs come from another env) along
	# the output read by a process that writes on, so archive and web do
	# not end a chain early. A chain that reaches a process already drawn
	# joins it (┐ ├ ┘); edges not on a main line go under "other readers".
	# Lines are built in ASCII ("->" arrow, "=" line, "{|}!" corners) so
	# lengths are character counts, and drawn in box characters at print.
	function has(list, t,   k, a, j) { k = split(list, a, ","); for (j = 1; j <= k; j++) if (a[j] == t) return 1; return 0 }
	function lab(p, e) { return PW[p] (PE[p] == e ? "" : " (" PE[p] ")") }
	function cont(q, e,   k, a, j, r) {
		k = split(PO[q], a, ",")
		for (j = 1; j <= k; j++) for (r = 1; r <= n; r++) if (PE[r] == e && has(PI[r], a[j])) return 1
		return 0
	}
	function step(p, e,   k, a, j, r, best, sc) {
		NT = ""; NQ = 0; best = 0
		k = split(PO[p], a, ",")
		for (j = 1; j <= k; j++) for (r = 1; r <= n; r++) if (PE[r] == e && has(PI[r], a[j])) {
			sc = cont(r, e) ? 2 : 1
			if (sc > best) { best = sc; NT = a[j]; NQ = r }
		}
		if (best == 0 && k > 0) NT = a[1]
	}
	function chainlen(p, e,   m, seen) {
		m = 0; split("", seen)
		while (p && !(p in seen)) { seen[p] = 1; m++; step(p, e); p = NQ }
		return m
	}
	function draw(x) { gsub(/->/, "─▶", x); gsub(/=/, "─", x); gsub(/\{/, "┐", x); gsub(/\|/, "├", x); gsub(/\}/, "┘", x); gsub(/!/, "┤", x); print x }
	function rep(c, m,   x) { x = ""; while (m-- > 0) x = x c; return x }
	function items(c, from, to,   x, i) { x = ""; for (i = from; i <= to; i++) x = x (x == "" ? "" : " -> ") IT[c, i]; return x }
	function diagram(e,   p, q, i, j, k, m, t, a, c, d, src, ns, x, g, J, L, M, pre, tail, ord, w, rd, wr, alone) {
		print ""
		print e
		ns = 0; split("", src)
		for (p = 1; p <= n; p++) if (PE[p] == e && PO[p] != "") {
			k = split(PI[p], a, ","); m = 0
			for (j = 1; j <= k; j++) for (q = 1; q <= n; q++) if (PE[q] == e && has(PO[q], a[j])) m = 1
			if (!m) src[++ns] = p
		}
		for (i = 1; i <= ns; i++) for (j = i + 1; j <= ns; j++) if (chainlen(src[j], e) > chainlen(src[i], e)) { x = src[i]; src[i] = src[j]; src[j] = x }
		split("", V); split("", IPOS); split("", JOIN); split("", CN); split("", DRAWN); split("", ONL); split("", DONE)
		for (c = 1; c <= ns; c++) {
			p = src[c]; m = 0
			if (PI[p] != "") {
				split(PI[p], a, ","); t = a[1]
				for (q = 1; q <= n; q++) if (has(PO[q], t)) { IT[c, ++m] = lab(q, e); break }
				IT[c, ++m] = t; DRAWN[t, p] = 1; ONL[t] = 1
			}
			while (p) {
				if (p in V) { JOIN[c] = p; break }
				V[p] = c; IT[c, ++m] = lab(p, e); IPOS[p] = m
				step(p, e)
				if (NT == "") break
				IT[c, ++m] = NT; ONL[NT] = 1
				if (NQ) DRAWN[NT, NQ] = 1
				p = NQ
			}
			CN[c] = m
		}
		for (c = 1; c <= ns; c++) {
			if (c in JOIN) continue
			J = 0; g = 0
			for (k = c + 1; k <= ns; k++) if ((k in JOIN) && V[JOIN[k]] == c && (J == 0 || JOIN[k] == J)) { J = JOIN[k]; L[++g] = k }
			if (!J) { draw(" " items(c, 1, CN[c])); continue }
			pre[0] = items(c, 1, IPOS[J] - 1); M = length(pre[0])
			for (k = 1; k <= g; k++) { pre[k] = items(L[k], 1, CN[L[k]]); if (length(pre[k]) > M) M = length(pre[k]) }
			tail = items(c, IPOS[J], CN[c])
			draw(" " pre[0] " " rep("=", M - length(pre[0])) "={")
			draw(" " rep(" ", M + 2) "|-> " tail)
			for (k = 1; k <= g; k++) { draw(" " pre[k] " " rep("=", M - length(pre[k])) "=" (k == g ? "}" : "!")); DONE[L[k]] = 1 }
		}
		# a join this layout cannot draw (two joins on one chain, or into a
		# chain that itself joins): a straight line to the process, marked
		for (c = 1; c <= ns; c++) if ((c in JOIN) && !(c in DONE)) draw(" " items(c, 1, CN[c]) " -> " lab(JOIN[c], e) " (above)")
		# other readers: topics this env writes, with readers not on a main line
		w = 0; m = 0
		for (d = 0; d < 10; d++) {
			k = split(line[d], ord, "\n") - 1
			for (i = 1; i <= k; i++) for (j = i + 1; j <= k; j++) if (ord[j] < ord[i]) { x = ord[i]; ord[i] = ord[j]; ord[j] = x }
			for (i = 1; i <= k; i++) {
				t = ord[i]; rd = ""; wr = ""
				for (p = 1; p <= n; p++) if (PE[p] == e && has(PO[p], t)) wr = wr (wr == "" ? "" : ", ") lab(p, e)
				if (wr == "") continue
				for (q = 1; q <= n; q++) if (has(PI[q], t) && !((t, q) in DRAWN)) rd = rd (rd == "" ? "" : ", ") lab(q, e)
				if (rd == "" && (t in ONL)) continue
				OT[++m] = t; OR[m] = (rd == "" ? "-" : rd); OW[m] = (t in ONL ? "" : "   (written by " wr ")")
				if (length(t) > w) w = length(t)
			}
		}
		alone = ""
		for (p = 1; p <= n; p++) if (PE[p] == e && PI[p] == "" && PO[p] == "") alone = alone (alone == "" ? "" : ", ") PW[p]
		if (m || alone != "") { print ""; print "  other readers" }
		for (i = 1; i <= m; i++) draw(sprintf("   %-" w "s -> %s%s", OT[i], OR[i], OW[i]))
		if (alone != "") print "   no topics: " alone
	}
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
			else if (f == "in" || f == "spikes" || (words == "web" && (f == "events" || f == "edits" || f == "calls" || f == "posts")))
				ins = ins (ins == "" ? "" : ",") v
			else if (f == "out" || f == "calls") out = out (out == "" ? "" : ",") v
		}
		n++; P[n] = sprintf("%-8s %-6s %-16s %-24s %-26s %s", env, pid, words, cfg, (out == "" ? "-" : out), (ins == "" ? "-" : ins))
		PE[n] = env; PW[n] = words; PI[n] = ins; PO[n] = out; ENV[env] = 1
		label = words " (" env ")"
		src[n] = ins; dst[n] = out
		k = split(out, a, ",")
		for (j = 1; j <= k; j++) { W[a[j]] = W[a[j]] (W[a[j]] == "" ? "" : ", ") label; T[a[j]] = 1 }
		k = split(ins, a, ",")
		for (j = 1; j <= k; j++) { R[a[j]] = R[a[j]] (R[a[j]] == "" ? "" : ", ") label; T[a[j]] = 1 }
	}
	END {
		printf "%-8s %-6s %-16s %-24s %-26s %s\n", "ENV", "PID", "COMMAND", "CONFIG", "OUT", "IN"
		for (i = 1; i <= n; i++) print P[i]
		# depth: a topic written by a process with no input is 0; else one
		# more than the deepest input of its writer.
		for (t in T) D[t] = 0
		for (pass = 0; pass < 10; pass++)
			for (i = 1; i <= n; i++) if (dst[i] != "") {
				k = split(src[i], a, ","); d = 0
				for (j = 1; j <= k; j++) if (D[a[j]] + 1 > d) d = D[a[j]] + 1
				k = split(dst[i], b, ",")
				for (j = 1; j <= k; j++) if (d > D[b[j]]) D[b[j]] = d
			}
		print ""
		printf "%-22s %-40s %s\n", "TOPIC", "WRITTEN BY", "READ BY"
		for (d = 0; d < 10; d++)
			for (t in T) if (D[t] == d) line[d] = line[d] t "\n"
		for (d = 0; d < 10; d++) {
			m = split(line[d], ts, "\n")
			for (j = 1; j < m; j++) for (k = j + 1; k < m; k++) if (ts[k] < ts[j]) { x = ts[j]; ts[j] = ts[k]; ts[k] = x }
			for (j = 1; j < m; j++) { t = ts[j]
				printf "%-22s %-40s %s\n", t, (t in W ? W[t] : "-"), (t in R ? R[t] : "-") }
		}
		if ("prod" in ENV) diagram("prod")
		for (e in ENV) if (e != "prod") diagram(e)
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
show-pipeline)
	show_pipeline
	monitoring
	exit
	;;
*)
	echo "usage: $0 start|stop|kill|restart <name|all> <env>; $0 status|show-pipeline" >&2
	exit 2
	;;
esac
procs=$(select_procs "${2:-}" "${3:-}") || exit 2
for n in $procs; do "$action" "$n"; done
