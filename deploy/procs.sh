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

# The prod home: configs, data, cursors, logs (local/embercast-prod-home.md).
H=${EMBERCAST_HOME:-$HOME/.embercast}
OPENAI=$H/config/embercast-openai.jsonc
NOMIC=$H/config/embercast-nomic.jsonc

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
watch         | watch                     -env prod   -config $OPENAI -logs $H/logs,$H/logs/nomic
web           | web                       -env prod   -config $NOMIC -in bsky.clusters.nomic -events events -edits wiki.edits -calls llm.calls -posts bsky.posts
embed         | work embed                -env prod   -config $NOMIC  -in bsky.posts         -out bsky.vectors.nomic  -group embercast.embed.nomic   -since 2h
cluster       | work cluster              -env prod   -config $NOMIC  -in bsky.vectors.nomic -out bsky.clusters.nomic -calls llm.calls -group embercast.cluster.nomic -replay 2h
cluster-tech  | work cluster              -env prod   -config $NOMIC  -focus $H/config/focus-tech.jsonc -in bsky.vectors.nomic -out bsky.clusters.nomic -calls llm.calls -group embercast.cluster.tech -replay 6h -metrics-addr :9113
"
LOGS=${LOGS:-$H/logs}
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
# An identical binary is left alone, so a rebuild with no change does not
# mark the other processes on that binary old.
install() {
	local b
	b=$(bin_of "$1")
	cmp -s bin/embercast "$b" && return 0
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
# runs old code, the build it reports on /metrics, and /metrics. Old: its binary was replaced after it started
# (another process's restart), or bin/embercast differs (not installed yet).
status() {
	local n pid up b age port code body build env=${1:-} envs
	envs=$(ids | sed 's/.*\.//' | sort -u | tr '\n' ' ')
	if [ -n "$env" ] && ! ids | grep -q "\.$env\$"; then
		echo "unknown env $env; one of: $envs" >&2
		return 2
	fi
	printf '%-14s %-8s %-8s %-6s %-12s %-8s %-16s %s\n' NAME ENV STATE PID UPTIME BINARY BUILD METRICS
	for n in $(ids); do
		[ -z "$env" ] || [ "$(env_of "$n")" = "$env" ] || continue
		pid=$(pid_of "$n")
		if [ -z "$pid" ]; then
			printf '%-14s %-8s %-8s\n' "$(name_of "$n")" "$(env_of "$n")" stopped
			continue
		fi
		up=$(ps -o etime= -p "$pid" | trim)
		b=$(bin_of "$n")
		age=current
		if [ "$(stat -f %m "$b")" -gt "$(started "$pid")" ] || ! cmp -s "$b" bin/embercast; then
			age=old
		fi
		port=$(port_of "$n")
		body=$(curl -sf -m 2 "localhost:$port/metrics") && code="up :$port" || code="down :$port"
		build=$(printf '%s\n' "$body" | sed -n 's/^embercast_build_info{.*version="\([^"]*\)".*/\1/p' | head -1)
		printf '%-14s %-8s %-8s %-6s %-12s %-8s %-16s %s\n' "$(name_of "$n")" "$(env_of "$n")" running "$pid" "$up" "$age" "${build:--}" "$code"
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

# show_pipeline draws the running pipeline from ps: every bin/embercast-*
# process, what it reads and writes, then each topic with its writers and
# readers, in pipeline order, then one picture of all envs. A process is
# named by its PROCS entry when its command line is one (else by its
# command). -calls is an output of cluster and match, and an input of web,
# like its -events, -edits and -posts.
show_pipeline() {
	local id pid c names="" dirs=""
	for id in $(ids); do
		pid=$(pid_of "$id")
		[ -n "$pid" ] && names="$names $pid=$(name_of "$id")"
	done
	# paths.archive_dir of each config in use: where work archive writes
	# when its command line has no -dir
	for c in $(ps -axo args= | awk '$1 ~ /^bin\/embercast-/' | grep -o -- '-config [^ ]*' | awk '{ print $2 }' | sort -u); do
		dirs="$dirs $c=$(bin/embercast -config "$c" config 2>/dev/null | jq -r '.paths.archive_dir // empty')"
	done
	# colour only on a terminal, and not with NO_COLOR set (no-color.org)
	local color=0
	[ -t 1 ] && [ -z "${NO_COLOR:-}" ] && color=1
	ps -axo pid=,args= | awk '$2 ~ /^bin\/embercast-/' | awk -v names="$names" -v dirs="$dirs" -v color="$color" '
	# The picture: every env in one drawing, each process named as in
	# PROCS, in brackets ("(env)" when not prod). The longest chain from the first source
	# is the middle line; each topic fans out to all its readers (┬ ├ └), a
	# reader that writes on continues to the right, and a process or topic
	# reached again is joined from its row (┘ ┐). The branches of the first source
	# go up, the other sources and theirs go down. A process with no output
	# (web) is drawn under each topic it reads; an archive ends in its
	# directory of Parquet files. -calls topics
	# (llm.calls, written by many) are listed under the drawing instead.
	# Cells are kept per row and column: label characters in TX, line ends
	# in FU FD FL FR (up down left right), turned into box characters at print.
	function has(list, t,   k, a, j) { k = split(list, a, ","); for (j = 1; j <= k; j++) if (a[j] == t) return 1; return 0 }
	function plab(p) { return "[" PN[p] (PE[p] == "prod" ? "" : " (" PE[p] ")") "]" }
	function node(key, label) { if (!(key in NID)) { NID[key] = ++NN; NL[NN] = label; NX[NN] = 1; NENV[NN] = "prod"; NK[NN] = substr(key, 1, 1); SN[NN] = label; gsub(/[][]/, "", SN[NN]) } return NID[key] }
	function edge(a, b) { EA[++NE] = a; EB[NE] = b; CH[a, ++NC[a]] = b; IND[b]++ }
	function gap(a) { return NC[a] > 1 ? 6 : 4 }
	function endc(a) { return NX[a] + length(NL[a]) }
	function mark(r, c) { if (!(r in MAXC) || c > MAXC[r]) MAXC[r] = c }
	function hl(r, c1, c2,   c) { for (c = c1; c <= c2; c++) { FL[r, c] = 1; FR[r, c] = 1; mark(r, c) } }
	function vl(c, r1, r2,   r, lo, hi) {
		lo = r1 < r2 ? r1 : r2; hi = r1 < r2 ? r2 : r1
		for (r = lo; r <= hi; r++) { if (r > lo) FU[r, c] = 1; if (r < hi) FD[r, c] = 1; mark(r, c) }
	}
	function arrow(r, c) { TX[r, c] = "▶"; mark(r, c) }
	function place(a, r,   i) { ROW[a] = r; NP[a] = 1; for (i = 1; i <= length(NL[a]); i++) { TX[r, NX[a] + i - 1] = substr(NL[a], i, 1); TK[r, NX[a] + i - 1] = NK[a]; mark(r, NX[a] + i - 1) } }
	function same(a, b) { hl(ROW[a], endc(a) + 1, NX[b] - 3); arrow(ROW[a], NX[b] - 2) }
	function branch(a, b,   c) {
		c = endc(a) + 2
		hl(ROW[a], c - 1, c - 1); FL[ROW[a], c] = 1
		vl(c, ROW[a], ROW[b]); FR[ROW[b], c] = 1
		hl(ROW[b], c + 1, NX[b] - 3); arrow(ROW[b], NX[b] - 2)
	}
	function merge(a, b,   m) { m = NX[b] - 4; hl(ROW[a], endc(a) + 1, m - 1); FL[ROW[a], m] = 1; vl(m, ROW[a], ROW[b]) }
	function better(b, o) {
		if (DEP[b] != DEP[o]) return DEP[b] > DEP[o]
		if ((NENV[b] == "prod") != (NENV[o] == "prod")) return NENV[b] == "prod"
		return SN[b] < SN[o]
	}
	function rank(b) { return ISP[b] && !NC[b] ? 0 : NENV[b] == "prod" ? 1 : 2 }
	# lay draws a chain from a on row r, then queues the other children of
	# its nodes, rightmost node first, so their rows sit nearest the chain.
	function lay(a, r, dir,   m, i, k, b, cur, best, rk, nq) {
		m = 0; cur = a
		while (cur) {
			place(cur, r); CHN[++m] = cur; best = 0
			for (k = 1; k <= NC[cur]; k++) { b = CH[cur, k]; if (!(b in NP) && (!best || better(b, best))) best = b }
			if (best) { SAME[cur] = best; SE[++NS] = cur }
			cur = best
		}
		nq = 0
		for (i = m; i >= 1; i--) for (rk = 0; rk <= 2; rk++) for (k = 1; k <= NC[CHN[i]]; k++) {
			b = CH[CHN[i], k]
			if (b != SAME[CHN[i]] && rank(b) == rk) { QA[++nq] = CHN[i]; QB[nq] = b }
		}
		for (i = nq; i >= 1; i--) { SA[++sp] = QA[i]; SB[sp] = QB[i]; SD[sp] = dir }
	}
	function drain(   a, b, d) {
		while (sp > 0) {
			a = SA[sp]; b = SB[sp]; d = SD[sp]; sp--
			if (b in NP) { MA[++NM2] = a; MB[NM2] = b; continue }
			BA[++NB] = a; BB[NB] = b
			lay(b, d < 0 ? --TOP : ++BOT, d)
		}
	}
	function box(r, c,   u, d, l, x) {
		u = (r, c) in FU; d = (r, c) in FD; l = (r, c) in FL; x = (r, c) in FR
		if (u && d && l && x) return "┼"
		if (u && d && x) return "├"
		if (u && d && l) return "┤"
		if (l && x && d) return "┬"
		if (l && x && u) return "┴"
		if (u && d) return "│"
		if (d && x) return "┌"
		if (d && l) return "┐"
		if (u && x) return "└"
		if (u && l) return "┘"
		if (l || x) return "─"
		if (u || d) return "│"
		return " "
	}
	function picture(   p, i, j, k, a, t, ins, outs, pn, tn, ns, src, x, v, pass, r, c, s, w, side, alone) {
		for (p = 1; p <= n; p++) {
			ins = ""; outs = ""
			k = split(PI[p], a, ",")
			for (j = 1; j <= k; j++) if (a[j] in SIDE) CR[a[j]] = CR[a[j]] (CR[a[j]] == "" ? "" : ", ") plab(p) (p in FILE ? " ─▶ " FILE[p] : ""); else ins = ins (ins == "" ? "" : ",") a[j]
			k = split(PO[p], a, ",")
			for (j = 1; j <= k; j++) if (a[j] in SIDE) CW[a[j]] = CW[a[j]] (CW[a[j]] == "" ? "" : ", ") plab(p); else outs = outs (outs == "" ? "" : ",") a[j]
			if (PI[p] == "" && PO[p] == "") { alone = alone (alone == "" ? "" : ", ") plab(p); continue }
			if (ins == "" && outs == "") continue
			if (outs == "" && !(p in FILE)) {
				k = split(ins, a, ",")
				for (j = 1; j <= k; j++) { tn = node("t:" a[j], a[j]); pn = node("l:" p ":" a[j], plab(p)); NENV[pn] = PE[p]; ISP[pn] = 1; edge(tn, pn) }
				continue
			}
			pn = node("p:" p, plab(p)); NENV[pn] = PE[p]; ISP[pn] = 1
			k = split(ins, a, ",")
			for (j = 1; j <= k; j++) edge(node("t:" a[j], a[j]), pn)
			k = split(outs, a, ",")
			for (j = 1; j <= k; j++) edge(pn, node("t:" a[j], a[j]))
			if (p in FILE) edge(pn, node("f:" FILE[p], FILE[p]))
			if (ins == "") src[++ns] = pn
		}
		# DEP: the longest path below a node; NX: its column, far enough
		# right of every node that feeds it, and two more for a node fed from
		# several rows, so a join (┴ ┬) has a line on both sides.
		for (pass = 0; pass < 30; pass++) for (i = 1; i <= NE; i++) {
			if (DEP[EB[i]] + 1 > DEP[EA[i]]) DEP[EA[i]] = DEP[EB[i]] + 1
			v = endc(EA[i]) + gap(EA[i]) + (IND[EB[i]] > 1 ? 2 : 0); if (v > NX[EB[i]]) NX[EB[i]] = v
		}
		for (i = 1; i <= ns; i++) for (j = i + 1; j <= ns; j++) if (better(src[j], src[i])) { x = src[i]; src[i] = src[j]; src[j] = x }
		TOP = 0; BOT = 0; sp = 0
		for (i = 1; i <= ns; i++) { lay(src[i], i == 1 ? 0 : ++BOT, i == 1 ? -1 : 1); drain() }
		for (i = 1; i <= NS; i++) same(SE[i], SAME[SE[i]])
		for (i = 1; i <= NB; i++) branch(BA[i], BB[i])
		for (i = 1; i <= NM2; i++) merge(MA[i], MB[i])
		print ""
		print "pipeline"
		for (r = TOP; r <= BOT; r++) {
			s = ""
			s = ""; k = ""
			for (c = 0; c <= MAXC[r]; c++) {
				x = ((r, c) in TK) ? TK[r, c] : ""
				if (color && x != k) { s = s (k != "" ? "\033[0m" : "") (x in SGR ? SGR[x] : ""); k = x }
				s = s ((r, c) in TX ? TX[r, c] : box(r, c))
			}
			if (color && k != "") s = s "\033[0m"
			sub(/ +$/, "", s); print s
		}
		w = 0
		for (t in SIDE) if (length(t) > w) w = length(t)
		for (t in SIDE) { if (!side++) print ""; printf "   %-" w "s ─▶ %s   (written by %s)\n", t, (t in CR ? CR[t] : "-"), (t in CW ? CW[t] : "-") }
		if (alone != "") { print ""; print "   no topics: " alone }
	}
	BEGIN {
		# terminal colours: processes bold, topics cyan, archive files dim;
		# keys are the node kinds (l: a leaf process, drawn once per input)
		SGR["p"] = SGR["l"] = "\033[1m"; SGR["t"] = "\033[36m"; SGR["f"] = "\033[2m"
		k = split(names, a, " "); for (j = 1; j <= k; j++) { split(a[j], b, "="); NAME[b[1]] = b[2] }
		k = split(dirs, a, " "); for (j = 1; j <= k; j++) { split(a[j], b, "="); ADIR[b[1]] = b[2] }
	}
	{
		pid = $1; words = ""; env = "-"; cfg = "-"; cfgp = ""; dir = ""; ins = ""; out = ""
		for (i = 3; i <= NF && $i !~ /^-/; i++) words = words (words == "" ? "" : " ") $i
		if (words ~ /^work archive /) { split(words, w, " "); ins = w[3]; words = "work archive" }
		for (; i <= NF; i++) {
			if ($i !~ /^-/) continue
			f = $i; sub(/^-+/, "", f); v = ""
			if (index(f, "=")) { v = substr(f, index(f, "=") + 1); f = substr(f, 1, index(f, "=") - 1) }
			else if (i < NF && $(i + 1) !~ /^-/) { v = $(i + 1); i++ }
			if (f == "env") env = v
			else if (f == "config") { cfgp = v; cfg = v; sub(/.*\//, "", cfg) }
			else if (f == "dir") dir = v
			else if (f == "in" || f == "spikes" || (words == "web" && (f == "events" || f == "edits" || f == "calls" || f == "posts")))
				ins = ins (ins == "" ? "" : ",") v
			else if (f == "out" || f == "calls") { out = out (out == "" ? "" : ",") v; if (f == "calls") SIDE[v] = 1 }
		}
		n++; PN[n] = (pid in NAME ? NAME[pid] : words)
		if (words == "work archive") {
			if (dir == "") dir = ADIR[cfgp]
			t = ins; gsub(/\./, "_", t); FILE[n] = (dir == "" ? "?" : dir) "/" t "/"
		}
		P[n] = sprintf("%-14s %-8s %-6s %-16s %-24s", PN[n], env, pid, words, cfg)
		PIN[n] = (ins == "" ? "-" : ins); POUT[n] = (out != "" ? out : n in FILE ? FILE[n] : "-")
		k = split(PIN[n], a, ","); for (j = 1; j <= k; j++) if (length(a[j]) > INW) INW = length(a[j])
		PE[n] = env; PW[n] = words; PI[n] = ins; PO[n] = out; ENV[env] = 1
		label = PN[n] (env == "prod" ? "" : " (" env ")")
		src[n] = ins; dst[n] = out
		k = split(out, a, ",")
		for (j = 1; j <= k; j++) { W[a[j]] = W[a[j]] (W[a[j]] == "" ? "" : ", ") label; T[a[j]] = 1 }
		k = split(ins, a, ",")
		for (j = 1; j <= k; j++) { R[a[j]] = R[a[j]] (R[a[j]] == "" ? "" : ", ") label; T[a[j]] = 1 }
	}
	END {
		printf "%-14s %-8s %-6s %-16s %-24s %-" INW "s %s\n", "NAME", "ENV", "PID", "COMMAND", "CONFIG", "IN", "OUT"
		# one topic per line: a process with several inputs or outputs takes
		# several lines, the first with its name
		for (i = 1; i <= n; i++) {
			ki = split(PIN[i], ia, ","); ko = split(POUT[i], oa, ",")
			for (j = 1; j <= (ki > ko ? ki : ko); j++)
				printf "%s %-" INW "s %s\n", (j == 1 ? P[i] : sprintf("%" length(P[i]) "s", "")), (j <= ki ? ia[j] : ""), (j <= ko ? oa[j] : "")
		}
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
		picture()
	}'
}

action=${1:-}
case $action in
start | stop | restart) ;;
kill) action=killp ;;
status)
	# make passes "$(P) $(E)": with no P, the env is the first argument
	status "${3:-${2:-}}"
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
