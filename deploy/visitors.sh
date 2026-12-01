#!/bin/bash
# deploy/visitors.sh: who used the public page (Tailscale Funnel) and when,
# from web's request log: one row per user (the name a link's &user= gave)
# with first and last visit, pages seen, IPs, device, and what it looked at
# last; then the refused requests.
# -f follows instead: one line per page view or refused request as it
# comes (static files and the live-update stream left out), until Ctrl-C.
# Needs a web that logs public, remote (the visitor's IP) and user; older
# lines show user "-".
#
#	deploy/visitors.sh [since]     since: a date (2026-12-01), default today
#	deploy/visitors.sh -f
#	make visitors [SINCE=2026-11-30]
#	make visitors-follow
set -u
cd "$(dirname "$0")/.."
log=${WEB_LOG:-local/logs/nomic/web.jsonl}
[ -r "$log" ] || { echo "visitors: cannot read $log" >&2; exit 1; }

# The device and browser, from a user agent; whether a request is a page.
device='def device: if test("iPhone") then "iPhone" elif test("iPad") then "iPad"
	elif test("Android") then "Android" elif test("Macintosh") then "Mac"
	elif test("Windows") then "Windows" elif test("Linux") then "Linux" else "other" end
	+ (if test("Edg/") then " Edge" elif test("Firefox/") then " Firefox"
	elif test("Chrome/|CriOS/") then " Chrome" elif test("Safari/") then " Safari" else "" end);
def page: (.url | test("^/(static/|updates)") | not);
def pad(n): . + (" " * ([n - length, 0] | max));'

# One line per public page view or refused request, from stdin.
lines() {
	jq --unbuffered -r "$device"'
		select(.msg == "request served" and .public == true and (page or .status >= 400))
		| "\(.time[11:19])  \(.user // "-" | if . == "" then "-" else . end | pad(12))  \(.remote | pad(22))  \(.status)  \(.user_agent | device | pad(15))  \(.url)"'
}

if [ "${1:-}" = -f ]; then
	echo "Following public requests in $log (Ctrl-C to stop)" >&2
	tail -n 0 -F "$log" 2>/dev/null | lines
	exit 0
fi
[ "${1:-}" = -lines ] && { lines < "$log"; exit 0; } # the -f format over the whole log, for testing
since=${1:-$(date +%F)}

# Requests the public listener served since the date. A page is an HTML
# view: not a static file, not the live-update stream.
reqs() {
	jq -c --arg since "$since" 'select(.msg == "request served" and .public == true and .time >= $since)' "$log"
}

echo "Visitors since $since (public listener)"
echo
reqs | jq -rs "$device"'
	def hm: .[11:16];
	map(select(.status < 400) | .user = (.user // "" | if . == "" then "-" else . end)) | group_by(.user)
	| map({user: .[0].user, first: (map(.time) | min), last: (map(.time) | max),
		pages: (map(select(page)) | length), ips: (map(.remote) | unique),
		devices: (map(.user_agent | device) | unique | join(", ")),
		latest: ((map(select(page)) | last // {url: "-"}).url)})
	| sort_by(.last) | reverse
	| (["USER", "FIRST", "LAST", "PAGES", "IPS", "DEVICE", "LAST PAGE"] | @tsv),
	  (.[] | [.user, (.first | .[5:10] + " " + hm), (.last | .[5:10] + " " + hm), .pages,
		(.ips | if length == 1 then .[0] else "\(length) IPs" end), .devices, .latest] | @tsv)
' | column -t -s $'\t'

refused=$(reqs | jq -s 'map(select(.status == 404)) | length')
echo
echo "Refused (no or wrong key): $refused"
if [ "$refused" -gt 0 ]; then
	reqs | jq -rs 'map(select(.status == 404)) | group_by(.remote)
		| map([.[0].remote, length, (map(.url) | unique | .[:3] | join(" "))]) | sort_by(-.[1]) | .[:10][] | @tsv' |
		column -t -s $'\t' | sed 's/^/  /'
fi
