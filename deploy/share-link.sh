#!/bin/bash
# deploy/share-link.sh: print the link that opens the front page from the
# internet: https://<this machine's ts.net name>/?key=<web.public_token>.
# Checks along the way that the token is set, web answers on public_addr,
# and Tailscale Funnel publishes that port; warns when one is not.
#
# -user adds &user=<name>: the name the visitor's requests are logged
# under (letters, digits, . _ -, up to 32). -port prints only the port of
# public_addr, for make funnel-on.
#
#	deploy/share-link.sh [-user name] [-port] [config]   (default ~/.embercast/config/embercast-nomic.jsonc)
#	make share-link [NAME=alice]
set -u
cd "$(dirname "$0")/.."
only_port= user=
while [ $# -gt 0 ]; do
	case $1 in
	-port) only_port=1 ;;
	-user) user=${2:-}; shift ;;
	*) break ;;
	esac
	shift
done
H=${EMBERCAST_HOME:-$HOME/.embercast} # the prod home (local/embercast-prod-home.md)
conf=${1:-$H/config/embercast-nomic.jsonc}

die() { echo "share-link: $*" >&2; exit 1; }
warn() { echo "share-link: warning: $*" >&2; }

# The same rule as web: anything else is logged as anonymous.
if [ -n "$user" ] && ! [[ $user =~ ^[A-Za-z0-9._-]{1,32}$ ]]; then
	die "user \"$user\": use 1 to 32 letters, digits, . _ or -"
fi

[ -r "$conf" ] || die "cannot read $conf"
# The value of a "key": "value" line; the config is JSONC, so no jq.
value() { sed -n "s/^[[:space:]]*\"$1\":[[:space:]]*\"\([^\"]*\)\".*/\1/p" "$conf" | head -1; }
token=$(value public_token)
addr=$(value public_addr)
[ -n "$addr" ] || die "web.public_addr is empty in $conf"
[ ${#token} -ge 32 ] || die "web.public_token in $conf is missing or shorter than 32 characters (openssl rand -hex 24)"
port=${addr##*:}
if [ -n "$only_port" ]; then
	echo "$port"
	exit 0
fi

command -v tailscale >/dev/null || die "tailscale is not installed"
host=$(tailscale status --json 2>/dev/null | jq -r '.Self.DNSName // empty' | sed 's/\.$//')
[ -n "$host" ] || die "no Tailscale name: is the machine logged in (tailscale status)?"

# web answers 404 without the key, 303 with it.
code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "http://$addr/?key=$token")
[ "$code" = 303 ] || warn "web on $addr answered ${code/000/nothing} to the key, not 303: is web running with this config (make status)?"

tailscale funnel status 2>/dev/null | grep -q "127.0.0.1:$port\|localhost:$port" ||
	warn "Funnel does not publish port $port: sudo tailscale funnel --bg $port"

echo "https://$host/?key=$token${user:+&user=$user}"
