#!/bin/sh
#
#   Copyright The containerd Authors.
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
# sentinel-probe - readiness probe for a lazily-pulled model mount.
#
# Reads the last SENTINEL_TAIL_BYTES of each of SENTINEL_COUNT files under
# SENTINEL_ROOT and checks that the bytes the filesystem said were there
# actually come back. See README.md for why the tail and not the head.
#
# Exit codes:
#   0  every sentinel read returned what its metadata promised
#   1  at least one sentinel read failed or came back short - the mount is
#      lying about what it holds, and this pod should not be sent traffic
#   2  the probe could not run: the root is missing, or there is nothing
#      under it big enough to be a sentinel
#
# It has no dependencies beyond a POSIX shell, find, stat (or ls), tail and wc,
# and it never writes to the mount - which matters, because the condition it is
# most likely to be run against is a node that has run out of disk.

set -u

ROOT="${SENTINEL_ROOT:-/mnt/models}"
TAIL_BYTES="${SENTINEL_TAIL_BYTES:-1048576}"
COUNT="${SENTINEL_COUNT:-3}"
MIN_SIZE="${SENTINEL_MIN_SIZE:-$TAIL_BYTES}"
# Where the chosen sentinel list is remembered between probe periods, so that
# every probe does not walk the whole mount. Delete it to re-choose.
LIST="${SENTINEL_LIST:-/tmp/.sentinel-probe.list}"
# Optional explicit list, newline or space separated. When set, no discovery
# happens at all.
FILES="${SENTINEL_FILES:-}"
TIMEOUT="${SENTINEL_TIMEOUT:-30}"
VERBOSE="${SENTINEL_VERBOSE:-0}"

log() {
	[ "$VERBOSE" = "0" ] || echo "sentinel-probe: $*" >&2
}

fail_config() {
	echo "sentinel-probe: $*" >&2
	exit 2
}

fail_read() {
	echo "sentinel-probe: $*" >&2
	exit 1
}

# size_of prints the size of a file according to its metadata. It must not read
# the file: the whole point is to compare what the metadata claims against what
# the data path delivers.
size_of() {
	if size=$(stat -c %s "$1" 2>/dev/null); then
		echo "$size"
		return 0
	fi
	# BSD stat, then ls as a last resort.
	if size=$(stat -f %z "$1" 2>/dev/null); then
		echo "$size"
		return 0
	fi
	ls -ln "$1" 2>/dev/null | awk '{print $5; exit}'
}

# choose_files picks the COUNT largest regular files under ROOT that are at
# least MIN_SIZE. Largest, because in a lazily-pulled image those are the
# weights, which are what a serving pod actually reads.
choose_files() {
	# find's -size is the cheap first cut; size_of below is the exact one.
	blocks=$((MIN_SIZE / 1024))
	[ "$blocks" -gt 0 ] && blocks=$((blocks - 1))
	find "$ROOT" -type f -size +"$blocks"k 2>/dev/null |
		while IFS= read -r f; do
			s=$(size_of "$f")
			case "$s" in
			'' | *[!0-9]*) continue ;;
			esac
			[ "$s" -ge "$MIN_SIZE" ] || continue
			echo "$s $f"
		done |
		sort -rn |
		head -n "$COUNT" |
		cut -d' ' -f2-
}

# read_tail reads the last want bytes of a file and prints how many came back.
# The read goes to /dev/null: nothing is buffered and nothing is written.
read_tail() {
	f=$1
	want=$2
	if [ -n "$TIMEOUT" ] && command -v timeout >/dev/null 2>&1; then
		timeout "$TIMEOUT" tail -c "$want" "$f" 2>/dev/null | wc -c | tr -d ' '
	else
		tail -c "$want" "$f" 2>/dev/null | wc -c | tr -d ' '
	fi
}

[ -d "$ROOT" ] || fail_config "root $ROOT is not a directory"

if [ -n "$FILES" ]; then
	# Deliberately unquoted: SENTINEL_FILES is a whitespace-separated list.
	# shellcheck disable=SC2086
	list=$(printf '%s\n' $FILES)
else
	if [ -s "$LIST" ]; then
		list=$(cat "$LIST")
		# A remembered file that has gone away means the mount changed
		# under us; re-choose rather than fail the pod for it.
		for f in $list; do
			[ -f "$f" ] || {
				log "remembered sentinel $f is gone; re-choosing"
				list=""
				break
			}
		done
	else
		list=""
	fi
	if [ -z "$list" ]; then
		list=$(choose_files)
		[ -n "$list" ] && printf '%s\n' "$list" >"$LIST" 2>/dev/null
	fi
fi

[ -n "$list" ] || fail_config "no file under $ROOT is at least $MIN_SIZE bytes; set SENTINEL_FILES or lower SENTINEL_MIN_SIZE"

printf '%s\n' "$list" | while IFS= read -r f; do
	[ -n "$f" ] || continue
	size=$(size_of "$f")
	case "$size" in
	'' | *[!0-9]*) fail_read "cannot stat $f" ;;
	esac

	want=$TAIL_BYTES
	[ "$size" -lt "$want" ] && want=$size
	[ "$want" -gt 0 ] || continue

	got=$(read_tail "$f" "$want")
	case "$got" in
	'' | *[!0-9]*) fail_read "reading the last $want bytes of $f produced nothing" ;;
	esac
	if [ "$got" -ne "$want" ]; then
		fail_read "the last $want bytes of $f read back as $got: the mount says the file is $size bytes but cannot deliver them"
	fi
	log "ok: $f tail $want bytes"
done || exit $?

exit 0
