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
# Self-test for sentinel-probe.sh. Run it from anywhere:
#
#     ./selftest.sh
#
# What it cannot test on an ordinary filesystem is the case the probe exists
# for: a mount whose metadata says a file is N bytes and whose data path then
# refuses to deliver them. An ordinary filesystem does not lie, so the
# short-read branch is exercised by putting a stub `tail` on PATH that returns
# fewer bytes than it was asked for. The real thing needs the rig.

set -u

here=$(cd "$(dirname "$0")" && pwd)
probe="$here/sentinel-probe.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

failures=0

check() {
	name=$1
	want=$2
	shift 2
	"$@" >"$work/out" 2>&1
	got=$?
	if [ "$got" -ne "$want" ]; then
		echo "FAIL: $name: exit $got, want $want"
		sed 's/^/      /' "$work/out"
		failures=$((failures + 1))
	else
		echo "ok:   $name (exit $got)"
	fi
}

mkroot() {
	root="$work/$1"
	mkdir -p "$root"
	echo "$root"
}

# A tiny tail size keeps the test fast; the probe's arithmetic does not care.
TAIL=4096

# 1. A healthy mount: three files, each larger than the tail.
root=$(mkroot healthy)
i=0
while [ "$i" -lt 3 ]; do
	dd if=/dev/zero of="$root/model-$i.bin" bs=1024 count=16 2>/dev/null
	i=$((i + 1))
done
check "a healthy mount is ready" 0 \
	env SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL SENTINEL_LIST="$work/list1" sh "$probe"

# 2. A file smaller than the tail is read in full rather than reported short.
root=$(mkroot small)
dd if=/dev/zero of="$root/small.bin" bs=1 count=100 2>/dev/null
check "a file smaller than the tail is read in full" 0 \
	env SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL SENTINEL_MIN_SIZE=1 \
	SENTINEL_LIST="$work/list2" sh "$probe"

# 3. Nothing big enough to be a sentinel is a configuration problem, not a
#    reason to take the pod out of service.
root=$(mkroot empty)
check "an empty mount is a configuration error" 2 \
	env SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL SENTINEL_LIST="$work/list3" sh "$probe"

# 4. So is a root that is not there at all.
check "a missing root is a configuration error" 2 \
	env SENTINEL_ROOT="$work/nope" SENTINEL_TAIL_BYTES=$TAIL SENTINEL_LIST="$work/list4" sh "$probe"

# 5. An explicitly named sentinel that cannot be stat'd fails the probe: the
#    mount was supposed to have it.
root=$(mkroot named)
dd if=/dev/zero of="$root/model.bin" bs=1024 count=16 2>/dev/null
check "a named sentinel that is gone fails the probe" 1 \
	env SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL \
	SENTINEL_FILES="$root/model.bin $root/absent.bin" sh "$probe"

# 6. The case the probe exists for: metadata promises bytes the data path does
#    not deliver. Simulated with a stub tail, because an ordinary filesystem
#    will not do it.
root=$(mkroot lying)
dd if=/dev/zero of="$root/model.bin" bs=1024 count=16 2>/dev/null
mkdir -p "$work/stub"
cat >"$work/stub/tail" <<'STUB'
#!/bin/sh
# Return half of what was asked for, as a mount serving a partially cached
# file would if its cache write had been lost.
exec /usr/bin/env head -c 1 /dev/zero
STUB
chmod +x "$work/stub/tail"
check "a short tail read takes the pod out of service" 1 \
	env PATH="$work/stub:$PATH" SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL \
	SENTINEL_LIST="$work/list6" sh "$probe"

# 7. The remembered sentinel list is reused rather than re-walked, and is
#    re-chosen when what it names has gone.
root=$(mkroot remembered)
dd if=/dev/zero of="$root/a.bin" bs=1024 count=16 2>/dev/null
list="$work/list7"
check "the first probe chooses and remembers" 0 \
	env SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL SENTINEL_LIST="$list" sh "$probe"
if [ ! -s "$list" ]; then
	echo "FAIL: the sentinel list was not written to $list"
	failures=$((failures + 1))
else
	echo "ok:   the sentinel list was remembered"
fi
rm -f "$root/a.bin"
dd if=/dev/zero of="$root/b.bin" bs=1024 count=16 2>/dev/null
check "a remembered sentinel that vanished is re-chosen" 0 \
	env SENTINEL_ROOT="$root" SENTINEL_TAIL_BYTES=$TAIL SENTINEL_LIST="$list" sh "$probe"

if [ "$failures" -ne 0 ]; then
	echo "$failures check(s) failed"
	exit 1
fi
echo "all checks passed"
