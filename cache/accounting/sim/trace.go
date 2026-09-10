/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

// Package sim replays a recorded blob cache access trace against the eviction
// policies, so that policies can be compared on a real workload without
// re-running that workload on a node.
//
// It drives the same accounting.Policy implementations the snapshotter does,
// against an in-memory model of the index rather than against bolt and a
// filesystem, and it reproduces the two properties of the real index that
// change what a policy sees: last access is recorded at a bucket granularity,
// and a repeat read inside one bucket is dropped before it reaches the index.
package sim

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Op is what a trace line records.
type Op string

const (
	// OpAdd is a chunk being committed to the cache.
	OpAdd Op = "add"

	// OpGet is a read of a chunk. A read that misses is followed by the
	// fetch and the add, so a trace may record a get for a chunk that is
	// not resident; the simulator treats that as the miss it is.
	OpGet Op = "get"
)

// Event is one line of a trace.
type Event struct {
	// At is unix seconds.
	At int64

	Op Op

	// Key is the index key: "<cache type>/<directory>/<xx>/<name>", the
	// chunk's path relative to the snapshotter root, exactly as the
	// accounting index stores it.
	Key string

	// Size is the chunk size in bytes. It is required on OpAdd and
	// optional on OpGet, where it is used only if the chunk has to be
	// admitted because the get missed.
	Size int64
}

// Trace format
//
// One event per line, whitespace separated:
//
//	<unix seconds> <add|get> <index key> <size in bytes>
//
// Blank lines and lines starting with '#' are ignored, so a trace can carry a
// header describing the run it came from. The size field may be omitted on a
// get.
//
// The format is deliberately the smallest thing that carries what a policy
// needs: when, what, how big. It is not emitted by the accounting index today
// - producing it from a live node is the next piece of work this simulator
// needs - so traces are either written by hand or generated (see scenario.go).

// ParseTrace reads a whole trace. Events are returned in the order they appear;
// the simulator does not sort them, because a trace that is out of order is a
// broken trace and silently reordering it would hide that.
func ParseTrace(r io.Reader) ([]Event, error) {
	var (
		out  []Event
		last int64
		sc   = bufio.NewScanner(r)
		line int
	)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		e, err := parseEvent(text)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if e.At < last {
			return nil, fmt.Errorf("line %d: timestamp %d goes backwards from %d", line, e.At, last)
		}
		last = e.At
		out = append(out, e)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func parseEvent(text string) (Event, error) {
	f := strings.Fields(text)
	if len(f) < 3 {
		return Event{}, fmt.Errorf("got %d fields; want at least 3 (<unix seconds> <add|get> <key> [size])", len(f))
	}
	at, err := strconv.ParseInt(f[0], 10, 64)
	if err != nil {
		return Event{}, fmt.Errorf("bad timestamp %q: %w", f[0], err)
	}
	op := Op(f[1])
	if op != OpAdd && op != OpGet {
		return Event{}, fmt.Errorf("unknown operation %q; want %q or %q", f[1], OpAdd, OpGet)
	}
	key := f[2]
	if strings.Count(key, "/") < 2 {
		return Event{}, fmt.Errorf("key %q is not an index key of the form <cache type>/<directory>/<xx>/<name>", key)
	}
	var size int64
	if len(f) > 3 {
		if size, err = strconv.ParseInt(f[3], 10, 64); err != nil {
			return Event{}, fmt.Errorf("bad size %q: %w", f[3], err)
		}
		if size < 0 {
			return Event{}, fmt.Errorf("negative size %d", size)
		}
	} else if op == OpAdd {
		return Event{}, fmt.Errorf("%q needs a size", OpAdd)
	}
	return Event{At: at, Op: op, Key: key, Size: size}, nil
}

// WriteTrace writes events in the format ParseTrace reads, so that a generated
// scenario can be kept as a fixture.
func WriteTrace(w io.Writer, events []Event) error {
	bw := bufio.NewWriter(w)
	for _, e := range events {
		if _, err := fmt.Fprintf(bw, "%d %s %s %d\n", e.At, e.Op, e.Key, e.Size); err != nil {
			return err
		}
	}
	return bw.Flush()
}
