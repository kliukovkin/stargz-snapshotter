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

package sim

import "fmt"

// The layer names the sweep scenario uses. They are cache directory names, so
// they are what Entry.Layer reports and what the per-layer results are keyed by.
const (
	// ResidentLayer is the model server that is already running and
	// serving requests out of its own working set.
	ResidentLayer = "httpcache/resident"

	// SweepLayer is the large image being pulled alongside it, read once,
	// front to back.
	SweepLayer = "httpcache/sweep"
)

// SweepScenario describes the workload the policy comparison turns on: a
// resident working set being read over and over, and a sequential pass through
// an image far larger than the budget happening beside it.
//
// This is the shape RUN-REPORT-v4 saw on the rig - a model server serving from
// a warm cache while a second, much larger image is pulled onto the same node -
// reduced to the part a policy can see.
type SweepScenario struct {
	// ChunkSize is the size of every chunk, in bytes.
	ChunkSize int64

	// ResidentChunks is how large the working set is.
	ResidentChunks int

	// SweepChunks is how long the sequential pass is. Making
	// SweepChunks*ChunkSize several times the budget is the point: the
	// sweep cannot fit, so something has to go, and which something is
	// what the policies disagree about.
	SweepChunks int

	// Rounds is how many times the resident set is read while the sweep is
	// running.
	Rounds int

	// PassInterval is the simulated time, in seconds, between one read of
	// the resident set and the next. It has to be at least the index's
	// access bucket, because inside one bucket the index drops repeat
	// reads and a policy cannot see them at all - which is a real
	// constraint on a real node, not a simplification.
	PassInterval int64

	// ChunkInterval is the simulated time, in seconds, between two chunks
	// of the sweep. A sequential pull moves much faster than a server
	// re-reads its working set, which is the whole reason the sweep looks
	// recent to an LRU.
	ChunkInterval int64

	// Start is the unix second the trace starts at.
	Start int64
}

// DefaultSweepScenario is the scenario the policy comparison test uses: a
// 100-chunk resident set read in bursts, and a sweep six times the size of the
// whole cache running through the middle of it.
func DefaultSweepScenario() SweepScenario {
	return SweepScenario{
		ChunkSize:      50000, // the shipped default chunk_size
		ResidentChunks: 100,
		SweepChunks:    1200,
		Rounds:         4,
		PassInterval:   61, // one index access bucket plus a second
		ChunkInterval:  1,
		Start:          1_700_000_000,
	}
}

// Budget is a budget that holds the resident set twice over and a fraction of
// the sweep, which is the interesting regime: there is room for the working set
// but not for the working set and the whole sweep.
func (s SweepScenario) Budget() int64 {
	return int64(s.ResidentChunks) * s.ChunkSize * 2
}

// Trace generates the scenario.
//
// A server reads its working set in bursts, so one pass over the resident set
// happens at a single instant and the passes are spaced out; the sweep is a
// sequential pull, so its chunks are spaced a second apart. That difference is
// what an LRU sees: at any moment the sweep's last few hundred chunks look more
// recently used than everything the server is holding.
//
// The order is: warm the resident set, read it again one bucket later so that
// each of its chunks has a hit recorded soon after it was cached, then run the
// sweep with resident passes interleaved, then read the resident set once more.
// That last pass is what the comparison measures: how much of the working set
// is still there after the sweep.
func (s SweepScenario) Trace() []Event {
	at := s.Start
	var events []Event

	readResident := func() {
		for i := 0; i < s.ResidentChunks; i++ {
			events = append(events, Event{
				At: at, Op: OpGet, Key: chunkKey(ResidentLayer, i), Size: s.ChunkSize,
			})
		}
		at += s.PassInterval
	}

	// Warm the resident set, then read it again: that second pass is what
	// records a hit soon enough after the add to be evidence of a working
	// set rather than of a one-off read.
	readResident()
	readResident()

	perRound := s.SweepChunks / max(s.Rounds, 1)
	for i := 0; i < s.SweepChunks; i++ {
		events = append(events, Event{
			At: at, Op: OpGet, Key: chunkKey(SweepLayer, i), Size: s.ChunkSize,
		})
		at += s.ChunkInterval
		if perRound > 0 && (i+1)%perRound == 0 {
			readResident()
		}
	}

	// And the measurement pass.
	readResident()
	return events
}

// MeasuredFrom is how many events into the trace the final resident read
// begins, so that a caller can score only that pass if it wants to.
func (s SweepScenario) MeasuredFrom(events []Event) int {
	return len(events) - s.ResidentChunks
}

func chunkKey(layer string, n int) string {
	name := fmt.Sprintf("%08x", n)
	return fmt.Sprintf("%s/%s/%s", layer, name[:2], name)
}
