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

package accounting

import (
	"math"
	"strings"

	"github.com/containerd/log"
)

// DefaultPolicyName is the policy used when none is configured.
const DefaultPolicyName = "lru"

// NeverEvict is the order value for an entry a policy refuses to evict. The
// engine skips those entries entirely, so a policy can veto without having to
// be consulted again.
const NeverEvict = math.MaxInt64

// Entry is one indexed chunk, as an eviction policy sees it. It is a value,
// copied out of the index under a read transaction, so a policy can neither
// mutate the index nor observe it changing underneath itself.
type Entry struct {
	// Key is the index key: "<cache type>/<directory>/<xx>/<name>", the
	// chunk's path relative to the filesystem root.
	Key string

	Size int64

	// At is the last observed access, in unix seconds.
	At int64

	// AddedAt is when the chunk entered the cache, in unix seconds.
	AddedAt int64

	// FirstHitAt is the first observed access after AddedAt, in unix
	// seconds, or 0 if the chunk has not been read since it was cached.
	FirstHitAt int64

	CacheType CacheType
}

// Layer is the "<cache type>/<directory>" prefix of the key. One cache
// directory holds the chunks of one layer, so it is the unit a per-tenant
// fairness policy divides the budget between.
func (e Entry) Layer() string {
	l, _ := dirKeyOf(e.Key)
	return l
}

// LayerTotals is what one cache directory holds.
type LayerTotals struct {
	Bytes int64
	Count int64
}

// Totals describes the whole index at the start of an eviction cycle, so that
// a policy can rank an entry relative to the rest of the cache. Pinned chunks
// are excluded: they are not eviction candidates and must not count against
// anyone's quota.
type Totals struct {
	Bytes int64
	Count int64

	// ByLayer is keyed by Entry.Layer.
	ByLayer map[string]LayerTotals

	// Target is the occupancy this cycle is evicting down to, in bytes.
	Target int64
}

// Policy chooses which cached chunks to give up when the cache is over its
// budget.
//
// Implementations are pure functions over an index snapshot: they do no I/O,
// never see the filesystem, and never see a pinned chunk. That is what lets
// the same code rank victims on a live node and replay a recorded access
// trace in the simulator (see the sim subpackage).
type Policy interface {
	// Name is the policy name as it appears in configuration and in the
	// metrics label.
	Name() string

	// Start begins one eviction cycle over an index with these totals.
	Start(t Totals) Cycle
}

// Cycle ranks the entries of a single eviction cycle.
type Cycle interface {
	// Order returns the eviction priority of an entry: the entry with the
	// smaller order is evicted first, and NeverEvict means "not a
	// candidate". It is called once per indexed chunk, so it has to be
	// cheap.
	Order(e Entry) int64

	// Select takes candidates in ascending Order and returns, in eviction
	// order, the ones to remove in order to free need bytes. It may return
	// fewer than that many bytes' worth if the policy refuses to give up
	// the rest.
	Select(cand []Entry, need int64) []Entry
}

// policyByName resolves a configured policy name. An unknown name falls back
// to the default with a warning rather than refusing to start: the alternative
// is a node whose cache is unbounded because of a typo.
func policyByName(name string, cfg BudgetConfig) Policy {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "lru":
		return lruPolicy{}
	}
	log.L.Warnf("cache accounting: unknown eviction policy %q; using %q", name, DefaultPolicyName)
	return lruPolicy{}
}

// takeInOrder is the Select shared by the policies that express everything
// they have to say through Order: walk the candidates from the front, taking
// them until enough bytes have been given up.
func takeInOrder(cand []Entry, need int64) []Entry {
	var freed int64
	for n, e := range cand {
		if freed >= need {
			return cand[:n]
		}
		freed += e.Size
	}
	return cand
}

// lruPolicy evicts the globally least recently used chunk first.
//
// It is the baseline, and its known pathology is the reason the other policies
// exist: a single cold sequential pass over a large image touches every chunk
// once, which makes all of those chunks more recently used than the working
// set of everything else on the node, so the pass evicts its neighbours'
// resident data and then its own.
type lruPolicy struct{}

func (lruPolicy) Name() string { return "lru" }

func (p lruPolicy) Start(t Totals) Cycle { return lruCycle{} }

type lruCycle struct{}

func (lruCycle) Order(e Entry) int64 { return e.At }

func (lruCycle) Select(cand []Entry, need int64) []Entry { return takeInOrder(cand, need) }
