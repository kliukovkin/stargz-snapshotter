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
	"sort"
	"strings"
	"time"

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

// NewPolicy resolves the policy named by cfg, filling in unset fields with
// their defaults first. It is exported so that the replay simulator ranks
// victims with exactly the code a node runs, rather than with a copy of it.
func NewPolicy(cfg BudgetConfig) Policy {
	cfg.FillDefaults()
	return policyByName(cfg.Policy, cfg)
}

// policyByName resolves a configured policy name. An unknown name falls back
// to the default with a warning rather than refusing to start: the alternative
// is a node whose cache is unbounded because of a typo.
func policyByName(name string, cfg BudgetConfig) Policy {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "lru":
		return lruPolicy{}
	case "2q":
		return twoQueuePolicy{window: cfg.PromotionWindow}
	case "proportional":
		return proportionalPolicy{}
	}
	log.L.Warnf("cache accounting: unknown eviction policy %q; using %q", name, DefaultPolicyName)
	return lruPolicy{}
}

// PolicyNames lists the configurable policies, for documentation and tests.
func PolicyNames() []string { return []string{"lru", "2q", "proportional"} }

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

// protectedBias puts every protected chunk behind every probationary one in
// the single ordering the engine sorts by. Last-access times are unix seconds,
// so a bias of 2^40 (about 35 000 years) cannot be reached by any real
// timestamp, and adding it cannot come near overflowing an int64.
const protectedBias = int64(1) << 40

// twoQueuePolicy is scan-resistant: a chunk starts in probation when it is
// cached and is promoted to protected only if it is read again within a
// window of being cached. Probation is evicted, least recently used first,
// before anything protected is touched.
//
// That is what a sequential sweep runs into. Its chunks are written once and
// read once, at the moment they are written, so they never leave probation and
// the sweep evicts its own tail instead of the working sets around it. A
// co-resident server's chunks are read again and again, so they are protected
// and survive the sweep.
//
// The window is bounded below by the index's last-access bucket: a read in the
// same bucket as the add is dropped by the repeat-access filter and never
// reaches the index at all, so a window shorter than that bucket promotes
// nothing.
type twoQueuePolicy struct {
	window time.Duration
}

func (twoQueuePolicy) Name() string { return "2q" }

func (p twoQueuePolicy) Start(t Totals) Cycle {
	w := int64(p.window / time.Second)
	if w <= 0 {
		w = int64(defaultPromotionWindow / time.Second)
	}
	return &twoQueueCycle{window: w}
}

type twoQueueCycle struct {
	window int64 // seconds

	// sawProtected records whether anything in the index earned protection.
	// Until something does, this policy's ranking is not merely similar to
	// lru's - Order returns e.At for every entry, so it is the same
	// function, and the two evict exactly the same chunks.
	sawProtected bool
}

// protected reports whether a chunk has earned its place: it was read again,
// and soon enough after being cached to be evidence of a working set rather
// than of a second pass over a large image.
func (c *twoQueueCycle) protected(e Entry) bool {
	return e.FirstHitAt != 0 && e.FirstHitAt-e.AddedAt <= c.window
}

func (c *twoQueueCycle) Order(e Entry) int64 {
	if c.protected(e) {
		c.sawProtected = true
		return e.At + protectedBias
	}
	return e.At
}

func (c *twoQueueCycle) Select(cand []Entry, need int64) []Entry { return takeInOrder(cand, need) }

// effectiveName satisfies the engine's optional check for a policy that is not
// doing what its name says.
//
// A freshly rebuilt index has no promotion history - the scan cannot invent
// one - so 2q starts out ranking by last access alone, which is lru. Reporting
// "2q" through that window would put the honest label on the dishonest state,
// and the eviction counters would attribute to a scan-resistant policy work
// that was done without any scan resistance. The name keeps the configured
// policy in it, so a reader can tell this apart from a configuration that was
// never applied.
func (c *twoQueueCycle) effectiveName() string {
	if c.sawProtected {
		return "2q"
	}
	return "2q-unpromoted"
}

// proportionalPolicy gives every layer a share of the budget and takes the
// excess back, least recently used first, from the layers that are over
// theirs. A layer at or below its share is never touched, so one tenant
// sweeping a large image cannot displace more than its own share of the cache.
//
// The shares are max-min fair: the target is divided equally, layers that want
// less than an equal share get what they want, and what they leave over is
// redivided among the rest. A layer here is one cache directory, which is one
// layer of one image.
type proportionalPolicy struct{}

func (proportionalPolicy) Name() string { return "proportional" }

func (proportionalPolicy) Start(t Totals) Cycle {
	return &proportionalCycle{excess: fairShareExcess(t)}
}

type proportionalCycle struct {
	// excess is how many bytes each over-quota layer has to give up.
	// Layers that are within their share are absent.
	excess map[string]int64
}

// fairShareExcess computes each layer's max-min fair share of Target and
// returns, for the layers that hold more than their share, how much more.
func fairShareExcess(t Totals) map[string]int64 {
	excess := make(map[string]int64)
	if len(t.ByLayer) == 0 || t.Target < 0 {
		return excess
	}

	type layer struct {
		name  string
		bytes int64
	}
	layers := make([]layer, 0, len(t.ByLayer))
	for name, lt := range t.ByLayer {
		layers = append(layers, layer{name, lt.Bytes})
	}
	// Ascending, so that the layers which cannot use a full equal share
	// are settled first and what they leave over is redivided.
	sort.Slice(layers, func(a, b int) bool {
		if layers[a].bytes != layers[b].bytes {
			return layers[a].bytes < layers[b].bytes
		}
		return layers[a].name < layers[b].name
	})

	remaining := t.Target
	for n, l := range layers {
		left := int64(len(layers) - n)
		share := remaining / left
		if l.bytes <= share {
			remaining -= l.bytes
			continue
		}
		// Everything from here on holds at least this much, so they all
		// settle at the same share.
		for _, over := range layers[n:] {
			excess[over.name] = over.bytes - share
		}
		break
	}
	return excess
}

func (c *proportionalCycle) Order(e Entry) int64 {
	if c.excess[e.Layer()] <= 0 {
		return NeverEvict // this layer is within its share
	}
	return e.At
}

// Select walks the candidates in order but stops taking from a layer once it
// has given up its excess, so that trimming the worst offender does not turn
// into evicting all of it.
func (c *proportionalCycle) Select(cand []Entry, need int64) []Entry {
	budget := make(map[string]int64, len(c.excess))
	for name, e := range c.excess {
		budget[name] = e
	}
	var (
		out   []Entry
		freed int64
	)
	for _, e := range cand {
		if freed >= need {
			break
		}
		layer := e.Layer()
		if budget[layer] <= 0 {
			continue
		}
		budget[layer] -= e.Size
		freed += e.Size
		out = append(out, e)
	}
	return out
}
