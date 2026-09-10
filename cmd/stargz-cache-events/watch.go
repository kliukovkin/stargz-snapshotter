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

package main

import (
	"fmt"
	"time"
)

// The reasons this agent reports. They are the node-level conditions an
// operator can act on: give the node a bigger cache volume, stop scheduling
// large pulls onto it, or find out why the volume is full.
const (
	ReasonBudgetPressure   = "CacheBudgetPressure"
	ReasonEvictionStorm    = "CacheEvictionStorm"
	ReasonPassThroughActiv = "CachePassThroughActive"
	ReasonFetchErrors      = "CacheFetchErrors"
)

// Notice is one thing worth telling the cluster about.
type Notice struct {
	Reason  string
	Message string
	// Warning is false for the notice that says a condition has cleared.
	Warning bool
}

// Thresholds decides when a sample is worth an event.
type Thresholds struct {
	// Occupancy is the fraction of the budget above which the cache is
	// reported as under pressure.
	Occupancy float64

	// EvictionRate is the number of chunks evicted per second above which
	// eviction is reported as a storm. A node steadily replacing its cache
	// contents is doing its job; a node evicting thousands of chunks a
	// second is thrashing.
	EvictionRate float64

	// Repeat is how long a condition has to stay true before it is
	// reported again. Without it a node that stays under pressure would
	// post an event on every scrape.
	Repeat time.Duration
}

// DefaultThresholds are the shipped defaults.
func DefaultThresholds() Thresholds {
	return Thresholds{
		Occupancy:    0.9,
		EvictionRate: 100,
		Repeat:       30 * time.Minute,
	}
}

// Watcher turns a stream of samples into notices. It is a pure state machine
// over samples - no clock of its own, no Kubernetes - so that the interesting
// part is testable without either.
type Watcher struct {
	th Thresholds

	last     Sample
	haveLast bool

	// firing records when each reason was last reported, so that a
	// condition that stays true is repeated rather than spammed.
	firing map[string]time.Time
	// active records which conditions are currently true, so that clearing
	// one can be reported once.
	active map[string]bool
}

func NewWatcher(th Thresholds) *Watcher {
	if th.Repeat <= 0 {
		th.Repeat = DefaultThresholds().Repeat
	}
	return &Watcher{
		th:     th,
		firing: make(map[string]time.Time),
		active: make(map[string]bool),
	}
}

// Observe folds in one sample and returns whatever is worth reporting.
func (w *Watcher) Observe(s Sample) []Notice {
	var out []Notice

	if s.HasOccupancy && s.Occupancy >= w.th.Occupancy {
		out = w.raise(out, s.At, ReasonBudgetPressure, fmt.Sprintf(
			"blob cache is %.1f%% of its byte budget; eviction is running continuously and reads that miss will go to the registry",
			s.Occupancy*100))
	} else if s.HasOccupancy {
		out = w.clear(out, ReasonBudgetPressure, fmt.Sprintf(
			"blob cache is back to %.1f%% of its byte budget", s.Occupancy*100))
	}

	if w.haveLast {
		if secs := s.At.Sub(w.last.At).Seconds(); secs > 0 {
			if rate := (s.Evictions - w.last.Evictions) / secs; rate >= w.th.EvictionRate {
				out = w.raise(out, s.At, ReasonEvictionStorm, fmt.Sprintf(
					"blob cache is evicting %.0f chunks per second; the byte budget is too small for what this node is running",
					rate))
			} else {
				out = w.clear(out, ReasonEvictionStorm, "blob cache eviction has settled")
			}
		}

		if skipped := s.WritesSkipped - w.last.WritesSkipped; skipped > 0 {
			out = w.raise(out, s.At, ReasonPassThroughActiv, fmt.Sprintf(
				"%.0f fetched chunks were served without being cached because the cache volume would not take them; reads are correct and slower",
				skipped))
		} else {
			out = w.clear(out, ReasonPassThroughActiv, "the blob cache is accepting writes again")
		}

		if errs := s.FetchErrors - w.last.FetchErrors; errs > 0 {
			out = w.raise(out, s.At, ReasonFetchErrors, fmt.Sprintf(
				"%.0f blob reads failed; unlike a cache write that could not be kept, these are reads that did not return data",
				errs))
		}
	}

	w.last, w.haveLast = s, true
	return out
}

func (w *Watcher) raise(out []Notice, at time.Time, reason, msg string) []Notice {
	if last, ok := w.firing[reason]; ok && at.Sub(last) < w.th.Repeat {
		w.active[reason] = true
		return out
	}
	w.firing[reason] = at
	w.active[reason] = true
	return append(out, Notice{Reason: reason, Message: msg, Warning: true})
}

func (w *Watcher) clear(out []Notice, reason, msg string) []Notice {
	if !w.active[reason] {
		return out
	}
	delete(w.active, reason)
	delete(w.firing, reason)
	return append(out, Notice{Reason: reason, Message: msg})
}
