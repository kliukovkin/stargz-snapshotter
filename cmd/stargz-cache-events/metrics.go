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
	"bufio"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The metric names this agent reads. It only needs four numbers, so it parses
// the exposition format by hand rather than pulling in a parser: this binary is
// meant to be small enough to read in one sitting and to depend on client-go
// and nothing else.
const (
	metricOccupancy     = "stargz_fs_cache_occupancy_ratio"
	metricEvictions     = "stargz_fs_cache_evictions_total"
	metricWritesSkipped = "stargz_fs_cache_writes_skipped_total"
	metricFetchErrors   = "stargz_fs_blob_fetch_errors_total"
)

// Sample is one scrape of the snapshotter's metrics endpoint.
type Sample struct {
	At time.Time

	// Occupancy is the cache's occupancy as a fraction of its budget.
	// HasOccupancy is false when the node has no budget configured, in
	// which case there is no pressure to report on.
	Occupancy    float64
	HasOccupancy bool

	// Evictions, WritesSkipped and FetchErrors are cumulative counters
	// summed over their label values.
	Evictions     float64
	WritesSkipped float64
	FetchErrors   float64
}

// Scrape reads one sample from a Prometheus text endpoint.
func Scrape(client *http.Client, url string) (Sample, error) {
	resp, err := client.Get(url)
	if err != nil {
		return Sample{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return Sample{}, fmt.Errorf("%s returned %s", url, resp.Status)
	}
	return ParseSample(resp.Body, time.Now())
}

// ParseSample reads the four metrics this agent watches out of the Prometheus
// text exposition format, summing each over its label values. Anything it does
// not recognise is skipped, so a snapshotter exporting more (or fewer) metrics
// than this build knows about is not an error.
func ParseSample(r io.Reader, at time.Time) (Sample, error) {
	s := Sample{At: at}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := parseMetricLine(line)
		if !ok {
			continue
		}
		switch name {
		case metricOccupancy:
			s.Occupancy, s.HasOccupancy = value, true
		case metricEvictions:
			s.Evictions += value
		case metricWritesSkipped:
			s.WritesSkipped += value
		case metricFetchErrors:
			s.FetchErrors += value
		}
	}
	if err := sc.Err(); err != nil {
		return Sample{}, err
	}
	return s, nil
}

// parseMetricLine splits `name{labels} value [timestamp]` into the metric name
// and its value, dropping the labels: every metric here is summed across them.
func parseMetricLine(line string) (string, float64, bool) {
	name := line
	if brace := strings.IndexByte(line, '{'); brace >= 0 {
		close := strings.LastIndexByte(line, '}')
		if close < brace {
			return "", 0, false
		}
		name = line[:brace]
		line = line[close+1:]
	}
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "", 0, false
	}
	// For a line with no labels the first field is the name itself.
	if name == line {
		if len(fields) < 2 {
			return "", 0, false
		}
		name, fields = fields[0], fields[1:]
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) {
		return "", 0, false
	}
	return strings.TrimSpace(name), v, true
}
