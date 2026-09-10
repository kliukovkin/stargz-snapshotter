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

package cache

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestIsNoSpace(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"no error", nil, false},
		{"bare ENOSPC", syscall.ENOSPC, true},
		{"bare EDQUOT", syscall.EDQUOT, true},
		{
			name: "ENOSPC inside a PathError inside a wrapped error",
			err:  fmt.Errorf("failed to cache: %w", &os.PathError{Op: "write", Path: "/x", Err: syscall.ENOSPC}),
			want: true,
		},
		{"a different errno", syscall.EACCES, false},
		{"not an errno at all", errors.New("broken"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsNoSpace(tt.err); got != tt.want {
				t.Errorf("IsNoSpace(%v) = %v; want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestRetryOnNoSpace pins the emergency-reclaim-and-retry rule: exactly one
// retry, only for an out-of-space failure, and only when the reclaim actually
// freed something - retrying into a disk that is still full would just be a
// second failure and a second stall.
func TestRetryOnNoSpace(t *testing.T) {
	tests := []struct {
		name string
		// errs is what successive attempts return.
		errs        []error
		freed       int64
		wantErr     error
		wantCalls   int
		wantReclaim int
	}{
		{
			name:      "a write that succeeds asks for nothing",
			errs:      []error{nil},
			wantCalls: 1,
		},
		{
			name:      "a failure that is not about space is not retried",
			errs:      []error{syscall.EACCES},
			wantErr:   syscall.EACCES,
			wantCalls: 1,
		},
		{
			name:        "out of space, reclaim frees room, the retry succeeds",
			errs:        []error{syscall.ENOSPC, nil},
			freed:       1 << 20,
			wantCalls:   2,
			wantReclaim: 1,
		},
		{
			name:        "out of space twice reports the second failure",
			errs:        []error{syscall.ENOSPC, syscall.ENOSPC},
			freed:       1 << 20,
			wantErr:     syscall.ENOSPC,
			wantCalls:   2,
			wantReclaim: 1,
		},
		{
			name:        "nothing could be freed, so there is nothing to retry into",
			errs:        []error{syscall.ENOSPC, nil},
			freed:       0,
			wantErr:     syscall.ENOSPC,
			wantCalls:   1,
			wantReclaim: 1,
		},
		{
			name:        "over quota is treated as out of space",
			errs:        []error{syscall.EDQUOT, nil},
			freed:       1 << 20,
			wantCalls:   2,
			wantReclaim: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls, reclaims int
			err := retryOnNoSpace(
				func() int64 { reclaims++; return tt.freed },
				func() error {
					e := tt.errs[min(calls, len(tt.errs)-1)]
					calls++
					return e
				})
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("got error %v; want %v", err, tt.wantErr)
			}
			if calls != tt.wantCalls {
				t.Errorf("the operation ran %d times; want %d", calls, tt.wantCalls)
			}
			if reclaims != tt.wantReclaim {
				t.Errorf("asked for space %d times; want %d", reclaims, tt.wantReclaim)
			}
		})
	}
}

// TestCacheDoesNotAskForSpaceOnUnrelatedFailures makes sure the retry is keyed
// on the failure being about space and not on a write having failed at all: a
// permissions problem is not fixed by throwing cached data away.
func TestCacheDoesNotAskForSpaceOnUnrelatedFailures(t *testing.T) {
	dir := t.TempDir()
	r := newRecorder()
	r.freed = 1 << 20
	c, err := NewDirectoryCache(dir, DirectoryCacheConfig{SyncAdd: true, Direct: true, Accountant: r})
	if err != nil {
		t.Fatalf("failed to make cache: %v", err)
	}

	// Replace the staging directory with a regular file, so that opening
	// the staging file fails with ENOTDIR rather than ENOSPC. (A chmod
	// would be the obvious way to break it, but this also has to hold when
	// the test runs as root, which is how it runs in CI containers.)
	wip := filepath.Join(dir, "wip")
	if err := os.Remove(wip); err != nil {
		t.Fatalf("failed to remove the wip directory: %v", err)
	}
	if err := os.WriteFile(wip, nil, 0600); err != nil {
		t.Fatalf("failed to write over the wip directory: %v", err)
	}

	if _, err := c.Add("0123456789abcdef"); err == nil {
		t.Fatal("opening a staging file under a regular file succeeded")
	} else if IsNoSpace(err) {
		t.Fatalf("got an out-of-space error where none was expected: %v", err)
	}
	if got := r.snapshot().reclaims; got != 0 {
		t.Errorf("the cache asked for space %d times over a permissions failure; want 0", got)
	}
}

// TestCacheWithoutAnAccountantNeverBlocks is the default configuration: with
// accounting off there is nothing to ask for space, and a failing write must
// simply fail rather than wait for an answer that cannot come.
func TestCacheWithoutAnAccountantNeverBlocks(t *testing.T) {
	dir := t.TempDir()
	c, err := NewDirectoryCache(dir, DirectoryCacheConfig{SyncAdd: true, Direct: true})
	if err != nil {
		t.Fatalf("failed to make cache: %v", err)
	}
	dc := c.(*directoryCache)
	if got := dc.reclaim(); got != 0 {
		t.Errorf("reclaim returned %d with no accountant; want 0", got)
	}
	writeChunk(t, c, "0123456789abcdef", []byte(sampleData))
}
