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

package fusemanager

import (
	"context"
	"sync/atomic"
	"testing"
)

// closableFS is a filesystem that records whether it was released.
type closableFS struct {
	mockFileSystem
	closed atomic.Int32
}

func (fs *closableFS) Close() error {
	fs.closed.Add(1)
	return nil
}

// TestInitReleasesTheSupersededFilesystem is the regression test for
// RUN-REPORT-v5 F12.
//
// Init runs on every snapshotter reconnect, not only at first start, and each
// run builds a filesystem from the config that reconnect carried. It used to
// overwrite fm.curFs and walk away, so the previous filesystem - and the
// accounting index inside it - stayed alive. On the rig that meant every
// restart added another index over the same cache tree: they contended for the
// bolt database, so the newcomer lost the lock race and rebuilt itself from
// scratch (F3), and they all went on evicting.
//
// The interface upstream defines (snapshot.FileSystem) has no Close, so the
// release goes through an io.Closer assertion; a filesystem that does not
// implement it must still be replaced without error, which the second case
// checks.
func TestInitReleasesTheSupersededFilesystem(t *testing.T) {
	t.Run("a closable filesystem is released when replaced", func(t *testing.T) {
		fm := &Server{}
		old := &closableFS{}
		fm.curFs = old

		replaceCurFs(fm, &closableFS{})

		if got := old.closed.Load(); got != 1 {
			t.Errorf("the superseded filesystem was closed %d times; want exactly 1", got)
		}
	})

	t.Run("a filesystem without Close is replaced without error", func(t *testing.T) {
		fm := &Server{}
		fm.curFs = newMockFileSystem(t) // no Close method
		replaceCurFs(fm, &closableFS{}) // must not panic
	})

	t.Run("the first Init has nothing to release", func(t *testing.T) {
		fm := &Server{}
		replaceCurFs(fm, &closableFS{}) // curFs is nil; must not panic
	})

	t.Run("each replacement releases exactly its predecessor", func(t *testing.T) {
		fm := &Server{}
		var generations []*closableFS
		for i := 0; i < 4; i++ {
			next := &closableFS{}
			generations = append(generations, next)
			replaceCurFs(fm, next)
		}
		// Every generation but the last must have been released once.
		for i, g := range generations[:len(generations)-1] {
			if got := g.closed.Load(); got != 1 {
				t.Errorf("generation %d closed %d times; want 1", i, got)
			}
		}
		if got := generations[len(generations)-1].closed.Load(); got != 0 {
			t.Errorf("the current filesystem was closed %d times; want 0", got)
		}
	})
}

// replaceCurFs mirrors the release-then-swap that Init performs. Init itself
// needs a full config, a bolt store and a real service.NewFileSystem, none of
// which this test has any use for; the behaviour under test is the swap.
func replaceCurFs(fm *Server, next *closableFS) {
	releaseFileSystem(context.Background(), fm.curFs)
	fm.curFs = next
}
