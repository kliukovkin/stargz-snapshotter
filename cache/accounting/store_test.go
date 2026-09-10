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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// TestCheckDBFile is the canary for bolt's on-disk layout.
//
// checkDBFile reads bolt's meta pages by hand, so a change to that layout can
// break it in two directions. The rejection cases below are the direction that
// matters for safety - a file bolt would fault on must not reach bolt.Open.
// The acceptance cases are the direction that would otherwise fail silently:
// if bolt moved its magic, its page size, or its high water mark, checkDBFile
// would start rejecting databases bolt itself had just written, and every
// start would rebuild the index by scanning the whole cache tree while looking
// perfectly healthy.
func TestCheckDBFile(t *testing.T) {
	tests := []struct {
		name string
		// prepare returns the path checkDBFile is asked about.
		prepare func(t *testing.T, dir string) string
		wantErr bool
		// wantNotExist additionally requires the error to be
		// os.ErrNotExist, which openDB distinguishes from corruption.
		wantNotExist bool
	}{
		{
			name: "a database bolt just wrote",
			prepare: func(t *testing.T, dir string) string {
				return writeTestDB(t, dir, 1)
			},
		},
		{
			name: "a database spanning many pages",
			prepare: func(t *testing.T, dir string) string {
				// Enough entries that the high water mark is
				// well past the initial four pages, so the
				// bounds check is actually exercised.
				return writeTestDB(t, dir, 20000)
			},
		},
		{
			name: "a database that has been written to twice",
			prepare: func(t *testing.T, dir string) string {
				// Both meta pages are live and carry different
				// transaction ids; checkDBFile inspects both.
				path := writeTestDB(t, dir, 100)
				addToTestDB(t, path, 100)
				return path
			},
		},
		{
			name: "no database at all",
			prepare: func(t *testing.T, dir string) string {
				return filepath.Join(dir, "absent.db")
			},
			wantErr:      true,
			wantNotExist: true,
		},
		{
			name: "not a bolt database",
			prepare: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "junk.db")
				if err := os.WriteFile(path, make([]byte, 1<<16), 0600); err != nil {
					t.Fatal(err)
				}
				return path
			},
			wantErr: true,
		},
		{
			name: "shorter than a meta page",
			prepare: func(t *testing.T, dir string) string {
				path := filepath.Join(dir, "stub.db")
				if err := os.WriteFile(path, []byte("nope"), 0600); err != nil {
					t.Fatal(err)
				}
				return path
			},
			wantErr: true,
		},
		{
			name: "truncated mid-file",
			prepare: func(t *testing.T, dir string) string {
				// The shape a crash or a full volume leaves: the
				// meta page survives and still points past the
				// end of the file, which is what bolt faults on.
				path := writeTestDB(t, dir, 20000)
				fi, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Truncate(path, fi.Size()/3); err != nil {
					t.Fatal(err)
				}
				return path
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := tt.prepare(t, t.TempDir())
			err := checkDBFile(path)

			if tt.wantErr {
				if err == nil {
					t.Fatal("a file bolt cannot safely open was accepted")
				}
				if tt.wantNotExist && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("got %v; want it to report as a missing file", err)
				}
				return
			}

			if err != nil {
				t.Fatalf("a database bolt wrote was rejected: %v", err)
			}
			// The other half of the canary: whatever checkDBFile
			// accepts, bolt must actually be able to open.
			db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 3 * time.Second})
			if err != nil {
				t.Fatalf("checkDBFile accepted a database bolt then refused: %v", err)
			}
			db.Close()
		})
	}
}

// writeTestDB creates a bolt database holding n entries and closes it.
func writeTestDB(t *testing.T, dir string, n int) string {
	t.Helper()
	path := filepath.Join(dir, "test.db")
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("failed to create test database: %v", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucketChunks)
		if err != nil {
			return err
		}
		return putN(b, 0, n)
	}); err != nil {
		t.Fatalf("failed to fill test database: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("failed to close test database: %v", err)
	}
	return path
}

// addToTestDB reopens a database and commits a second transaction to it, so
// that both meta pages are in use.
func addToTestDB(t *testing.T, path string, n int) {
	t.Helper()
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("failed to reopen test database: %v", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		return putN(tx.Bucket(bucketChunks), n, 2*n)
	}); err != nil {
		t.Fatalf("failed to extend test database: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("failed to close test database: %v", err)
	}
}

func putN(b *bolt.Bucket, from, to int) error {
	for i := from; i < to; i++ {
		key := fmt.Sprintf("%s/dir/%02x/%064x", FSCacheDirname, i&0xff, i)
		if err := b.Put([]byte(key), encodeRecord(record{size: int64(i), at: int64(i), addedAt: int64(i), cacheType: CacheTypeFS})); err != nil {
			return err
		}
	}
	return nil
}
