/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package meta

import (
	"fmt"
	"io"
	"path"
	"runtime"
	"strings"
	"testing"
	"time"
)

func settleGoroutines() {
	runtime.GC()
	time.Sleep(300 * time.Millisecond)
	runtime.GC()
}

func testDumpMetaNoGoroutineLeakOnFailure(t *testing.T, setup func(t *testing.T) Meta, breakMeta func(t *testing.T, m Meta)) {
	t.Helper()
	m := setup(t)
	t.Cleanup(func() { _ = m.Shutdown() })
	breakMeta(t, m)

	settleGoroutines()
	base := runtime.NumGoroutine()

	const cycles = 50
	for i := 0; i < cycles; i++ {
		if err := m.DumpMeta(io.Discard, RootInode, 1, false, true, true); err == nil {
			t.Fatal("expected DumpMeta to fail")
		}
	}

	settleGoroutines()
	if leaked := runtime.NumGoroutine() - base; leaked > cycles/10 {
		t.Fatalf("leaked %d goroutines after %d failed DumpMeta calls", leaked, cycles)
	}
}

func TestSQLDumpMetaNoGoroutineLeakOnFailure(t *testing.T) {
	testDumpMetaNoGoroutineLeakOnFailure(t,
		func(t *testing.T) Meta {
			t.Helper()
			metaClient, err := newSQLMeta("sqlite3", path.Join(t.TempDir(), "dump-leak.db"), testConfig())
			if err != nil {
				t.Fatalf("create meta: %s", err)
			}
			if err := metaClient.Reset(); err != nil {
				t.Fatalf("reset meta: %s", err)
			}
			if err := metaClient.Init(testFormat(), true); err != nil {
				t.Fatalf("init meta: %s", err)
			}
			return metaClient
		},
		func(t *testing.T, m Meta) {
			t.Helper()
			dm := m.(*dbMeta)
			if _, err := dm.db.Exec("DROP TABLE " + dm.tablePrefix + "node"); err != nil {
				t.Fatalf("drop node table: %s", err)
			}
		},
	)
}

type failFastDumpScan struct {
	tkvClient
}

func (c *failFastDumpScan) scan(prefix []byte, handler func(key, value []byte) bool) error {
	// DumpMeta scans deleted files with a non-nil prefix before creating progress,
	// then fast dump scans the whole keyspace with prefix=nil after progress is ready.
	if prefix != nil {
		return c.tkvClient.scan(prefix, handler)
	}
	return io.ErrClosedPipe
}

func TestMemKVDumpMetaNoGoroutineLeakOnFailure(t *testing.T) {
	testDumpMetaNoGoroutineLeakOnFailure(t,
		func(t *testing.T) Meta {
			t.Helper()
			m, err := newKVMeta("memkv", "jfs-dump-leak", testConfig())
			if err != nil {
				t.Fatalf("create meta: %s", err)
			}
			if err := m.Reset(); err != nil {
				t.Fatalf("reset meta: %s", err)
			}
			if err := m.Init(testFormat(), true); err != nil {
				t.Fatalf("init meta: %s", err)
			}
			return m
		},
		func(t *testing.T, m Meta) {
			t.Helper()
			km := m.(*kvMeta)
			km.client = &failFastDumpScan{tkvClient: km.client}
		},
	)
}

// A JSON dump carries the same hazard the binary one does: a slice ID has the
// writer's domain above the lane, so rebuilding nextChunk from whole IDs
// hands the next writer a raw ID past its 42-bit lane and every NewSlice
// fails with ENOSPC. Over FUSE passthrough close(2) has already returned 0,
// so the write is lost silently.
//
// `juicefs load` (JSON) rebuilt the counter from whole IDs long after the
// binary path was fixed. flyteplugins-union only uses --binary, but dump/load
// are user-facing commands and the failure mode is silent data loss, so the
// two paths should not disagree.
func TestLoadEntriesNextChunkIgnoresSliceDomain(t *testing.T) {
	const lane = uint64(1) << sliceDomainShift
	tagged := func(domain, raw uint64) uint64 { return domain<<sliceDomainShift | raw }
	cases := []struct {
		name    string
		counter int64  // the dump's own nextChunk
		slice   uint64 // the one slice in the dump
		want    int64
	}{
		{"clone keeps its dumped counter", 1<<40 + 4097, tagged(1, 2), 1<<40 + 4097},
		{"raw part of a tagged slice raises the counter", 3, tagged(17, 57350), 57351},
		{"untagged slice", 10, 30, 31},
		{"legacy counter past the lane is kept", int64(lane) + 8192, lane + 5, int64(lane) + 8192},
		{"legacy slice allocated after the counter was dumped", int64(lane) + 8192, lane + 8192, int64(lane) + 8193},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dump := fmt.Sprintf(`{
  "Setting": {"Name": "test", "BlockSize": 4096},
  "Counters": {"usedSpace": 0, "usedInodes": 0, "nextInode": 3, "nextChunk": %d, "nextSession": 1, "nextTrash": 0},
  "FSTree": {
    "attr": {"inode": 1, "type": "directory", "mode": 511, "nlink": 2},
    "entries": {
      "f": {
        "attr": {"inode": 2, "type": "regular", "mode": 420, "nlink": 1, "length": 4096},
        "chunks": [{"index": 0, "slices": [{"id": %d, "size": 4096, "len": 4096}]}]
      }
    }
  }
}`, c.counter, c.slice)
			_, counters, _, _, err := loadEntries(strings.NewReader(dump), func(*DumpedEntry) {}, nil)
			if err != nil {
				t.Fatalf("loadEntries: %v", err)
			}
			if counters.NextChunk != c.want {
				t.Fatalf("nextChunk = %d, want %d (dumped %d, slice %d)",
					counters.NextChunk, c.want, c.counter, c.slice)
			}
		})
	}
}
