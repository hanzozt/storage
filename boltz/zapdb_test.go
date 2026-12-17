/*
	Copyright NetFoundry, Inc.

	Licensed under the Apache License, Version 2.0 (the "License");
	you may not use this file except in compliance with the License.
	You may obtain a copy of the License at

	https://www.apache.org/licenses/LICENSE-2.0

	Unless required by applicable law or agreed to in writing, software
	distributed under the License is distributed on an "AS IS" BASIS,
	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
	See the License for the specific language governing permissions and
	limitations under the License.
*/

package boltz

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestZapCrud(t *testing.T) {
	test := &crudTest{}
	test.useZap = true
	test.Assertions = require.New(t)
	test.init(false)
	defer test.cleanup()

	t.Run("unique indexes", test.testUniqueIndex)
	t.Run("set indexes", test.testSetIndex)
	t.Run("fk indexes", test.testFkIndex)
	t.Run("link collections", test.testLinkCollection)
	t.Run("composite symbol", test.testCompositeSymbol)
}

func TestZapQuery(t *testing.T) {
	boltTestContext := &boltTest{
		referenceTime: time.Now(),
	}
	boltTestContext.useZap = true
	boltTestContext.switchTestContext(t)
	boltTestContext.init()
	defer boltTestContext.cleanup()

	boltTestContext.createTestSchema()
	boltTestContext.setupScanEntity()

	tests := &boltQueryTests{boltTest: boltTestContext}

	t.Run("first name", tests.testFirstName)
	t.Run("numbers in", tests.testNumbers)
	t.Run("place name equals", tests.testPlaceName)
	t.Run("place name in", tests.testPlaceNamesIn)
	t.Run("place ids in", tests.testPlaceIdsIn)
	t.Run("business equals", tests.testBusinessEquals)
	t.Run("sorting/paging", tests.testSortPage)
	t.Run("map queries", tests.testMapQueries)
	t.Run("sub queries", tests.testSubQueries)
	t.Run("iterate ids", tests.testIterateIds)
	t.Run("iterate ids paging", tests.testIterateIdsPaging)
	t.Run("iterate seek ids", tests.testIterateIdsScan)
	t.Run("test read isolation", tests.testReadIsolation)
}

func TestZapBucketSemantics(t *testing.T) {
	req := require.New(t)
	db, err := OpenZapInMemory("root")
	req.NoError(err)
	defer func() { _ = db.Close() }()

	// Write hierarchical buckets, binary keys (0x00 / 0xFF), empty values.
	err = db.Update(nil, func(ctx MutateContext) error {
		tx := ctx.Tx()
		req.True(tx.Writable())

		root, err := tx.CreateBucket([]byte("root"))
		req.NoError(err)
		_, err = tx.CreateBucket([]byte("root"))
		req.True(errors.Is(err, ErrBucketExists))

		_, err = root.CreateBucket(nil)
		req.True(errors.Is(err, ErrBucketNameRequired))

		req.True(errors.Is(root.Put(nil, []byte("v")), ErrKeyRequired))

		// Binary keys with null and 0xFF bytes.
		k0 := []byte{0x00, 0x00}
		k1 := []byte{0x00, 0xFF}
		k2 := []byte{0xFF, 0x00}
		req.NoError(root.Put(k0, nil))
		req.NoError(root.Put(k1, []byte{}))
		req.NoError(root.Put(k2, []byte{0xDE, 0xAD, 0xBE, 0xEF}))

		// Nested sub-bucket alongside keys.
		sub, err := root.CreateBucket([]byte("child"))
		req.NoError(err)
		grand, err := sub.CreateBucket([]byte("grand"))
		req.NoError(err)
		req.NoError(grand.Put([]byte("deep"), []byte("value")))

		// Incompatible value checks (bbolt parity).
		req.True(errors.Is(root.Put([]byte("child"), []byte("x")), ErrIncompatibleValue))
		req.True(errors.Is(root.Delete([]byte("child")), ErrIncompatibleValue))
		_, err = root.CreateBucket([]byte{0x00, 0x00})
		req.True(errors.Is(err, ErrIncompatibleValue))
		req.True(errors.Is(root.DeleteBucket([]byte{0x00, 0x00}), ErrIncompatibleValue))
		req.True(errors.Is(root.DeleteBucket([]byte("missing")), ErrBucketNotFound))

		return nil
	})
	req.NoError(err)

	// Verify read-only view parity and ordering.
	err = db.View(func(tx Tx) error {
		req.False(tx.Writable())
		root := tx.Bucket([]byte("root"))
		req.NotNil(root)

		// Read-only writes fail with ErrTxNotWritable.
		req.True(errors.Is(root.Put([]byte("ro"), []byte("1")), ErrTxNotWritable))
		_, err := root.CreateBucket([]byte("ro-b"))
		req.True(errors.Is(err, ErrTxNotWritable))

		// Empty value returns non-nil empty slice; sub-bucket returns nil on Get.
		v0 := root.Get([]byte{0x00, 0x00})
		req.NotNil(v0)
		req.Len(v0, 0)
		v1 := root.Get([]byte{0x00, 0xFF})
		req.NotNil(v1)
		req.Len(v1, 0)
		req.Equal([]byte{0xDE, 0xAD, 0xBE, 0xEF}, root.Get([]byte{0xFF, 0x00}))
		req.Nil(root.Get([]byte("child")))
		req.Nil(root.Get([]byte("nonexistent")))

		// Cursor sees exact lexicographical order: 0x0000, 0x00FF, "child"(nil), 0xFF00.
		var keys [][]byte
		var nilVals []bool
		c := root.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			keys = append(keys, append([]byte(nil), k...))
			nilVals = append(nilVals, v == nil)
		}
		req.Equal([][]byte{{0x00, 0x00}, {0x00, 0xFF}, []byte("child"), {0xFF, 0x00}}, keys)
		req.Equal([]bool{false, false, true, false}, nilVals)

		// ForEachBucket visits only sub-buckets.
		var buckets []string
		req.NoError(root.ForEachBucket(func(k []byte) error {
			buckets = append(buckets, string(k))
			return nil
		}))
		req.Equal([]string{"child"}, buckets)

		// Deep nested read.
		grand := root.Bucket([]byte("child")).Bucket([]byte("grand"))
		req.NotNil(grand)
		req.Equal([]byte("value"), grand.Get([]byte("deep")))
		return nil
	})
	req.NoError(err)

	// Verify rollback does not persist partial writes.
	sentinel := errors.New("rollback me")
	err = db.Update(nil, func(ctx MutateContext) error {
		root := ctx.Tx().Bucket([]byte("root"))
		sub, err := root.CreateBucket([]byte("ephemeral"))
		req.NoError(err)
		req.NoError(sub.Put([]byte("k"), []byte("v")))
		return sentinel
	})
	req.True(errors.Is(err, sentinel))

	req.NoError(db.View(func(tx Tx) error {
		req.Nil(tx.Bucket([]byte("root")).Bucket([]byte("ephemeral")))
		return nil
	}))

	// Verify recursive DeleteBucket removes descendants.
	req.NoError(db.Update(nil, func(ctx MutateContext) error {
		return ctx.Tx().Bucket([]byte("root")).DeleteBucket([]byte("child"))
	}))
	req.NoError(db.View(func(tx Tx) error {
		req.Nil(tx.Bucket([]byte("root")).Bucket([]byte("child")))
		return nil
	}))
}

func TestZapCursorBidirectionalAndDelete(t *testing.T) {
	req := require.New(t)
	db, err := OpenZapInMemory("root")
	req.NoError(err)
	defer func() { _ = db.Close() }()

	// Test cursor delete on uncommitted writes (fixes bbolt's TestCursorDeleteBuggy).
	req.NoError(db.Update(nil, func(ctx MutateContext) error {
		b, err := ctx.Tx().CreateBucket([]byte("items"))
		req.NoError(err)
		for _, k := range []string{"b", "d", "f", "h"} {
			req.NoError(b.Put([]byte(k), []byte("v-"+k)))
		}

		// ReverseBoltCursor.Seek edge cases: exact, in-between, past-end, before-first.
		rc := NewReverseBoltCursor(b.Cursor())
		rc.Seek([]byte("z")) // overshoot -> should land on "h"
		req.True(rc.IsValid())
		req.Equal([]byte("h"), rc.Current())

		rc.Seek([]byte("e")) // between d and f -> should land on "d"
		req.True(rc.IsValid())
		req.Equal([]byte("d"), rc.Current())

		rc.Seek([]byte("d")) // exact match -> "d"
		req.True(rc.IsValid())
		req.Equal([]byte("d"), rc.Current())
		rc.Next() // reverse next -> "b"
		req.True(rc.IsValid())
		req.Equal([]byte("b"), rc.Current())
		rc.Next() // before start -> invalid
		req.False(rc.IsValid())

		rc.Seek([]byte("a")) // before first -> invalid
		req.False(rc.IsValid())

		// Delete all entries via cursor in uncommitted tx without skipping any.
		c := b.Cursor()
		var deleted []string
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			deleted = append(deleted, string(k))
			req.NoError(c.Delete())
		}
		req.Equal([]string{"b", "d", "f", "h"}, deleted)

		k, _ := b.Cursor().First()
		req.Nil(k)
		return nil
	}))
}

func TestZapConcurrentMVCC(t *testing.T) {
	req := require.New(t)
	db, err := OpenZapInMemory("root")
	req.NoError(err)
	defer func() { _ = db.Close() }()

	var completeCalls atomic.Int64
	db.AddTxCompleteListener(func(ctx MutateContext) {
		completeCalls.Add(1)
	})

	req.NoError(db.Update(nil, func(ctx MutateContext) error {
		b, err := ctx.Tx().CreateBucket([]byte("kv"))
		if err != nil {
			return err
		}
		return b.Put([]byte("init"), []byte("0"))
	}))

	const writers = 4
	const readers = 8
	const opsPerWorker = 40

	var wg sync.WaitGroup
	var maxObservedOpenTx atomic.Int64

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				err := db.Update(nil, func(ctx MutateContext) error {
					b := ctx.Tx().Bucket([]byte("kv"))
					k := []byte(fmt.Sprintf("w%d-%03d", id, i))
					return b.Put(k, []byte("ok"))
				})
				req.NoError(err)
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				err := db.View(func(tx Tx) error {
					if n := int64(tx.Stats().OpenTxN); n > maxObservedOpenTx.Load() {
						maxObservedOpenTx.Store(n)
					}
					b := tx.Bucket([]byte("kv"))
					c := b.Cursor()
					count := 0
					for k, _ := c.First(); k != nil; k, _ = c.Next() {
						count++
					}
					req.GreaterOrEqual(count, 1)
					return nil
				})
				req.NoError(err)
			}
		}()
	}

	wg.Wait()
	req.Equal(int64(1+writers*opsPerWorker), completeCalls.Load())
	req.GreaterOrEqual(maxObservedOpenTx.Load(), int64(1))
	req.Equal(0, db.Stats().OpenTxN)
}

func TestZapSnapshotAndRestore(t *testing.T) {
	req := require.New(t)
	tmpRoot := t.TempDir()
	dbDir := filepath.Join(tmpRoot, "primary")

	db, err := OpenZap(dbDir, "root")
	req.NoError(err)
	defer func() { _ = db.Close() }()

	// Populate initial data and timeline ID.
	req.NoError(db.Update(nil, func(ctx MutateContext) error {
		b := GetOrCreatePath(ctx.Tx(), "root", "entities")
		b.SetString("k1", "v1", nil)
		b.SetString("k2", "v2", nil)
		return b.GetError()
	}))

	tl1, err := db.GetTimelineId(TimelineModeInitIfEmpty, func() (string, error) {
		return "timeline-1", nil
	})
	req.NoError(err)
	req.Equal("timeline-1", tl1)

	// File-based Snapshot + MarkAsSnapshot + GetSnapshotId.
	snapDir := filepath.Join(tmpRoot, "snap-__DATE__-__TIME__")
	actualSnapDir, snapID, err := db.Snapshot(snapDir)
	req.NoError(err)
	req.NotEmpty(snapID)

	snapDb, err := OpenZap(actualSnapDir, "root")
	req.NoError(err)
	gotSnapID, err := snapDb.GetSnapshotId()
	req.NoError(err)
	req.NotNil(gotSnapID)
	req.Equal(snapID, *gotSnapID)

	// Snapshot should force timeline reset on next GetTimelineId.
	tl2, err := snapDb.GetTimelineId(TimelineModeDefault, func() (string, error) {
		return "timeline-2", nil
	})
	req.NoError(err)
	req.Equal("timeline-2", tl2)
	req.NoError(snapDb.Close())

	// StreamToWriter -> mutate primary -> RestoreFromReader -> verify original state restored.
	var buf bytes.Buffer
	req.NoError(db.StreamToWriter(&buf))
	req.Greater(buf.Len(), 0)

	req.NoError(db.Update(nil, func(ctx MutateContext) error {
		b := Path(ctx.Tx(), "root", "entities")
		b.SetString("k1", "mutated", nil)
		b.SetString("k3", "extra", nil)
		return b.GetError()
	}))

	restored := make(chan struct{}, 1)
	db.AddRestoreListener(func() {
		restored <- struct{}{}
	})

	db.RestoreSnapshot(buf.Bytes())

	select {
	case <-restored:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for restore listener")
	}

	req.NoError(db.View(func(tx Tx) error {
		b := Path(tx, "root", "entities")
		req.NotNil(b)
		req.Equal("v1", *b.GetString("k1"))
		req.Equal("v2", *b.GetString("k2"))
		req.Nil(b.GetString("k3"))
		return nil
	}))
}

func TestMigrateBoltToZap(t *testing.T) {
	req := require.New(t)

	// 1. Populate a complex bbolt DB using boltTest schema (people, places, indexes, links) + binary keys.
	boltCtx := &boltTest{
		referenceTime: time.Now(),
	}
	boltCtx.switchTestContext(t)
	boltCtx.init()
	boltPath := boltCtx.dbFile.Name()

	boltCtx.createTestSchema()
	boltCtx.setupScanEntity()
	req.NoError(boltCtx.db.Update(func(tx Tx) error {
		b, err := tx.CreateBucket([]byte("binary-test"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte{0x00, 0x01}, nil); err != nil {
			return err
		}
		return b.Put([]byte{0xFF, 0x00}, []byte("bin-val"))
	}))

	// Collect baseline query results from bbolt.
	boltAliceIDs, boltAliceCount := boltCtx.query(`firstName = "Alice"`)
	boltSortIDs, boltSortCount := boltCtx.query(`personAge > 20 sort by lastName desc, firstName asc limit 15`)
	req.Greater(boltAliceCount, int64(0))
	req.Greater(boltSortCount, int64(0))

	// Close bbolt DB before read-only migration.
	req.NoError(boltCtx.db.Close())
	boltCtx.db = nil
	defer func() { _ = os.Remove(boltPath) }()

	// 2. Verify IsBoltFile detection.
	req.True(IsBoltFile(boltPath))
	zapDir := filepath.Join(t.TempDir(), "migrated-zap")
	req.False(IsBoltFile(zapDir))

	// 3. Migrate bbolt -> ZapDB.
	stats, err := MigrateBoltToZap(boltPath, zapDir)
	req.NoError(err)
	req.Greater(stats.Buckets, uint64(0))
	req.Greater(stats.Keys, uint64(0))
	req.False(IsBoltFile(zapDir))

	// 4. Open migrated ZapDB and run identical queries + binary checks!
	zdb, err := OpenZap(zapDir, "root")
	req.NoError(err)
	defer func() { _ = zdb.Close() }()

	boltCtx.db = &testDbHandle{inner: zdb}
	zapAliceIDs, zapAliceCount := boltCtx.query(`firstName = "Alice"`)
	zapSortIDs, zapSortCount := boltCtx.query(`personAge > 20 sort by lastName desc, firstName asc limit 15`)

	req.Equal(boltAliceCount, zapAliceCount)
	req.Equal(boltAliceIDs, zapAliceIDs)
	req.Equal(boltSortCount, zapSortCount)
	req.Equal(boltSortIDs, zapSortIDs)

	req.NoError(zdb.View(func(tx Tx) error {
		b := tx.Bucket([]byte("binary-test"))
		req.NotNil(b)
		v0 := b.Get([]byte{0x00, 0x01})
		req.NotNil(v0)
		req.Len(v0, 0)
		req.Equal([]byte("bin-val"), b.Get([]byte{0xFF, 0x00}))
		return nil
	}))

	// 5. Verify OpenZapOrMigrate handles in-place migration + 0-byte temp file placeholders.
	inPlacePath := filepath.Join(t.TempDir(), "inplace.db")
	origDb, err := Open(inPlacePath, "root")
	req.NoError(err)
	req.NoError(origDb.Update(nil, func(ctx MutateContext) error {
		b := GetOrCreatePath(ctx.Tx(), "root", "kv")
		b.SetString("hello", "zapdb", nil)
		return b.GetError()
	}))
	req.NoError(origDb.Close())
	req.True(IsBoltFile(inPlacePath))

	migratedDb, err := OpenZapOrMigrate(inPlacePath, "root")
	req.NoError(err)
	defer func() { _ = migratedDb.Close() }()
	req.False(IsBoltFile(inPlacePath))
	req.True(IsBoltFile(inPlacePath + ".bolt.bak"))
	req.NoError(migratedDb.View(func(tx Tx) error {
		b := Path(tx, "root", "kv")
		req.NotNil(b)
		req.Equal("zapdb", *b.GetString("hello"))
		return nil
	}))

	placeholder, err := os.CreateTemp(t.TempDir(), "placeholder-*")
	req.NoError(err)
	req.NoError(placeholder.Close())
	phDb, err := OpenZapOrMigrate(placeholder.Name(), "root")
	req.NoError(err)
	req.NoError(phDb.Close())
}

func BenchmarkStorageBackends(b *testing.B) {
	backends := []struct {
		name string
		open func(tb testing.TB) (Db, func())
	}{
		{
			name: "bbolt",
			open: func(tb testing.TB) (Db, func()) {
				f := filepath.Join(tb.TempDir(), "bench.bolt")
				db, err := Open(f, "root")
				require.NoError(tb, err)
				return db, func() { _ = db.Close() }
			},
		},
		{
			name: "zapdb",
			open: func(tb testing.TB) (Db, func()) {
				d := filepath.Join(tb.TempDir(), "bench.zap")
				db, err := OpenZap(d, "root")
				require.NoError(tb, err)
				return db, func() { _ = db.Close() }
			},
		},
		{
			name: "zapdb-sync",
			open: func(tb testing.TB) (Db, func()) {
				d := filepath.Join(tb.TempDir(), "bench-sync.zap")
				db, err := OpenZap(d, "root", WithZapSyncWrites(true))
				require.NoError(tb, err)
				return db, func() { _ = db.Close() }
			},
		},
	}

	val := bytes.Repeat([]byte("z"), 256)

	for _, be := range backends {
		b.Run(be.name+"/WriteTx", func(b *testing.B) {
			db, cleanup := be.open(b)
			defer cleanup()
			require.NoError(b, db.Update(nil, func(ctx MutateContext) error {
				_, err := ctx.Tx().CreateBucketIfNotExists([]byte("bench"))
				return err
			}))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				k := []byte(fmt.Sprintf("key-%08d", i))
				if err := db.Update(nil, func(ctx MutateContext) error {
					return ctx.Tx().Bucket([]byte("bench")).Put(k, val)
				}); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(be.name+"/BatchWrite100", func(b *testing.B) {
			db, cleanup := be.open(b)
			defer cleanup()
			require.NoError(b, db.Update(nil, func(ctx MutateContext) error {
				_, err := ctx.Tx().CreateBucketIfNotExists([]byte("bench"))
				return err
			}))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				base := i * 100
				if err := db.Update(nil, func(ctx MutateContext) error {
					bkt := ctx.Tx().Bucket([]byte("bench"))
					for j := 0; j < 100; j++ {
						k := []byte(fmt.Sprintf("key-%08d", base+j))
						if err := bkt.Put(k, val); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(be.name+"/PointRead", func(b *testing.B) {
			db, cleanup := be.open(b)
			defer cleanup()
			const nKeys = 2000
			require.NoError(b, db.Update(nil, func(ctx MutateContext) error {
				bkt, err := ctx.Tx().CreateBucketIfNotExists([]byte("bench"))
				if err != nil {
					return err
				}
				for i := 0; i < nKeys; i++ {
					if err := bkt.Put([]byte(fmt.Sprintf("key-%08d", i)), val); err != nil {
						return err
					}
				}
				return nil
			}))
			keys := make([][]byte, nKeys)
			for i := 0; i < nKeys; i++ {
				keys[i] = []byte(fmt.Sprintf("key-%08d", i))
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					k := keys[i%nKeys]
					i++
					if err := db.View(func(tx Tx) error {
						if got := tx.Bucket([]byte("bench")).Get(k); len(got) != len(val) {
							return fmt.Errorf("unexpected len %d", len(got))
						}
						return nil
					}); err != nil {
						b.Fatal(err)
					}
				}
			})
		})

		b.Run(be.name+"/PrefixScan500", func(b *testing.B) {
			db, cleanup := be.open(b)
			defer cleanup()
			require.NoError(b, db.Update(nil, func(ctx MutateContext) error {
				bkt, err := ctx.Tx().CreateBucketIfNotExists([]byte("bench"))
				if err != nil {
					return err
				}
				for i := 0; i < 500; i++ {
					if err := bkt.Put([]byte(fmt.Sprintf("key-%08d", i)), val); err != nil {
						return err
					}
				}
				return nil
			}))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := db.View(func(tx Tx) error {
					c := tx.Bucket([]byte("bench")).Cursor()
					count := 0
					for k, _ := c.First(); k != nil; k, _ = c.Next() {
						count++
					}
					if count != 500 {
						return fmt.Errorf("expected 500, got %d", count)
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
