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
	"encoding/binary"
	"fmt"
	"os"
	"time"

	"github.com/luxfi/zapdb"
	"go.etcd.io/bbolt"
)

const bboltMagic uint32 = 0xED0CDAED

// MigrateStats summarizes a bbolt -> ZapDB migration run.
type MigrateStats struct {
	Buckets  uint64
	Keys     uint64
	Bytes    uint64
	Duration time.Duration
}

// IsBoltFile reports whether path is an existing regular file bearing the
// bbolt meta page magic (0xED0CDAED).
func IsBoltFile(path string) bool {
	info, err := os.Stat(path)
	if err != nil || info.IsDir() || info.Size() < 24 {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()

	// bbolt meta page 0 header is 16 bytes followed by uint32 magic.
	var header [24]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return false
	}
	return binary.LittleEndian.Uint32(header[16:20]) == bboltMagic
}

// MigrateBoltToZap performs a one-shot, read-only migration of an existing
// bbolt database file at boltPath into a fresh native ZapDB directory at zapDir.
func MigrateBoltToZap(boltPath, zapDir string, opts ...ZapOption) (*MigrateStats, error) {
	boltOpts := *bbolt.DefaultOptions
	boltOpts.ReadOnly = true
	boltOpts.Timeout = 5 * time.Second

	src, err := bbolt.Open(boltPath, 0400, &boltOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to open source bbolt db [%s]: %w", boltPath, err)
	}
	defer func() { _ = src.Close() }()

	return MigrateBoltDbToZap(src, zapDir, opts...)
}

// MigrateBoltDbToZap copies the entire bucket hierarchy and all key-value pairs
// from an open *bbolt.DB into a native ZapDB directory at zapDir using a
// streaming ZapDB WriteBatch.
func MigrateBoltDbToZap(src *bbolt.DB, zapDir string, opts ...ZapOption) (*MigrateStats, error) {
	start := time.Now()
	if err := os.MkdirAll(zapDir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create zapdb directory [%s]: %w", zapDir, err)
	}

	zopt := zapdb.DefaultOptions(zapDir).WithLogger(nil)
	for _, fn := range opts {
		if fn != nil {
			fn(&zopt)
		}
	}

	dst, err := zapdb.Open(zopt)
	if err != nil {
		return nil, fmt.Errorf("failed to open destination zapdb [%s]: %w", zapDir, err)
	}
	defer func() { _ = dst.Close() }()

	wb := dst.NewWriteBatch()
	defer wb.Cancel()

	stats := &MigrateStats{}
	var nextBucketID uint64 = 1

	var copyBucket func(parentID uint64, name []byte, b *bbolt.Bucket) error
	copyBucket = func(parentID uint64, name []byte, b *bbolt.Bucket) error {
		bid := nextBucketID
		nextBucketID++
		stats.Buckets++

		if err := wb.Set(makeDataKey(parentID, name), encodeBucketRef(bid)); err != nil {
			return err
		}

		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if v == nil {
				child := b.Bucket(k)
				if child != nil {
					if err := copyBucket(bid, k, child); err != nil {
						return err
					}
					continue
				}
			}
			stats.Keys++
			stats.Bytes += uint64(len(k) + len(v))
			if err := wb.Set(makeDataKey(bid, k), encodeValue(v)); err != nil {
				return err
			}
		}
		return nil
	}

	err = src.View(func(tx *bbolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
			return copyBucket(0, name, b)
		})
	})
	if err != nil {
		return nil, fmt.Errorf("failed during bbolt->zapdb migration: %w", err)
	}

	var encodedNext [8]byte
	binary.BigEndian.PutUint64(encodedNext[:], nextBucketID)
	if err := wb.Set(zapKeyNextBucketID, encodedNext[:]); err != nil {
		return nil, err
	}

	if err := wb.Flush(); err != nil {
		return nil, fmt.Errorf("failed to flush zapdb write batch: %w", err)
	}
	if err := dst.Sync(); err != nil {
		return nil, fmt.Errorf("failed to sync zapdb: %w", err)
	}

	stats.Duration = time.Since(start)
	return stats, nil
}

// OpenZapOrMigrate opens a native ZapDB database at path. If path is an
// existing legacy bbolt file, it performs a one-shot migration into a staging
// ZapDB directory, preserves the original file at "<path>.bolt.bak", and
// atomically swaps the migrated ZapDB directory into place before opening.
func OpenZapOrMigrate(path string, rootBucket string, opts ...ZapOption) (*ZapDb, error) {
	if IsBoltFile(path) {
		stageDir := path + ".zap.migrating"
		_ = os.RemoveAll(stageDir)
		if _, err := MigrateBoltToZap(path, stageDir, opts...); err != nil {
			_ = os.RemoveAll(stageDir)
			return nil, fmt.Errorf("failed to migrate legacy bbolt db [%s] to zapdb: %w", path, err)
		}
		backupPath := path + ".bolt.bak"
		_ = os.Remove(backupPath)
		if err := os.Rename(path, backupPath); err != nil {
			_ = os.RemoveAll(stageDir)
			return nil, fmt.Errorf("failed to back up legacy bbolt db [%s] to [%s]: %w", path, backupPath, err)
		}
		if err := os.Rename(stageDir, path); err != nil {
			// Best-effort restore of original file if swap fails.
			_ = os.Rename(backupPath, path)
			return nil, fmt.Errorf("failed to swap migrated zapdb [%s] into [%s]: %w", stageDir, path, err)
		}
	}
	return OpenZap(path, rootBucket, opts...)
}
