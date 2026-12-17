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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hanzozt/foundation/v2/concurrenz"
	"github.com/hanzozt/storage/kv"
	"github.com/luxfi/zapdb"
	"github.com/michaelquigley/pfxlog"
)

const (
	zapPrefixMeta byte = 0x00
	zapPrefixData byte = 0x01
	zapPrefixMax  byte = 0x02

	zapTagValue  byte = 0x00
	zapTagBucket byte = 0x01

	zapDataPrefixLen = 9 // 1 byte prefix + 8 byte big-endian bucket ID
)

var (
	zapKeyNextBucketID = []byte{zapPrefixMeta, 'b'}
	zapKeyNextTxID     = []byte{zapPrefixMeta, 't'}
)

// ZapOption customizes ZapDB initialization options.
type ZapOption func(*zapdb.Options)

// WithZapSyncWrites configures synchronous fsync on every ZapDB commit.
func WithZapSyncWrites(sync bool) ZapOption {
	return func(o *zapdb.Options) {
		o.SyncWrites = sync
	}
}

// WithZapInMemory runs ZapDB purely in memory without touching disk.
func WithZapInMemory(inMemory bool) ZapOption {
	return func(o *zapdb.Options) {
		o.InMemory = inMemory
		if inMemory {
			o.Dir = ""
			o.ValueDir = ""
		}
	}
}

// WithZapOptions applies arbitrary ZapDB options.
func WithZapOptions(fn func(*zapdb.Options)) ZapOption {
	return fn
}

func makeBucketPrefix(bucketID uint64) []byte {
	p := make([]byte, zapDataPrefixLen)
	p[0] = zapPrefixData
	binary.BigEndian.PutUint64(p[1:9], bucketID)
	return p
}

func makeNextBucketPrefix(bucketID uint64) []byte {
	if bucketID == math.MaxUint64 {
		return []byte{zapPrefixMax}
	}
	return makeBucketPrefix(bucketID + 1)
}

func makeDataKey(bucketID uint64, rawKey []byte) []byte {
	k := make([]byte, zapDataPrefixLen+len(rawKey))
	k[0] = zapPrefixData
	binary.BigEndian.PutUint64(k[1:9], bucketID)
	copy(k[zapDataPrefixLen:], rawKey)
	return k
}

func encodeValue(val []byte) []byte {
	out := make([]byte, 1+len(val))
	out[0] = zapTagValue
	copy(out[1:], val)
	return out
}

func encodeBucketRef(bucketID uint64) []byte {
	out := make([]byte, 9)
	out[0] = zapTagBucket
	binary.BigEndian.PutUint64(out[1:9], bucketID)
	return out
}

// ZapDb implements Db backed natively by github.com/luxfi/zapdb.
// Hierarchical buckets map to fixed-width 8-byte bucket ID prefixes
// ([0x01][bucketID:8][key]), preserving exact lexicographical key order,
// arbitrary binary keys, O(1) direct-child prefix scans, and lock-free MVCC
// snapshot reads alongside serialized atomic writes.
type ZapDb struct {
	rootBucket          string
	path                string
	opts                []ZapOption
	reloadLock          sync.RWMutex
	writeMu             sync.Mutex
	db                  *zapdb.DB
	openTxN             atomic.Int64
	restoreListeners    concurrenz.CopyOnWriteSlice[func()]
	txCompleteListeners concurrenz.CopyOnWriteSlice[func(ctx MutateContext)]
	contextDecorator    func(ctx MutateContext)
}

// OpenZap opens (or creates) a native ZapDB-backed boltz database at dirPath.
func OpenZap(dirPath string, rootBucket string, opts ...ZapOption) (*ZapDb, error) {
	result := &ZapDb{
		rootBucket: rootBucket,
		path:       dirPath,
		opts:       opts,
	}
	if err := result.Open(dirPath); err != nil {
		return nil, err
	}
	return result, nil
}

// OpenZapInMemory opens an ephemeral in-memory native ZapDB database.
func OpenZapInMemory(rootBucket string, opts ...ZapOption) (*ZapDb, error) {
	allOpts := append([]ZapOption{WithZapInMemory(true)}, opts...)
	return OpenZap("", rootBucket, allOpts...)
}

func (self *ZapDb) buildOptions(path string) zapdb.Options {
	opt := zapdb.DefaultOptions(path).WithLogger(nil)
	for _, fn := range self.opts {
		if fn != nil {
			fn(&opt)
		}
	}
	return opt
}

func (self *ZapDb) Open(path string) error {
	opt := self.buildOptions(path)
	if !opt.InMemory && path != "" {
		// Replace an empty 0-byte placeholder file (e.g. from os.CreateTemp in tests)
		// with the ZapDB directory.
		if info, statErr := os.Stat(path); statErr == nil && !info.IsDir() && info.Size() == 0 {
			if rmErr := os.Remove(path); rmErr != nil {
				return fmt.Errorf("unable to remove empty placeholder file [%s] (%w)", path, rmErr)
			}
		}
		if err := os.MkdirAll(path, 0700); err != nil {
			return fmt.Errorf("unable to create zapdb directory [%s] (%w)", path, err)
		}
	}
	db, err := zapdb.Open(opt)
	if err != nil {
		return fmt.Errorf("unable to open zapdb database [%s] (%w)", path, err)
	}
	self.path = path
	self.db = db
	return nil
}

// RawDB exposes the underlying *zapdb.DB handle for maintenance operations such
// as RunValueLogGC or direct backup streaming.
func (self *ZapDb) RawDB() *zapdb.DB {
	self.reloadLock.RLock()
	defer self.reloadLock.RUnlock()
	return self.db
}

func (self *ZapDb) Close() error {
	if self.db == nil {
		return nil
	}
	return self.db.Close()
}

func (self *ZapDb) SetContextDecorator(f func(ctx MutateContext)) {
	self.contextDecorator = f
}

func (self *ZapDb) AddTxCompleteListener(listener func(ctx MutateContext)) {
	self.txCompleteListeners.Append(listener)
}

func (self *ZapDb) Stats() DbStats {
	return DbStats{
		OpenTxN: int(self.openTxN.Load()),
	}
}

func (self *ZapDb) Update(ctx MutateContext, fn func(ctx MutateContext) error) error {
	if ctx == nil {
		ctx = NewMutateContext(context.Background())
	}

	if ctx.Tx() == nil {
		self.reloadLock.RLock()
		defer self.reloadLock.RUnlock()

		self.writeMu.Lock()
		defer self.writeMu.Unlock()

		if self.db == nil {
			return kv.ErrDatabaseNotOpen
		}

		self.openTxN.Add(1)
		defer self.openTxN.Add(-1)
		defer ctx.setTx(nil)

		txn := self.db.NewTransaction(true)
		ztx := newZapTx(self, txn, true)

		var runErr error
		defer func() {
			ztx.closeIterators()
			txn.Discard()
		}()

		ctx.setTx(ztx)
		if self.contextDecorator != nil {
			self.contextDecorator(ctx)
		}

		if runErr = fn(ctx); runErr != nil {
			return runErr
		}
		if runErr = ctx.runPreCommitActions(); runErr != nil {
			return runErr
		}

		txCompleteListeners := self.txCompleteListeners.Value()
		if txCompleteListeners != nil {
			ztx.OnCommit(func() {
				for _, listener := range txCompleteListeners {
					listener(ctx)
				}
			})
		}

		ztx.closeIterators()
		if err := txn.Commit(); err != nil {
			return err
		}
		ztx.fireOnCommit()
		return nil
	}

	return fn(ctx)
}

func (self *ZapDb) Batch(ctx MutateContext, fn func(ctx MutateContext) error) error {
	return self.Update(ctx, fn)
}

func (self *ZapDb) View(fn func(tx Tx) error) error {
	self.reloadLock.RLock()
	defer self.reloadLock.RUnlock()

	if self.db == nil {
		return kv.ErrDatabaseNotOpen
	}

	self.openTxN.Add(1)
	defer self.openTxN.Add(-1)

	txn := self.db.NewTransaction(false)
	ztx := newZapTx(self, txn, false)
	defer func() {
		ztx.closeIterators()
		txn.Discard()
	}()

	return fn(ztx)
}

func (self *ZapDb) RootBucket(tx Tx) (Bucket, error) {
	rootBucket := tx.Bucket([]byte(self.rootBucket))
	if rootBucket == nil {
		return nil, fmt.Errorf("db missing root bucket [%v]", self.rootBucket)
	}
	return rootBucket, nil
}

func (self *ZapDb) GetDefaultSnapshotPath() string {
	path := self.path
	path += "-" + time.Now().Format("20060102-150405")
	return path
}

func (self *ZapDb) Snapshot(path string) (string, string, error) {
	var actualPath string
	var snapshotId string
	err := self.View(func(tx Tx) error {
		var err error
		actualPath, snapshotId, err = self.SnapshotInTx(tx, path)
		return err
	})
	if err != nil {
		return "", "", err
	}
	return actualPath, snapshotId, nil
}

func (self *ZapDb) SnapshotInTx(tx Tx, path string) (string, string, error) {
	now := time.Now()
	dateStr := now.Format("20060102")
	timeStr := now.Format("150405")

	path = strings.ReplaceAll(path, "__DATE__", dateStr)
	path = strings.ReplaceAll(path, "__TIME__", timeStr)
	path = strings.ReplaceAll(path, "__DB_DIR__", filepath.Dir(self.path))
	path = strings.ReplaceAll(path, "__DB_FILE__", filepath.Base(self.path))
	path = strings.ReplaceAll(path, "DATE", dateStr)
	path = strings.ReplaceAll(path, "TIME", timeStr)
	path = strings.ReplaceAll(path, "DB_DIR", filepath.Dir(self.path))
	path = strings.ReplaceAll(path, "DB_FILE", filepath.Base(self.path))

	pfxlog.Logger().WithField("path", path).Info("snapshotting zapdb database")

	if err := tx.CopyFile(path, 0700); err != nil {
		return "", "", err
	}

	snapshotId, err := self.MarkAsSnapshot(path)
	if err != nil {
		if rmErr := os.RemoveAll(path); rmErr != nil {
			pfxlog.Logger().WithError(rmErr).Error("failed to remove snapshot after failing to mark snapshot")
		}
		return "", "", fmt.Errorf("failed to update snapshot metadata: %w", err)
	}

	return path, snapshotId, nil
}

func (self *ZapDb) StreamToWriter(w io.Writer) error {
	self.reloadLock.RLock()
	defer self.reloadLock.RUnlock()

	if self.db == nil {
		return kv.ErrDatabaseNotOpen
	}

	_, err := self.db.Backup(w, 0)
	return err
}

func (self *ZapDb) RestoreSnapshot(snapshot []byte) {
	self.RestoreFromReader(bytes.NewBuffer(snapshot))
}

func (self *ZapDb) RestoreFromReader(snapshot io.Reader) {
	if self.path == "" {
		// In-memory restore: drop all and reload directly under reloadLock.
		self.reloadLock.Lock()
		defer self.reloadLock.Unlock()

		if err := self.db.DropAll(); err != nil {
			panic(fmt.Errorf("unable to clear in-memory zapdb before restore (%w)", err))
		}
		if err := self.db.Load(snapshot, 256); err != nil {
			panic(fmt.Errorf("unable to load zapdb snapshot (%w)", err))
		}
		for _, listener := range self.restoreListeners.Value() {
			go listener()
		}
		return
	}

	tmpDir := self.path + ".snapshot." + uuid.NewString()
	if err := os.MkdirAll(tmpDir, 0700); err != nil {
		panic(fmt.Errorf("failed to create snapshot staging dir [%s] (%w)", tmpDir, err))
	}

	stageOpt := self.buildOptions(tmpDir)
	stageOpt.InMemory = false
	stageDb, err := zapdb.Open(stageOpt)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		panic(fmt.Errorf("failed to open snapshot staging zapdb [%s] (%w)", tmpDir, err))
	}
	if err = stageDb.Load(snapshot, 256); err != nil {
		_ = stageDb.Close()
		_ = os.RemoveAll(tmpDir)
		panic(fmt.Errorf("failed to load zapdb snapshot stream (%w)", err))
	}
	if err = stageDb.Close(); err != nil {
		_ = os.RemoveAll(tmpDir)
		panic(fmt.Errorf("failed to close snapshot staging zapdb (%w)", err))
	}

	self.reloadLock.Lock()
	defer self.reloadLock.Unlock()

	dbPath := self.path
	if err = self.Close(); err != nil {
		panic(fmt.Errorf("unable to close current zapdb while applying snapshot (%w)", err))
	}

	backupPath := dbPath + ".previous"
	_ = os.RemoveAll(backupPath)
	if err = os.Rename(dbPath, backupPath); err != nil {
		panic(fmt.Errorf("unable to rename current zapdb dir [%s] to [%s] (%w)", dbPath, backupPath, err))
	}

	if err = os.Rename(tmpDir, dbPath); err != nil {
		panic(fmt.Errorf("unable to rename snapshot zapdb dir [%s] to [%s] (%w)", tmpDir, dbPath, err))
	}

	if err = self.Open(dbPath); err != nil {
		panic(err)
	}

	for _, listener := range self.restoreListeners.Value() {
		go listener()
	}
}

func (self *ZapDb) AddRestoreListener(f func()) {
	self.restoreListeners.Append(f)
}

func (self *ZapDb) MarkAsSnapshot(path string) (string, error) {
	db, err := OpenZap(path, self.rootBucket)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = db.Close()
	}()

	snapshotId := uuid.NewString()
	err = db.Update(nil, func(ctx MutateContext) error {
		b := GetOrCreatePath(ctx.Tx(), Metadata)
		b.SetString(SnapshotId, snapshotId, nil)
		b.SetBool(ResetTimeline, true, nil)
		return b.GetError()
	})
	if err != nil {
		return "", fmt.Errorf("error setting snapshot properties %w", err)
	}

	pfxlog.Logger().Infof("set snapshot id at %s to %s", path, snapshotId)
	return snapshotId, nil
}

func (self *ZapDb) GetSnapshotId() (*string, error) {
	var snapshotId *string
	err := self.View(func(tx Tx) error {
		if b := Path(tx, Metadata); b != nil {
			snapshotId = b.GetString(SnapshotId)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return snapshotId, nil
}

func (self *ZapDb) GetTimelineId(mode TimelineMode, idF func() (string, error)) (string, error) {
	timelineId := ""
	err := self.Update(nil, func(ctx MutateContext) error {
		b := GetOrCreatePath(ctx.Tx(), Metadata)
		if b.HasError() {
			return b.Err
		}
		resetRequired := b.GetBoolWithDefault(ResetTimeline, false)
		idPointer := b.GetString(TimelineId)
		pfxlog.Logger().Infof("checking timeline id. reset required? %v timelineId: %s", resetRequired, func() string {
			if idPointer != nil {
				return *idPointer
			}
			return "nil"
		}())

		if resetRequired || mode.forceResetTimeline(idPointer) {
			id, err := idF()
			if err != nil {
				return err
			}
			timelineId = id
			b.SetString(TimelineId, id, nil)
			b.SetBool(ResetTimeline, false, nil)

			oldTimelineId := ""
			if idPointer != nil {
				oldTimelineId = *idPointer
			}
			pfxlog.Logger().Infof("updated timeline id %s -> %s", oldTimelineId, timelineId)
			return b.GetError()
		}
		if idPointer != nil {
			timelineId = *idPointer
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return timelineId, nil
}

// zapTx implements kv.Tx backed by a *zapdb.Txn.
type zapTx struct {
	db            *ZapDb
	txn           *zapdb.Txn
	writable      bool
	id            int
	writeGen      uint64
	nextIDLoaded  bool
	nextBucketID  uint64
	onCommitHooks []func()
	iterMu        sync.Mutex
	openIterators map[*zapdb.Iterator]struct{}
	freeFwdIter   *zapdb.Iterator
	freeFwdGen    uint64
	freeRevIter   *zapdb.Iterator
	freeRevGen    uint64
	root          *zapBucket
}

func newZapTx(db *ZapDb, txn *zapdb.Txn, writable bool) *zapTx {
	t := &zapTx{
		db:            db,
		txn:           txn,
		writable:      writable,
		id:            int(txn.ReadTs()),
		openIterators: make(map[*zapdb.Iterator]struct{}),
	}
	if writable {
		var nextID uint64
		if item, err := txn.Get(zapKeyNextTxID); err == nil {
			if buf, valErr := item.ValueCopy(nil); valErr == nil && len(buf) == 8 {
				nextID = binary.BigEndian.Uint64(buf)
			}
		}
		if nextID <= txn.ReadTs() {
			nextID = txn.ReadTs() + 1
		}
		t.id = int(nextID)
		var encoded [8]byte
		binary.BigEndian.PutUint64(encoded[:], nextID+1)
		_ = txn.Set(zapKeyNextTxID, encoded[:])
	}
	t.root = &zapBucket{tx: t, id: 0}
	return t
}

func (t *zapTx) newIterator(opt zapdb.IteratorOptions) *zapdb.Iterator {
	it := t.txn.NewIterator(opt)
	t.iterMu.Lock()
	t.openIterators[it] = struct{}{}
	t.iterMu.Unlock()
	return it
}

func (t *zapTx) closeIterator(it *zapdb.Iterator) {
	if it == nil {
		return
	}
	t.iterMu.Lock()
	_, tracked := t.openIterators[it]
	delete(t.openIterators, it)
	t.iterMu.Unlock()
	if tracked {
		it.Close()
	}
}

func (t *zapTx) acquireIter(reverse bool) *zapdb.Iterator {
	var stale *zapdb.Iterator
	t.iterMu.Lock()
	if !reverse && t.freeFwdIter != nil {
		it := t.freeFwdIter
		gen := t.freeFwdGen
		t.freeFwdIter = nil
		if gen == t.writeGen {
			t.iterMu.Unlock()
			return it
		}
		delete(t.openIterators, it)
		stale = it
	} else if reverse && t.freeRevIter != nil {
		it := t.freeRevIter
		gen := t.freeRevGen
		t.freeRevIter = nil
		if gen == t.writeGen {
			t.iterMu.Unlock()
			return it
		}
		delete(t.openIterators, it)
		stale = it
	}
	t.iterMu.Unlock()

	if stale != nil {
		stale.Close()
	}

	opt := zapdb.DefaultIteratorOptions
	opt.Reverse = reverse
	opt.PrefetchValues = false
	return t.newIterator(opt)
}

func (t *zapTx) releaseIter(it *zapdb.Iterator, reverse bool, gen uint64) {
	if it == nil {
		return
	}
	t.iterMu.Lock()
	if gen == t.writeGen {
		if !reverse && t.freeFwdIter == nil {
			t.freeFwdIter = it
			t.freeFwdGen = gen
			t.iterMu.Unlock()
			return
		}
		if reverse && t.freeRevIter == nil {
			t.freeRevIter = it
			t.freeRevGen = gen
			t.iterMu.Unlock()
			return
		}
	}
	_, tracked := t.openIterators[it]
	delete(t.openIterators, it)
	t.iterMu.Unlock()
	if tracked {
		it.Close()
	}
}

func (t *zapTx) closeIterators() {
	t.iterMu.Lock()
	t.freeFwdIter = nil
	t.freeRevIter = nil
	iters := make([]*zapdb.Iterator, 0, len(t.openIterators))
	for it := range t.openIterators {
		iters = append(iters, it)
	}
	t.openIterators = make(map[*zapdb.Iterator]struct{})
	t.iterMu.Unlock()

	for _, it := range iters {
		it.Close()
	}
}

func (t *zapTx) allocBucketID() (uint64, error) {
	if !t.nextIDLoaded {
		item, err := t.txn.Get(zapKeyNextBucketID)
		if errors.Is(err, zapdb.ErrKeyNotFound) {
			t.nextBucketID = 1
		} else if err != nil {
			return 0, err
		} else {
			var buf []byte
			buf, err = item.ValueCopy(nil)
			if err != nil {
				return 0, err
			}
			if len(buf) == 8 {
				t.nextBucketID = binary.BigEndian.Uint64(buf)
			} else {
				t.nextBucketID = 1
			}
		}
		t.nextIDLoaded = true
	}

	id := t.nextBucketID
	t.nextBucketID++

	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], t.nextBucketID)
	if err := t.txn.Set(zapKeyNextBucketID, encoded[:]); err != nil {
		return 0, err
	}
	return id, nil
}

func (t *zapTx) Bucket(name []byte) Bucket {
	return t.root.Bucket(name)
}

func (t *zapTx) CreateBucket(name []byte) (Bucket, error) {
	return t.root.CreateBucket(name)
}

func (t *zapTx) CreateBucketIfNotExists(name []byte) (Bucket, error) {
	return t.root.CreateBucketIfNotExists(name)
}

func (t *zapTx) DeleteBucket(name []byte) error {
	return t.root.DeleteBucket(name)
}

func (t *zapTx) Cursor() Cursor {
	return t.root.Cursor()
}

func (t *zapTx) ForEach(fn func(name []byte, b Bucket) error) error {
	return t.root.ForEachBucket(func(k []byte) error {
		return fn(k, t.root.Bucket(k))
	})
}

func (t *zapTx) OnCommit(fn func()) {
	if fn != nil {
		t.onCommitHooks = append(t.onCommitHooks, fn)
	}
}

func (t *zapTx) fireOnCommit() {
	for _, fn := range t.onCommitHooks {
		fn()
	}
}

func (t *zapTx) Writable() bool {
	return t.writable
}

func (t *zapTx) ID() int {
	return t.id
}

func (t *zapTx) Stats() DbStats {
	return t.db.Stats()
}

func (t *zapTx) WriteTo(w io.Writer) (int64, error) {
	cw := &countingWriter{w: w}
	_, err := t.db.db.Backup(cw, 0)
	return cw.n, err
}

// CopyFile writes a consistent standalone ZapDB directory at path containing
// the exact state visible to this transaction (including uncommitted writes).
func (t *zapTx) CopyFile(path string, mode os.FileMode) error {
	if mode == 0 {
		mode = 0700
	}
	if err := os.MkdirAll(path, mode|0100); err != nil {
		return err
	}

	dstOpt := zapdb.DefaultOptions(path).WithLogger(nil)
	dst, err := zapdb.Open(dstOpt)
	if err != nil {
		return err
	}
	defer func() {
		_ = dst.Close()
	}()

	wb := dst.NewWriteBatch()
	defer wb.Cancel()

	it := t.newIterator(zapdb.DefaultIteratorOptions)
	defer t.closeIterator(it)

	for it.Rewind(); it.Valid(); it.Next() {
		item := it.Item()
		k := item.KeyCopy(nil)
		v, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		if err := wb.Set(k, v); err != nil {
			return err
		}
	}

	if err := wb.Flush(); err != nil {
		return err
	}
	return dst.Sync()
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// zapBucket implements kv.Bucket backed by a fixed 8-byte bucket ID prefix.
type zapBucket struct {
	tx *zapTx
	id uint64
}

func (b *zapBucket) getRawEntry(key []byte) (tag byte, payload []byte, found bool, err error) {
	if len(key) == 0 {
		return 0, nil, false, nil
	}
	item, err := b.tx.txn.Get(makeDataKey(b.id, key))
	if errors.Is(err, zapdb.ErrKeyNotFound) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, err
	}
	raw, err := item.ValueCopy(nil)
	if err != nil {
		return 0, nil, false, err
	}
	if len(raw) == 0 {
		return 0, nil, false, nil
	}
	return raw[0], raw[1:], true, nil
}

func (b *zapBucket) Bucket(name []byte) Bucket {
	tag, payload, found, err := b.getRawEntry(name)
	if err != nil || !found || tag != zapTagBucket || len(payload) != 8 {
		return nil
	}
	return &zapBucket{
		tx: b.tx,
		id: binary.BigEndian.Uint64(payload),
	}
}

func (b *zapBucket) CreateBucket(key []byte) (Bucket, error) {
	if !b.tx.writable {
		return nil, kv.ErrTxNotWritable
	}
	if len(key) == 0 {
		return nil, kv.ErrBucketNameRequired
	}
	tag, _, found, err := b.getRawEntry(key)
	if err != nil {
		return nil, err
	}
	if found {
		if tag == zapTagBucket {
			return nil, kv.ErrBucketExists
		}
		return nil, kv.ErrIncompatibleValue
	}
	childID, err := b.tx.allocBucketID()
	if err != nil {
		return nil, err
	}
	if err := b.tx.txn.Set(makeDataKey(b.id, key), encodeBucketRef(childID)); err != nil {
		return nil, err
	}
	b.tx.writeGen++
	return &zapBucket{tx: b.tx, id: childID}, nil
}

func (b *zapBucket) CreateBucketIfNotExists(key []byte) (Bucket, error) {
	if !b.tx.writable {
		return nil, kv.ErrTxNotWritable
	}
	if len(key) == 0 {
		return nil, kv.ErrBucketNameRequired
	}
	tag, payload, found, err := b.getRawEntry(key)
	if err != nil {
		return nil, err
	}
	if found {
		if tag == zapTagBucket && len(payload) == 8 {
			return &zapBucket{tx: b.tx, id: binary.BigEndian.Uint64(payload)}, nil
		}
		return nil, kv.ErrIncompatibleValue
	}
	childID, err := b.tx.allocBucketID()
	if err != nil {
		return nil, err
	}
	if err := b.tx.txn.Set(makeDataKey(b.id, key), encodeBucketRef(childID)); err != nil {
		return nil, err
	}
	b.tx.writeGen++
	return &zapBucket{tx: b.tx, id: childID}, nil
}

func (b *zapBucket) DeleteBucket(key []byte) error {
	if !b.tx.writable {
		return kv.ErrTxNotWritable
	}
	if len(key) == 0 {
		return kv.ErrBucketNameRequired
	}
	tag, payload, found, err := b.getRawEntry(key)
	if err != nil {
		return err
	}
	if !found {
		return kv.ErrBucketNotFound
	}
	if tag != zapTagBucket || len(payload) != 8 {
		return kv.ErrIncompatibleValue
	}

	rootChildID := binary.BigEndian.Uint64(payload)
	queue := []uint64{rootChildID}

	for len(queue) > 0 {
		curID := queue[0]
		queue = queue[1:]

		prefix := makeBucketPrefix(curID)
		var keysToDelete [][]byte

		gen := b.tx.writeGen
		it := b.tx.acquireIter(false)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			keysToDelete = append(keysToDelete, item.KeyCopy(nil))
			raw, valErr := item.ValueCopy(nil)
			if valErr != nil {
				b.tx.releaseIter(it, false, gen)
				return valErr
			}
			if len(raw) == 9 && raw[0] == zapTagBucket {
				queue = append(queue, binary.BigEndian.Uint64(raw[1:9]))
			}
		}
		b.tx.releaseIter(it, false, gen)

		for _, delKey := range keysToDelete {
			if err := b.tx.txn.Delete(delKey); err != nil {
				return err
			}
		}
	}

	if err := b.tx.txn.Delete(makeDataKey(b.id, key)); err != nil {
		return err
	}
	b.tx.writeGen++
	return nil
}

func (b *zapBucket) Get(key []byte) []byte {
	tag, payload, found, err := b.getRawEntry(key)
	if err != nil || !found || tag != zapTagValue {
		return nil
	}
	if payload == nil {
		return []byte{}
	}
	return payload
}

func (b *zapBucket) Put(key, value []byte) error {
	if !b.tx.writable {
		return kv.ErrTxNotWritable
	}
	if len(key) == 0 {
		return kv.ErrKeyRequired
	}
	tag, _, found, err := b.getRawEntry(key)
	if err != nil {
		return err
	}
	if found && tag == zapTagBucket {
		return kv.ErrIncompatibleValue
	}
	if err := b.tx.txn.Set(makeDataKey(b.id, key), encodeValue(value)); err != nil {
		return err
	}
	b.tx.writeGen++
	return nil
}

func (b *zapBucket) Delete(key []byte) error {
	if !b.tx.writable {
		return kv.ErrTxNotWritable
	}
	if len(key) == 0 {
		return nil
	}
	tag, _, found, err := b.getRawEntry(key)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if tag == zapTagBucket {
		return kv.ErrIncompatibleValue
	}
	if err := b.tx.txn.Delete(makeDataKey(b.id, key)); err != nil {
		return err
	}
	b.tx.writeGen++
	return nil
}

func (b *zapBucket) Cursor() Cursor {
	return &zapCursor{
		tx:         b.tx,
		bucketID:   b.id,
		prefix:     makeBucketPrefix(b.id),
		nextPrefix: makeNextBucketPrefix(b.id),
	}
}

func (b *zapBucket) ForEach(fn func(k, v []byte) error) error {
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

func (b *zapBucket) ForEachBucket(fn func(k []byte) error) error {
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if v == nil {
			if err := fn(k); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *zapBucket) Tx() Tx {
	return b.tx
}

// zapCursor implements kv.Cursor with bidirectional traversal, overshoot-safe
// reverse seeking, mid-transaction write visibility, and automatic iterator
// lifecycle cleanup.
type zapCursor struct {
	tx             *zapTx
	bucketID       uint64
	prefix         []byte
	nextPrefix     []byte
	it             *zapdb.Iterator
	reverse        bool
	writeGen       uint64
	posKey         []byte
	posVal         []byte
	posIsBucket    bool
	pastEnd        bool
	deletedCurrent bool
}

func (c *zapCursor) ensureIter(reverse bool) {
	if c.it != nil && c.reverse == reverse && c.writeGen == c.tx.writeGen {
		return
	}
	if c.it != nil {
		c.tx.releaseIter(c.it, c.reverse, c.writeGen)
		c.it = nil
	}
	c.it = c.tx.acquireIter(reverse)
	c.reverse = reverse
	c.writeGen = c.tx.writeGen
}

func (c *zapCursor) readCurrent() ([]byte, []byte) {
	if c.it == nil || !c.it.ValidForPrefix(c.prefix) {
		if c.it != nil {
			c.tx.releaseIter(c.it, c.reverse, c.writeGen)
			c.it = nil
		}
		c.posKey = nil
		c.posVal = nil
		c.posIsBucket = false
		return nil, nil
	}
	item := c.it.Item()
	fullKey := item.Key()
	rawKey := make([]byte, len(fullKey)-zapDataPrefixLen)
	copy(rawKey, fullKey[zapDataPrefixLen:])

	rawVal, err := item.ValueCopy(nil)
	if err != nil || len(rawVal) == 0 {
		c.posKey = nil
		c.posVal = nil
		c.posIsBucket = false
		return nil, nil
	}

	c.posKey = rawKey
	if rawVal[0] == zapTagBucket {
		c.posVal = nil
		c.posIsBucket = true
		return rawKey, nil
	}

	c.posIsBucket = false
	if len(rawVal) == 1 {
		c.posVal = []byte{}
	} else {
		c.posVal = rawVal[1:]
	}
	return rawKey, c.posVal
}

func (c *zapCursor) First() ([]byte, []byte) {
	c.pastEnd = false
	c.deletedCurrent = false
	c.ensureIter(false)
	c.it.Seek(c.prefix)
	return c.readCurrent()
}

func (c *zapCursor) Last() ([]byte, []byte) {
	c.pastEnd = false
	c.deletedCurrent = false
	c.ensureIter(true)
	c.it.Seek(c.nextPrefix)
	return c.readCurrent()
}

func (c *zapCursor) Seek(seek []byte) ([]byte, []byte) {
	c.pastEnd = false
	c.deletedCurrent = false
	c.ensureIter(false)
	c.it.Seek(makeDataKey(c.bucketID, seek))
	k, v := c.readCurrent()
	if k == nil {
		c.pastEnd = true
	}
	return k, v
}

func (c *zapCursor) Next() ([]byte, []byte) {
	if c.posKey == nil {
		return nil, nil
	}
	wasDeleted := c.deletedCurrent
	c.deletedCurrent = false
	c.pastEnd = false

	if !wasDeleted && c.it != nil && !c.reverse && c.writeGen == c.tx.writeGen {
		c.it.Next()
		return c.readCurrent()
	}

	prevKey := c.posKey
	c.ensureIter(false)
	c.it.Seek(makeDataKey(c.bucketID, prevKey))
	if c.it.ValidForPrefix(c.prefix) && bytes.Equal(c.it.Item().Key()[zapDataPrefixLen:], prevKey) {
		c.it.Next()
	}
	return c.readCurrent()
}

func (c *zapCursor) Prev() ([]byte, []byte) {
	if c.pastEnd {
		return c.Last()
	}
	if c.posKey == nil {
		return nil, nil
	}
	wasDeleted := c.deletedCurrent
	c.deletedCurrent = false

	if !wasDeleted && c.it != nil && c.reverse && c.writeGen == c.tx.writeGen {
		c.it.Next()
		return c.readCurrent()
	}

	prevKey := c.posKey
	c.ensureIter(true)
	c.it.Seek(makeDataKey(c.bucketID, prevKey))
	if c.it.ValidForPrefix(c.prefix) && bytes.Equal(c.it.Item().Key()[zapDataPrefixLen:], prevKey) {
		c.it.Next()
	}
	return c.readCurrent()
}

func (c *zapCursor) Delete() error {
	if !c.tx.writable {
		return kv.ErrTxNotWritable
	}
	if c.posKey == nil || c.deletedCurrent {
		return nil
	}
	if c.posIsBucket {
		return kv.ErrIncompatibleValue
	}
	if err := c.tx.txn.Delete(makeDataKey(c.bucketID, c.posKey)); err != nil {
		return err
	}
	c.tx.writeGen++
	c.deletedCurrent = true
	return nil
}
