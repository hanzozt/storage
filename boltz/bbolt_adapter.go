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
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/hanzozt/storage/kv"
	"go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
)

type (
	Tx      = kv.Tx
	Bucket  = kv.Bucket
	Cursor  = kv.Cursor
	DbStats = kv.Stats
)

var (
	ErrBucketNotFound     = kv.ErrBucketNotFound
	ErrBucketExists       = kv.ErrBucketExists
	ErrBucketNameRequired = kv.ErrBucketNameRequired
	ErrKeyRequired        = kv.ErrKeyRequired
	ErrIncompatibleValue  = kv.ErrIncompatibleValue
	ErrTxNotWritable      = kv.ErrTxNotWritable
	ErrDatabaseNotOpen    = kv.ErrDatabaseNotOpen
)

func mapBoltError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, bbolterrors.ErrBucketNotFound):
		return fmt.Errorf("%w: %w", kv.ErrBucketNotFound, err)
	case errors.Is(err, bbolterrors.ErrBucketExists):
		return fmt.Errorf("%w: %w", kv.ErrBucketExists, err)
	case errors.Is(err, bbolterrors.ErrBucketNameRequired):
		return fmt.Errorf("%w: %w", kv.ErrBucketNameRequired, err)
	case errors.Is(err, bbolterrors.ErrKeyRequired):
		return fmt.Errorf("%w: %w", kv.ErrKeyRequired, err)
	case errors.Is(err, bbolterrors.ErrIncompatibleValue):
		return fmt.Errorf("%w: %w", kv.ErrIncompatibleValue, err)
	case errors.Is(err, bbolterrors.ErrTxNotWritable):
		return fmt.Errorf("%w: %w", kv.ErrTxNotWritable, err)
	case errors.Is(err, bbolterrors.ErrDatabaseNotOpen):
		return fmt.Errorf("%w: %w", kv.ErrDatabaseNotOpen, err)
	default:
		return err
	}
}

// WrapBoltTx adapts a raw *bbolt.Tx to the backend-agnostic boltz.Tx interface.
func WrapBoltTx(tx *bbolt.Tx) Tx {
	if tx == nil {
		return nil
	}
	return &boltTx{tx: tx}
}

// WrapBoltBucket adapts a raw *bbolt.Bucket to the backend-agnostic boltz.Bucket interface.
func WrapBoltBucket(b *bbolt.Bucket) Bucket {
	if b == nil {
		return nil
	}
	return &boltBucket{b: b}
}

// WrapBoltCursor adapts a raw *bbolt.Cursor to the backend-agnostic boltz.Cursor interface.
func WrapBoltCursor(c *bbolt.Cursor) Cursor {
	if c == nil {
		return nil
	}
	return &boltCursor{c: c}
}

type boltTx struct {
	tx *bbolt.Tx
}

func (t *boltTx) Bucket(name []byte) Bucket {
	b := t.tx.Bucket(name)
	if b == nil {
		return nil
	}
	return &boltBucket{b: b}
}

func (t *boltTx) CreateBucket(name []byte) (Bucket, error) {
	b, err := t.tx.CreateBucket(name)
	if err != nil {
		return nil, mapBoltError(err)
	}
	return &boltBucket{b: b}, nil
}

func (t *boltTx) CreateBucketIfNotExists(name []byte) (Bucket, error) {
	b, err := t.tx.CreateBucketIfNotExists(name)
	if err != nil {
		return nil, mapBoltError(err)
	}
	return &boltBucket{b: b}, nil
}

func (t *boltTx) DeleteBucket(name []byte) error {
	return mapBoltError(t.tx.DeleteBucket(name))
}

func (t *boltTx) Cursor() Cursor {
	return &boltCursor{c: t.tx.Cursor()}
}

func (t *boltTx) ForEach(fn func(name []byte, b Bucket) error) error {
	return t.tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
		return fn(name, WrapBoltBucket(b))
	})
}

func (t *boltTx) OnCommit(fn func()) {
	t.tx.OnCommit(fn)
}

func (t *boltTx) WriteTo(w io.Writer) (int64, error) {
	return t.tx.WriteTo(w)
}

func (t *boltTx) CopyFile(path string, mode os.FileMode) error {
	return t.tx.CopyFile(path, mode)
}

func (t *boltTx) Writable() bool {
	return t.tx.Writable()
}

func (t *boltTx) ID() int {
	return t.tx.ID()
}

func (t *boltTx) Stats() DbStats {
	if db := t.tx.DB(); db != nil {
		return DbStats{OpenTxN: db.Stats().OpenTxN}
	}
	return DbStats{}
}

type boltBucket struct {
	b *bbolt.Bucket
}

func (b *boltBucket) Bucket(name []byte) Bucket {
	child := b.b.Bucket(name)
	if child == nil {
		return nil
	}
	return &boltBucket{b: child}
}

func (b *boltBucket) CreateBucket(key []byte) (Bucket, error) {
	child, err := b.b.CreateBucket(key)
	if err != nil {
		return nil, mapBoltError(err)
	}
	return &boltBucket{b: child}, nil
}

func (b *boltBucket) CreateBucketIfNotExists(key []byte) (Bucket, error) {
	child, err := b.b.CreateBucketIfNotExists(key)
	if err != nil {
		return nil, mapBoltError(err)
	}
	return &boltBucket{b: child}, nil
}

func (b *boltBucket) DeleteBucket(key []byte) error {
	return mapBoltError(b.b.DeleteBucket(key))
}

func (b *boltBucket) Cursor() Cursor {
	return &boltCursor{c: b.b.Cursor()}
}

func (b *boltBucket) ForEach(fn func(k, v []byte) error) error {
	return b.b.ForEach(fn)
}

func (b *boltBucket) ForEachBucket(fn func(k []byte) error) error {
	return b.b.ForEachBucket(fn)
}

func (b *boltBucket) Get(key []byte) []byte {
	return b.b.Get(key)
}

func (b *boltBucket) Put(key, value []byte) error {
	return mapBoltError(b.b.Put(key, value))
}

func (b *boltBucket) Delete(key []byte) error {
	return mapBoltError(b.b.Delete(key))
}

func (b *boltBucket) Tx() Tx {
	return WrapBoltTx(b.b.Tx())
}

type boltCursor struct {
	c *bbolt.Cursor
}

func (c *boltCursor) First() ([]byte, []byte) {
	return c.c.First()
}

func (c *boltCursor) Last() ([]byte, []byte) {
	return c.c.Last()
}

func (c *boltCursor) Seek(seek []byte) ([]byte, []byte) {
	return c.c.Seek(seek)
}

func (c *boltCursor) Next() ([]byte, []byte) {
	return c.c.Next()
}

func (c *boltCursor) Prev() ([]byte, []byte) {
	return c.c.Prev()
}

func (c *boltCursor) Delete() error {
	return mapBoltError(c.c.Delete())
}
