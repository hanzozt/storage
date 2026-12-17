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

// Package kv defines the backend-agnostic hierarchical key-value transaction,
// bucket, and cursor interfaces implemented by both ZapDB and legacy bbolt.
package kv

import (
	"errors"
	"io"
	"os"
)

var (
	ErrBucketNotFound     = errors.New("bucket not found")
	ErrBucketExists       = errors.New("bucket already exists")
	ErrBucketNameRequired = errors.New("bucket name required")
	ErrKeyRequired        = errors.New("key required")
	ErrIncompatibleValue  = errors.New("incompatible value")
	ErrTxNotWritable      = errors.New("tx not writable")
	ErrDatabaseNotOpen    = errors.New("database not open")
)

// Stats holds database-level runtime statistics exposed through transactions
// and database handles.
type Stats struct {
	OpenTxN int
}

// Cursor traverses entries within a bucket or top-level transaction in
// lexicographical byte order.
type Cursor interface {
	First() (key, value []byte)
	Last() (key, value []byte)
	Seek(seek []byte) (key, value []byte)
	Next() (key, value []byte)
	Prev() (key, value []byte)
	Delete() error
}

// Bucket represents a hierarchical namespace of key-value pairs and nested
// sub-buckets within a transaction.
type Bucket interface {
	Bucket(name []byte) Bucket
	CreateBucket(key []byte) (Bucket, error)
	CreateBucketIfNotExists(key []byte) (Bucket, error)
	DeleteBucket(key []byte) error
	Cursor() Cursor
	ForEach(fn func(k, v []byte) error) error
	ForEachBucket(fn func(k []byte) error) error
	Get(key []byte) []byte
	Put(key, value []byte) error
	Delete(key []byte) error
	Tx() Tx
}

// Tx represents an atomic read-only or read-write database transaction.
type Tx interface {
	Bucket(name []byte) Bucket
	CreateBucket(name []byte) (Bucket, error)
	CreateBucketIfNotExists(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
	Cursor() Cursor
	ForEach(fn func(name []byte, b Bucket) error) error
	OnCommit(fn func())
	WriteTo(w io.Writer) (int64, error)
	CopyFile(path string, mode os.FileMode) error
	Writable() bool
	ID() int
	Stats() Stats
}
