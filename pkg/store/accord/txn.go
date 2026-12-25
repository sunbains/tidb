// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package accord

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	txndriver "github.com/pingcap/tidb/pkg/store/driver/txn"
	"github.com/pingcap/tidb/pkg/store/hlcclock"
	"github.com/pingcap/tidb/pkg/tablecodec"
	tikvstore "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikv"
)

var errTxnDone = errors.New("transaction already committed or rolled back")

// txn is a TiDB transaction over Accord: reads at the start label, writes
// buffered on the client, and one Accord decision at commit. There are no
// locks to take, so LockKeys records which read keys the commit must guard
// and every locking mode is the same optimistic decision.
type txn struct {
	s        *session
	snap     *snapshot
	buf      *memBuffer
	startTS  uint64
	commitTS uint64
	done     bool

	mu          sync.Mutex
	options     map[int]any
	vars        any
	tables      map[int64]*model.TableInfo
	memHook     func(uint64)
	checkpoints map[*tikv.MemDBCheckpoint][]entry
}

var _ kv.Transaction = (*txn)(nil)

func newTxn(s *session, startTS uint64) *txn {
	return &txn{
		s:           s,
		snap:        newSnapshot(s, label(s, startTS)),
		buf:         newMemBuffer(),
		startTS:     startTS,
		options:     map[int]any{},
		tables:      map[int64]*model.TableInfo{},
		checkpoints: map[*tikv.MemDBCheckpoint][]entry{},
	}
}

// Get reads the buffer, then the snapshot; a buffered delete hides the key.
func (t *txn) Get(ctx context.Context, k kv.Key, options ...kv.GetOption) (kv.ValueEntry, error) {
	v, err := t.buf.Get(ctx, k)
	if err == nil {
		if len(v.Value) == 0 {
			return kv.ValueEntry{}, kv.ErrNotExist
		}
		return v, nil
	}
	if !kv.ErrNotExist.Equal(err) {
		return kv.ValueEntry{}, err
	}
	return t.snap.Get(ctx, k, options...)
}

// BatchGet reads buffered keys locally and the rest in one snapshot read.
func (t *txn) BatchGet(ctx context.Context, keys []kv.Key, options ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	out := make(map[string]kv.ValueEntry, len(keys))
	var remote []kv.Key
	for _, k := range keys {
		v, err := t.buf.Get(ctx, k)
		switch {
		case err == nil:
			if len(v.Value) > 0 {
				out[string(k)] = v
			}
		case kv.ErrNotExist.Equal(err):
			remote = append(remote, k)
		default:
			return nil, err
		}
	}
	got, err := t.snap.BatchGet(ctx, remote, options...)
	if err != nil {
		return nil, err
	}
	for k, v := range got {
		out[k] = v
	}
	return out, nil
}

// Iter merges the buffer over the snapshot in [k, upperBound).
func (t *txn) Iter(k, upperBound kv.Key) (kv.Iterator, error) {
	local, _ := t.buf.Iter(k, upperBound)
	remote, err := t.snap.Iter(k, upperBound)
	if err != nil {
		return nil, err
	}
	return newUnionIter(local, remote, false), nil
}

// IterReverse merges them in reverse.
func (t *txn) IterReverse(k, lowerBound kv.Key) (kv.Iterator, error) {
	local, _ := t.buf.IterReverse(k, lowerBound)
	remote, err := t.snap.IterReverse(k, lowerBound)
	if err != nil {
		return nil, err
	}
	return newUnionIter(local, remote, true), nil
}

func (t *txn) Set(k kv.Key, v []byte) error { return t.buf.Set(k, v) }
func (t *txn) Delete(k kv.Key) error        { return t.buf.Delete(k) }

func (t *txn) Size() int   { return t.buf.Size() }
func (t *txn) Len() int    { return t.buf.Len() }
func (t *txn) Mem() uint64 { return uint64(t.buf.Size()) }
func (t *txn) MemHookSet() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.memHook != nil
}

func (t *txn) SetMemoryFootprintChangeHook(hook func(uint64)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.memHook = hook
}

// Commit decides the transaction in one Accord round. A read-only
// transaction (no writes, no locked keys) has nothing to decide.
func (t *txn) Commit(ctx context.Context) error {
	if t.done {
		return errTxnDone
	}
	t.done = true
	rows, locked, absent := t.buf.rows(), t.buf.locked(), t.buf.presumedAbsent()
	if len(rows) == 0 && len(locked) == 0 {
		return nil
	}
	first := firstKey
	switch {
	case len(rows) > 0:
		first = rows[0].key
	case len(locked) > 0:
		first = locked[0]
	}
	token, err := t.snap.position(ctx, first)
	if err != nil {
		return err
	}
	result, err := commit(ctx, t.s, planCommit(rows, locked, absent, token), t.startTS)
	if err != nil {
		if result != nil && kv.ErrKeyExists.Equal(err) {
			return t.keyExists(result.failedKey)
		}
		return err
	}
	t.commitTS = hlcclock.FromMicros(result.executeAt)
	return nil
}

// keyExists names a duplicate as TiDB does: the table's unique index (or
// primary key) and the duplicated value, from the buffered row.
func (t *txn) keyExists(key kv.Key) error {
	unknown := kv.ErrKeyExists.FastGenByArgs(key.String(), "UNKNOWN")
	tableID, indexID, isRecord, err := tablecodec.DecodeKeyHead(key)
	if err != nil {
		return unknown
	}
	tblInfo := t.GetTableInfo(tableID)
	if tblInfo == nil {
		return unknown
	}
	value, err := t.buf.GetLocal(context.Background(), key)
	if err != nil || len(value) == 0 {
		return unknown
	}
	if isRecord {
		return txndriver.ExtractKeyExistsErrFromHandle(key, value, tblInfo)
	}
	return txndriver.ExtractKeyExistsErrFromIndex(key, value, tblInfo, tablecodec.IndexIDMask&indexID)
}

// Rollback drops the buffer: nothing was written anywhere.
func (t *txn) Rollback() error {
	if t.done {
		return errTxnDone
	}
	t.done = true
	return nil
}

func (t *txn) String() string { return fmt.Sprintf("accord txn %d", t.startTS) }

// LockKeys marks keys for the commit's guard and, when asked, returns their
// values at the start label.
func (t *txn) LockKeys(ctx context.Context, lockCtx *kv.LockCtx, keys ...kv.Key) error {
	return t.LockKeysFunc(ctx, lockCtx, nil, keys...)
}

func (t *txn) LockKeysFunc(ctx context.Context, lockCtx *kv.LockCtx, fn func(), keys ...kv.Key) error {
	if fn != nil {
		defer fn()
	}
	for _, k := range keys {
		t.buf.UpdateFlags(k, kv.SetNeedLocked)
	}
	if lockCtx == nil || !lockCtx.ReturnValues || len(keys) == 0 {
		return nil
	}
	got, err := t.BatchGet(ctx, keys)
	if err != nil {
		return err
	}
	lockCtx.ValuesLock.Lock()
	defer lockCtx.ValuesLock.Unlock()
	if lockCtx.Values == nil {
		lockCtx.Values = make(map[string]tikvstore.ReturnedValue, len(keys))
	}
	for _, k := range keys {
		v, ok := got[string(k)]
		lockCtx.Values[string(k)] = tikvstore.ReturnedValue{Value: v.Value, Exists: ok}
	}
	return nil
}

func (t *txn) SetOption(opt int, val any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.options[opt] = val
}

func (t *txn) GetOption(opt int) any {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.options[opt]
}

func (t *txn) IsReadOnly() bool { return t.buf.Len() == 0 && len(t.buf.locked()) == 0 }
func (t *txn) StartTS() uint64  { return t.startTS }
func (t *txn) CommitTS() uint64 { return t.commitTS }
func (t *txn) Valid() bool      { return !t.done }

func (t *txn) GetMemBuffer() kv.MemBuffer { return t.buf }
func (t *txn) GetSnapshot() kv.Snapshot   { return t.snap }

func (t *txn) SetVars(vars any) { t.vars = vars }
func (t *txn) GetVars() any     { return t.vars }

// IsPessimistic is false: Accord decides every transaction at commit.
func (*txn) IsPessimistic() bool { return false }

func (t *txn) CacheTableInfo(id int64, info *model.TableInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tables[id] = info
}

func (t *txn) GetTableInfo(id int64) *model.TableInfo {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tables[id]
}

// Disk-full options steer TiKV's raft proposals; dist-kv refuses writes it
// cannot store with its own NoSpace failure.
func (*txn) SetDiskFullOpt(kvrpcpb.DiskFullOpt) {}
func (*txn) ClearDiskFullOpt()                  {}

// GetMemDBCheckpoint saves the buffer for SAVEPOINT; the returned pointer
// is only the savepoint's identity.
func (t *txn) GetMemDBCheckpoint() *tikv.MemDBCheckpoint {
	cp := new(tikv.MemDBCheckpoint)
	saved := t.buf.checkpoint()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.checkpoints[cp] = saved
	return cp
}

// RollbackMemDBToCheckpoint restores a savepoint's buffer.
func (t *txn) RollbackMemDBToCheckpoint(cp *tikv.MemDBCheckpoint) {
	t.mu.Lock()
	saved, ok := t.checkpoints[cp]
	t.mu.Unlock()
	if ok {
		t.buf.restore(saved)
	}
}

func (*txn) IsPipelined() bool { return false }
func (*txn) MayFlush() error   { return nil }

// Fair locking is a lock-wait policy; with no locks there is nothing to wait
// on, so these succeed without effect.
func (*txn) StartFairLocking() error                 { return nil }
func (*txn) RetryFairLocking(context.Context) error  { return nil }
func (*txn) CancelFairLocking(context.Context) error { return nil }
func (*txn) DoneFairLocking(context.Context) error   { return nil }
func (*txn) IsInFairLockingMode() bool               { return false }

// unionIter merges a buffer iterator over a snapshot iterator: on equal
// keys the buffer wins, and buffered deletes (empty values) are skipped.
type unionIter struct {
	local, remote kv.Iterator
	reverse       bool
	key           kv.Key
	value         []byte
	valid         bool
}

func newUnionIter(local, remote kv.Iterator, reverse bool) *unionIter {
	it := &unionIter{local: local, remote: remote, reverse: reverse}
	it.settle()
	return it
}

// before reports whether a comes first in iteration order.
func (it *unionIter) before(a, b kv.Key) bool {
	c := bytes.Compare(a, b)
	if it.reverse {
		return c > 0
	}
	return c < 0
}

func (it *unionIter) settle() {
	for {
		lv, rv := it.local.Valid(), it.remote.Valid()
		switch {
		case !lv && !rv:
			it.valid = false
			return
		case lv && (!rv || !it.before(it.remote.Key(), it.local.Key())):
			if rv && bytes.Equal(it.local.Key(), it.remote.Key()) {
				_ = it.remote.Next()
			}
			k, v := it.local.Key(), it.local.Value()
			_ = it.local.Next()
			if len(v) == 0 {
				continue
			}
			it.key, it.value, it.valid = k, v, true
			return
		default:
			it.key, it.value, it.valid = it.remote.Key(), it.remote.Value(), true
			_ = it.remote.Next()
			return
		}
	}
}

func (it *unionIter) Valid() bool   { return it.valid }
func (it *unionIter) Key() kv.Key   { return it.key }
func (it *unionIter) Value() []byte { return it.value }
func (it *unionIter) Next() error {
	it.settle()
	return nil
}
func (it *unionIter) Close() {
	it.local.Close()
	it.remote.Close()
}
