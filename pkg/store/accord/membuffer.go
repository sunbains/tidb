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
	"sync"

	"github.com/google/btree"
	"github.com/pingcap/tidb/pkg/kv"
)

// entry is one buffered key. A key may carry flags without a value (hasValue
// false). A value of length zero is a delete, as TiDB writes deletes.
type entry struct {
	key      []byte
	value    []byte
	hasValue bool
	flags    kv.KeyFlags
}

// undo is a key's value before the first change within one staging level.
type undo struct {
	value    []byte
	hasValue bool
}

// memBuffer is a transaction's write buffer. Writes stay on the client until
// the commit's single Accord decision, so the buffer is the whole of the
// transaction's pending state: there is no prewrite and nothing to resolve.
//
// Staging levels nest. Each records the prior value of every key it changes,
// so Cleanup restores them and Release folds them into the enclosing level.
// Flags are not rolled back, as TiDB expects of its buffers.
type memBuffer struct {
	mu     sync.RWMutex
	tree   *btree.BTreeG[*entry]
	stages []map[string]undo
	size   int
	count  int
}

var _ kv.MemBuffer = (*memBuffer)(nil)

func newMemBuffer() *memBuffer {
	return &memBuffer{tree: btree.NewG(32, func(a, b *entry) bool { return bytes.Compare(a.key, b.key) < 0 })}
}

func (m *memBuffer) find(key []byte) *entry {
	e, _ := m.tree.Get(&entry{key: key})
	return e
}

func (m *memBuffer) entry(key []byte) *entry {
	if e := m.find(key); e != nil {
		return e
	}
	e := &entry{key: append([]byte(nil), key...)}
	m.tree.ReplaceOrInsert(e)
	m.size += len(e.key)
	return e
}

// assign gives e a value (or none), recording the prior value for the
// innermost staging level the first time that level changes the key.
func (m *memBuffer) assign(e *entry, value []byte, hasValue bool) {
	if n := len(m.stages); n > 0 {
		if _, seen := m.stages[n-1][string(e.key)]; !seen {
			m.stages[n-1][string(e.key)] = undo{value: e.value, hasValue: e.hasValue}
		}
	}
	m.size += len(value) - len(e.value)
	if e.hasValue != hasValue {
		if hasValue {
			m.count++
		} else {
			m.count--
		}
	}
	e.value, e.hasValue = value, hasValue
}

func (m *memBuffer) put(key, value []byte, ops ...kv.FlagsOp) error {
	if len(key) == 0 {
		return kv.ErrCannotSetNilValue
	}
	e := m.entry(key)
	m.assign(e, append([]byte{}, value...), true)
	if len(ops) > 0 {
		e.flags = kv.ApplyFlagsOps(e.flags, ops...)
	}
	return nil
}

// Set buffers a put.
func (m *memBuffer) Set(key kv.Key, value []byte) error {
	if len(value) == 0 {
		return kv.ErrCannotSetNilValue
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.put(key, value)
}

// SetWithFlags buffers a put and applies flag operations.
func (m *memBuffer) SetWithFlags(key kv.Key, value []byte, ops ...kv.FlagsOp) error {
	if len(value) == 0 {
		return kv.ErrCannotSetNilValue
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.put(key, value, ops...)
}

// Delete buffers a delete: an empty value.
func (m *memBuffer) Delete(key kv.Key) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.put(key, nil)
}

// DeleteWithFlags buffers a delete and applies flag operations.
func (m *memBuffer) DeleteWithFlags(key kv.Key, ops ...kv.FlagsOp) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.put(key, nil, ops...)
}

// UpdateFlags applies flag operations to a key, buffering it without a value
// when it has none.
func (m *memBuffer) UpdateFlags(key kv.Key, ops ...kv.FlagsOp) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entry(key)
	e.flags = kv.ApplyFlagsOps(e.flags, ops...)
}

// UpdateAssertionFlags is a no-op: Accord's guards decide existence at commit,
// so there are no prewrite assertions to carry.
func (*memBuffer) UpdateAssertionFlags(kv.Key, kv.AssertionOp) {}

// GetFlags returns a key's flags, or kv.ErrNotExist if it is not buffered.
func (m *memBuffer) GetFlags(key kv.Key) (kv.KeyFlags, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if e := m.find(key); e != nil {
		return e.flags, nil
	}
	return 0, kv.ErrNotExist
}

// Get returns a buffered value; an empty value is a buffered delete.
func (m *memBuffer) Get(_ context.Context, key kv.Key, _ ...kv.GetOption) (kv.ValueEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if e := m.find(key); e != nil && e.hasValue {
		return kv.NewValueEntry(e.value, 0), nil
	}
	return kv.ValueEntry{}, kv.ErrNotExist
}

// GetLocal is Get without options: the buffer is always local.
func (m *memBuffer) GetLocal(ctx context.Context, key []byte) ([]byte, error) {
	v, err := m.Get(ctx, key)
	return v.Value, err
}

// BatchGet returns the buffered values among keys.
func (m *memBuffer) BatchGet(ctx context.Context, keys [][]byte, _ ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	out := make(map[string]kv.ValueEntry, len(keys))
	for _, key := range keys {
		if v, err := m.Get(ctx, key); err == nil {
			out[string(key)] = v
		}
	}
	return out, nil
}

// RemoveFromBuffer forgets a key entirely, flags included.
func (m *memBuffer) RemoveFromBuffer(key kv.Key) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.find(key); e != nil {
		if e.hasValue {
			m.count--
		}
		m.size -= len(e.key) + len(e.value)
		m.tree.Delete(e)
		for _, stage := range m.stages {
			delete(stage, string(key))
		}
	}
}

// Staging opens a nested level and returns its handle.
func (m *memBuffer) Staging() kv.StagingHandle {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stages = append(m.stages, map[string]undo{})
	return kv.StagingHandle(len(m.stages))
}

// top resolves a handle to the innermost level; only the innermost level may
// be released or cleaned up.
func (m *memBuffer) top(h kv.StagingHandle) bool {
	n := len(m.stages)
	return n > 0 && (h == kv.LastActiveStagingHandle || int(h) == n)
}

// Release keeps the innermost level's changes, folding its prior values into
// the enclosing level (whose own prior values take precedence).
func (m *memBuffer) Release(h kv.StagingHandle) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.top(h) {
		return
	}
	n := len(m.stages)
	inner := m.stages[n-1]
	m.stages = m.stages[:n-1]
	if n > 1 {
		outer := m.stages[n-2]
		for key, prior := range inner {
			if _, seen := outer[key]; !seen {
				outer[key] = prior
			}
		}
	}
}

// Cleanup discards the innermost level's changes.
func (m *memBuffer) Cleanup(h kv.StagingHandle) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.top(h) {
		return
	}
	n := len(m.stages)
	inner := m.stages[n-1]
	m.stages = m.stages[:n-1]
	for key, prior := range inner {
		e := m.find([]byte(key))
		if e == nil {
			continue
		}
		m.size += len(prior.value) - len(e.value)
		if e.hasValue != prior.hasValue {
			if prior.hasValue {
				m.count++
			} else {
				m.count--
			}
		}
		e.value, e.hasValue = prior.value, prior.hasValue
		if !e.hasValue && e.flags == 0 {
			m.size -= len(e.key)
			m.tree.Delete(e)
		}
	}
}

// InspectStage visits every key the level changed, with its current value.
func (m *memBuffer) InspectStage(h kv.StagingHandle, visit func(kv.Key, kv.KeyFlags, []byte)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	at := int(h) - 1
	if h == kv.LastActiveStagingHandle {
		at = len(m.stages) - 1
	}
	if at < 0 || at >= len(m.stages) {
		return
	}
	for key := range m.stages[at] {
		if e := m.find([]byte(key)); e != nil && e.hasValue {
			visit(e.key, e.flags, e.value)
		}
	}
}

// snapshotValue is a key's value as of the outermost open level: what the
// running statement must not see of its own writes.
func (m *memBuffer) snapshotValue(e *entry) ([]byte, bool) {
	if len(m.stages) > 0 {
		if prior, changed := m.stages[0][string(e.key)]; changed {
			return prior.value, prior.hasValue
		}
	}
	return e.value, e.hasValue
}

type snapshotGetter struct{ m *memBuffer }

func (g snapshotGetter) Get(_ context.Context, key kv.Key, _ ...kv.GetOption) (kv.ValueEntry, error) {
	g.m.mu.RLock()
	defer g.m.mu.RUnlock()
	if e := g.m.find(key); e != nil {
		if value, ok := g.m.snapshotValue(e); ok {
			return kv.NewValueEntry(value, 0), nil
		}
	}
	return kv.ValueEntry{}, kv.ErrNotExist
}

// SnapshotGetter reads the buffer as of the outermost open level.
func (m *memBuffer) SnapshotGetter() kv.Getter { return snapshotGetter{m} }

// SnapshotIter iterates the buffer as of the outermost open level.
func (m *memBuffer) SnapshotIter(k, upperBound kv.Key) kv.Iterator {
	return m.iterate(k, upperBound, false, true)
}

// SnapshotIterReverse iterates it in reverse.
func (m *memBuffer) SnapshotIterReverse(k, lowerBound kv.Key) kv.Iterator {
	return m.iterate(k, lowerBound, true, true)
}

// Iter iterates the buffered values in [k, upperBound), deletes included as
// empty values; an empty upperBound is unbounded.
func (m *memBuffer) Iter(k, upperBound kv.Key) (kv.Iterator, error) {
	return m.iterate(k, upperBound, false, false), nil
}

// IterReverse iterates them in reverse from below k down to lowerBound.
func (m *memBuffer) IterReverse(k, lowerBound kv.Key) (kv.Iterator, error) {
	return m.iterate(k, lowerBound, true, false), nil
}

// iterate copies the range's entries, so a statement that writes while it
// iterates sees a stable view.
func (m *memBuffer) iterate(from, bound kv.Key, reverse, snapshot bool) kv.Iterator {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var rows []row
	visit := func(e *entry) bool {
		value, ok := e.value, e.hasValue
		if snapshot {
			value, ok = m.snapshotValue(e)
		}
		if ok {
			rows = append(rows, row{key: e.key, value: value})
		}
		return true
	}
	if !reverse {
		if len(bound) == 0 {
			m.tree.AscendGreaterOrEqual(&entry{key: from}, visit)
		} else {
			m.tree.AscendRange(&entry{key: from}, &entry{key: bound}, visit)
		}
	} else {
		within := func(e *entry) bool {
			if len(bound) > 0 && bytes.Compare(e.key, bound) < 0 {
				return false
			}
			return visit(e)
		}
		if len(from) == 0 {
			m.tree.Descend(within)
		} else {
			m.tree.DescendLessOrEqual(&entry{key: from}, func(e *entry) bool {
				if bytes.Equal(e.key, from) {
					return true // exclusive upper end
				}
				return within(e)
			})
		}
	}
	return &rowIter{rows: rows}
}

// Len is the number of buffered values (deletes included).
func (m *memBuffer) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

// Size is the bytes of buffered keys and values.
func (m *memBuffer) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

// RLock and RUnlock let callers read several values under one lock.
func (m *memBuffer) RLock()   { m.mu.RLock() }
func (m *memBuffer) RUnlock() { m.mu.RUnlock() }

// rows returns every buffered value in key order, for the commit.
func (m *memBuffer) rows() []row {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]row, 0, m.count)
	m.tree.Ascend(func(e *entry) bool {
		if e.hasValue {
			out = append(out, row{key: e.key, value: e.value})
		}
		return true
	})
	return out
}

// locked returns the keys flagged for locking without a value: reads a
// statement asked to protect (SELECT ... FOR UPDATE), guarded at commit.
func (m *memBuffer) locked() [][]byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out [][]byte
	m.tree.Ascend(func(e *entry) bool {
		if !e.hasValue && e.flags.HasNeedLocked() {
			out = append(out, e.key)
		}
		return true
	})
	return out
}

// presumedAbsent returns the keys written under TiDB's lazy uniqueness check
// (INSERT without reading the key first). Percolator checks them during
// prewrite; here the commit's own Accord decision guards them absent.
func (m *memBuffer) presumedAbsent() [][]byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out [][]byte
	m.tree.Ascend(func(e *entry) bool {
		if e.hasValue && e.flags.HasPresumeKeyNotExists() {
			out = append(out, e.key)
		}
		return true
	})
	return out
}

type row struct {
	key, value []byte
}

// rowIter is a kv.Iterator over a materialized slice.
type rowIter struct {
	rows []row
	at   int
}

func (it *rowIter) Valid() bool { return it.at < len(it.rows) }
func (it *rowIter) Key() kv.Key {
	if !it.Valid() {
		return nil
	}
	return it.rows[it.at].key
}
func (it *rowIter) Value() []byte {
	if !it.Valid() {
		return nil
	}
	return it.rows[it.at].value
}
func (it *rowIter) Next() error {
	it.at++
	return nil
}
func (it *rowIter) Close() {}

// checkpoint copies the buffer's values and flags. Savepoints are taken
// between statements, when no staging level is open.
func (m *memBuffer) checkpoint() []entry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]entry, 0, m.tree.Len())
	m.tree.Ascend(func(e *entry) bool {
		out = append(out, *e)
		return true
	})
	return out
}

// restore replaces the buffer's contents with a checkpoint's.
func (m *memBuffer) restore(saved []entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tree.Clear(false)
	m.stages = nil
	m.size, m.count = 0, 0
	for i := range saved {
		e := saved[i]
		m.tree.ReplaceOrInsert(&e)
		m.size += len(e.key) + len(e.value)
		if e.hasValue {
			m.count++
		}
	}
}
