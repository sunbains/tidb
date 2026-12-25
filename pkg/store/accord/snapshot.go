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
	"context"
	"math"
	"slices"
	"sync"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	"github.com/pingcap/tidb/pkg/store/hlcclock"
)

// executor runs one V3 Execute to a decided answer (wire.Client.Execute).
type executor interface {
	Execute(ctx context.Context, r *wire.Request) (*wire.Response, error)
}

// session is a process's identity with dist-kv: one client id, and request
// sequences from the process clock, strictly increasing and time-like, as
// dist-kv recommends for its fast path.
type session struct {
	exec   executor
	client uint32
	clock  *hlcclock.Clock
	tenant *uint32
}

func (s *session) request() *wire.Request {
	return &wire.Request{Client: s.client, Sequence: s.clock.NowMicros(), Tenant: s.tenant}
}

// firstKey is the lowest key of the default keyspace: its keys start at 0x01.
var firstKey = []byte{1}

// snapshot reads the store at one label: a replica-local read once a replica
// has closed through the label, with no Accord round. The first reply's
// commit position is kept as the token the commit's guards compare against.
type snapshot struct {
	s     *session
	label uint64 // microseconds
	mu    sync.Mutex
	token []byte
}

var _ kv.Snapshot = (*snapshot)(nil)

func newSnapshot(s *session, label uint64) *snapshot {
	return &snapshot{s: s, label: label}
}

// at is the snapshot timestamp: every version with an HLC at or below the
// label, from any node.
func (sn *snapshot) at() *wire.Timestamp {
	return &wire.Timestamp{HLC: sn.label, Node: math.MaxUint32}
}

func (sn *snapshot) read(ctx context.Context, reads []wire.Read) ([]wire.Row, error) {
	r := sn.s.request()
	r.At = sn.at()
	r.Reads = reads
	reply, err := sn.s.exec.Execute(ctx, r)
	if err != nil {
		return nil, err
	}
	sn.mu.Lock()
	if sn.token == nil && reply.Snapshot != nil {
		sn.token = reply.Snapshot
	}
	sn.mu.Unlock()
	return reply.Rows, nil
}

// position returns the snapshot's token, reading the given key at the label
// when nothing has been read yet (a transaction that writes blindly).
func (sn *snapshot) position(ctx context.Context, key []byte) ([]byte, error) {
	sn.mu.Lock()
	token := sn.token
	sn.mu.Unlock()
	if token != nil {
		return token, nil
	}
	if _, err := sn.read(ctx, []wire.Read{{Key: key}}); err != nil {
		return nil, err
	}
	sn.mu.Lock()
	defer sn.mu.Unlock()
	if sn.token == nil {
		return nil, errNoPosition
	}
	return sn.token, nil
}

// Get reads one key.
func (sn *snapshot) Get(ctx context.Context, key kv.Key, _ ...kv.GetOption) (kv.ValueEntry, error) {
	rows, err := sn.read(ctx, []wire.Read{{Key: key}})
	if err != nil {
		return kv.ValueEntry{}, err
	}
	for _, row := range rows {
		if string(row.Key) == string(key) {
			return kv.NewValueEntry(row.Value, 0), nil
		}
	}
	return kv.ValueEntry{}, kv.ErrNotExist
}

// BatchGet reads several keys in one request.
func (sn *snapshot) BatchGet(ctx context.Context, keys []kv.Key, _ ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	out := make(map[string]kv.ValueEntry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	reads := make([]wire.Read, len(keys))
	for i, key := range keys {
		reads[i] = wire.Read{Key: key}
	}
	rows, err := sn.read(ctx, reads)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[string(row.Key)] = kv.NewValueEntry(row.Value, 0)
	}
	return out, nil
}

// scan reads [start, end); an empty end is unbounded.
func (sn *snapshot) scan(ctx context.Context, start, end []byte) ([]row, error) {
	if len(start) == 0 || start[0] == 0 {
		start = firstKey
	}
	read := wire.Read{Key: start, Range: true}
	if len(end) > 0 {
		if string(end) <= string(start) {
			return nil, nil
		}
		read.End = end
	}
	rows, err := sn.read(ctx, []wire.Read{read})
	if err != nil {
		return nil, err
	}
	out := make([]row, len(rows))
	for i, r := range rows {
		out[i] = row{key: r.Key, value: r.Value}
	}
	return out, nil
}

// Iter iterates [k, upperBound).
func (sn *snapshot) Iter(k, upperBound kv.Key) (kv.Iterator, error) {
	rows, err := sn.scan(context.Background(), k, upperBound)
	if err != nil {
		return nil, err
	}
	return &rowIter{rows: rows}, nil
}

// IterReverse iterates [lowerBound, k) from the top.
func (sn *snapshot) IterReverse(k, lowerBound kv.Key) (kv.Iterator, error) {
	rows, err := sn.scan(context.Background(), lowerBound, k)
	if err != nil {
		return nil, err
	}
	slices.Reverse(rows)
	return &rowIter{rows: rows}, nil
}

// SetOption accepts TiDB's read options. Priority, replica-read and
// resource-group options shape TiKV's scheduling and have no V3 meaning;
// snapshot reads are replica-local already.
func (*snapshot) SetOption(int, any) {}
