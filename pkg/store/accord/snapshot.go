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
	"errors"
	"math"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	derr "github.com/pingcap/tidb/pkg/store/driver/error"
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
	reply, err := sn.execute(ctx, reads)
	if err != nil {
		return nil, err
	}
	return reply.Rows, nil
}

func (sn *snapshot) execute(ctx context.Context, reads []wire.Read) (*wire.Response, error) {
	r := sn.s.request()
	r.At = sn.at()
	r.Reads = reads
	reply, err := sn.s.exec.Execute(ctx, r)
	if err != nil {
		return nil, sn.failure(err)
	}
	sn.mu.Lock()
	if sn.token == nil && reply.Snapshot != nil {
		sn.token = reply.Snapshot
	}
	sn.mu.Unlock()
	return reply, nil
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

// failure names a read below the retention floor as TiDB names it: the
// snapshot outlived the GC life time. Retrying at the same label cannot help.
func (sn *snapshot) failure(err error) error {
	var e *wire.Error
	if errors.As(err, &e) && e.Code == wire.SnapshotTooOld {
		return derr.ErrTxnAbortedByGC.GenWithStackByArgs(hlcclock.FromMicros(sn.label),
			time.UnixMicro(int64(sn.label)), "<unknown>", "<unknown>")
	}
	return err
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

// pageRows is the row bound of one range-read page; 0 is dist-kv's default
// (wire.MaxPageRows). Tests lower it to exercise resumption.
var pageRows uint32

// pager reads [start, end) at the snapshot's label a page at a time, in key
// order or reverse key order. Every page reads at the same label, so the
// pages concatenate exactly to one read there (dist-kv#530).
type pager struct {
	sn         *snapshot
	start, end []byte // end nil: unbounded
	reverse    bool
	done       bool
}

func (sn *snapshot) pages(start, end []byte, reverse bool) *pager {
	if len(start) == 0 || start[0] == 0 {
		start = firstKey
	}
	if len(end) > 0 && string(end) <= string(start) {
		return &pager{done: true}
	}
	if len(end) == 0 {
		end = nil
	}
	return &pager{sn: sn, start: start, end: end, reverse: reverse}
}

// next returns the next page's rows, or none once the range is done. A page
// can be empty only as the last one.
func (p *pager) next(ctx context.Context) ([]wire.Row, error) {
	if p.done {
		return nil, nil
	}
	reply, err := p.sn.execute(ctx, []wire.Read{{Key: p.start, Range: true, End: p.end,
		Page: &wire.Page{Limit: pageRows, Reverse: p.reverse}}})
	if err != nil {
		return nil, err
	}
	rows := reply.Rows
	switch {
	case !reply.More:
		p.done = true
	case len(rows) == 0:
		return nil, errors.New("dist-kv page has more rows but returned none")
	case p.reverse:
		p.end = rows[len(rows)-1].Key
	default:
		last := rows[len(rows)-1].Key
		p.start = append(append(make([]byte, 0, len(last)+1), last...), 0)
	}
	return rows, nil
}

// scan visits [start, end) in order (descending when reverse) until visit
// returns an error, which scan returns.
func (sn *snapshot) scan(ctx context.Context, start, end []byte, reverse bool, visit func(key, value []byte) error) error {
	p := sn.pages(start, end, reverse)
	for {
		rows, err := p.next(ctx)
		if err != nil {
			return err
		}
		if len(rows) == 0 && p.done {
			return nil
		}
		for _, r := range rows {
			if err := visit(r.Key, r.Value); err != nil {
				return err
			}
		}
		if p.done {
			return nil
		}
	}
}

// pageIter is a kv.Iterator that fetches a page when it runs out.
type pageIter struct {
	ctx  context.Context
	p    *pager
	rows []wire.Row
	at   int
	err  error
}

func newPageIter(ctx context.Context, p *pager) (*pageIter, error) {
	it := &pageIter{ctx: ctx, p: p}
	if err := it.fill(); err != nil {
		return nil, err
	}
	return it, nil
}

func (it *pageIter) fill() error {
	for it.at >= len(it.rows) && !it.p.done {
		rows, err := it.p.next(it.ctx)
		if err != nil {
			return err
		}
		it.rows, it.at = rows, 0
	}
	return nil
}

func (it *pageIter) Valid() bool { return it.at < len(it.rows) }

func (it *pageIter) Key() kv.Key {
	if !it.Valid() {
		return nil
	}
	return it.rows[it.at].Key
}

func (it *pageIter) Value() []byte {
	if !it.Valid() {
		return nil
	}
	return it.rows[it.at].Value
}

func (it *pageIter) Next() error {
	it.at++
	return it.fill()
}

func (*pageIter) Close() {}

// Iter iterates [k, upperBound), a page at a time.
func (sn *snapshot) Iter(k, upperBound kv.Key) (kv.Iterator, error) {
	return newPageIter(context.Background(), sn.pages(k, upperBound, false))
}

// IterReverse iterates [lowerBound, k) from the top, a page at a time.
func (sn *snapshot) IterReverse(k, lowerBound kv.Key) (kv.Iterator, error) {
	return newPageIter(context.Background(), sn.pages(lowerBound, k, true))
}

// SetOption accepts TiDB's read options. Priority, replica-read and
// resource-group options shape TiKV's scheduling and have no V3 meaning;
// snapshot reads are replica-local already.
func (*snapshot) SetOption(int, any) {}
