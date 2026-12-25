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
	"math"
	"slices"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/hlcclock"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/cophandler"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/lockstore"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv/dbreader"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
)

// label maps a TiDB read timestamp to an HLC label; kv.MaxVersion ("the
// latest") is the clock's current reading.
func label(s *session, ts uint64) uint64 {
	if ts == math.MaxUint64 {
		return s.clock.NowMicros()
	}
	return hlcclock.ToMicros(ts)
}

// copClient runs TiDB's coprocessor requests in this process over dist-kv
// snapshot reads: dist-kv runs no TiDB coprocessor, so the rows come to the
// DAG rather than the DAG to the rows. Every request is one in-process
// evaluation over all its ranges.
type copClient struct {
	kv.RequestTypeSupportedChecker
	s *session
}

var _ kv.Client = (*copClient)(nil)

// Send evaluates the request at once; its response yields one subset.
func (c *copClient) Send(ctx context.Context, req *kv.Request, _ any, _ *kv.ClientSendOption) kv.Response {
	if req.Tp != kv.ReqTypeDAG && req.Tp != kv.ReqTypeAnalyze && req.Tp != kv.ReqTypeChecksum {
		return &copResponse{err: errors.New("dist-kv coprocessor: unsupported request type")}
	}
	var ranges []kv.KeyRange
	if req.KeyRanges != nil {
		ranges = req.KeyRanges.AppendSelfTo(nil)
	}
	slices.SortFunc(ranges, func(a, b kv.KeyRange) int { return bytes.Compare(a.StartKey, b.StartKey) })
	pb := &coprocessor.Request{Context: &kvrpcpb.Context{}, Tp: req.Tp, Data: req.Data, StartTs: req.StartTs}
	for _, r := range ranges {
		pb.Ranges = append(pb.Ranges, &coprocessor.KeyRange{Start: r.StartKey, End: r.EndKey})
	}
	start := time.Now()
	reader := dbreader.NewSourceReader(nil, nil, &copSource{ctx: ctx, s: c.s})
	defer reader.Close()
	resp := cophandler.HandleCopRequest(reader, lockstore.NewMemStore(4096), pb)
	if resp.OtherError != "" {
		return &copResponse{err: errors.New(resp.OtherError)}
	}
	return &copResponse{data: resp.Data, took: time.Since(start)}
}

// copSource reads the committed store for the coprocessor at a request's
// start timestamp. Versions carry no commit timestamp in V3 rows, so rows
// report 0.
type copSource struct {
	ctx context.Context
	s   *session
}

func (src *copSource) Get(key []byte, startTS uint64) ([]byte, uint64, error) {
	v, err := newSnapshot(src.s, label(src.s, startTS)).Get(src.ctx, key)
	if kv.ErrNotExist.Equal(err) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	value, err := newFormatRow(key, v.Value)
	return value, 0, err
}

// newFormatRow gives the coprocessor a record row in rowcodec's format.
// TiDB still writes some rows (bootstrap's system tables among them) in the
// old datum format; dist-kv keeps the bytes TiDB wrote, TiDB's own reads
// decode either format, and only the coprocessor needs the new one, so the
// conversion happens here, on the way in, as unistore does on its writes.
func newFormatRow(key, value []byte) ([]byte, error) {
	if !rowcodec.IsRowKey(key) || len(value) == 0 || rowcodec.IsNewFormat(value) {
		return value, nil
	}
	var (
		colIDs []int64
		datums []types.Datum
	)
	for old := value; len(old) > 1; {
		var id, d types.Datum
		var err error
		if old, id, err = codec.DecodeOne(old); err != nil {
			return nil, err
		}
		if old, d, err = codec.DecodeOne(old); err != nil {
			return nil, err
		}
		colIDs = append(colIDs, id.GetInt64())
		datums = append(datums, d)
	}
	var encoder rowcodec.Encoder
	return encoder.Encode(time.UTC, colIDs, datums, nil, nil)
}

func (src *copSource) Scan(start, end []byte, startTS uint64, reverse bool, visit func(key, value []byte, commitTS uint64) error) error {
	rows, err := newSnapshot(src.s, label(src.s, startTS)).scan(src.ctx, start, end)
	if err != nil {
		return err
	}
	if reverse {
		slices.Reverse(rows)
	}
	for _, r := range rows {
		value, err := newFormatRow(r.key, r.value)
		if err != nil {
			return err
		}
		if err := visit(r.key, value, 0); err != nil {
			return err
		}
	}
	return nil
}

type copResponse struct {
	data []byte
	took time.Duration
	err  error
	sent bool
}

func (r *copResponse) Next(context.Context) (kv.ResultSubset, error) {
	if r.err != nil {
		return nil, r.err
	}
	if r.sent {
		return nil, nil
	}
	r.sent = true
	return &copResult{data: r.data, took: r.took}, nil
}

func (*copResponse) Close() error { return nil }

type copResult struct {
	data []byte
	took time.Duration
}

func (r *copResult) GetData() []byte         { return r.data }
func (*copResult) GetStartKey() kv.Key       { return nil }
func (r *copResult) MemSize() int64          { return int64(len(r.data)) }
func (r *copResult) RespTime() time.Duration { return r.took }
