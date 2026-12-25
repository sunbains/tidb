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
	"encoding/binary"
	"errors"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/store/accord/wire"
)

// fakeStore answers Execute as dist-kv's V3 does, in memory: a snapshot read
// sees versions at or below its label and returns its position as the
// token; a commit is decided at once, at an executeAt above every version
// it overwrites and every label read so far, writing nothing if a guard
// fails (AccordTxn.tla's Read, Commit and Conflict).
type fakeStore struct {
	mu       sync.Mutex
	versions map[string][]version
	high     uint64 // highest executeAt or label seen
	pages    int    // range-read pages served
	floor    uint64 // retention floor: reads below it fail SnapshotTooOld
	requests []*wire.Request
}

type version struct {
	at    uint64
	value []byte // nil: deleted
}

func newFakeStore() *fakeStore { return &fakeStore{versions: map[string][]version{}} }

func token(label uint64) []byte {
	out := make([]byte, wire.SnapshotLen)
	binary.BigEndian.PutUint64(out, label)
	return out
}

func (f *fakeStore) latest(key string, at uint64) []byte {
	var value []byte
	for _, v := range f.versions[key] {
		if v.at <= at {
			value = v.value
		}
	}
	return value
}

func (f *fakeStore) Execute(_ context.Context, r *wire.Request) (*wire.Response, error) {
	if _, err := r.Encode(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, r)
	if r.At != nil {
		at := r.At.HLC
		if at < f.floor {
			return nil, &wire.Error{Code: wire.SnapshotTooOld}
		}
		if at > uint64(time.Now().UnixMicro())+3600_000_000 {
			// dist-kv would wait for closure through it, forever.
			return nil, errors.New("fake: snapshot label from the future")
		}
		f.high = max(f.high, at)
		var rows []wire.Row
		if r.History {
			var versions []wire.Version
			for _, v := range f.versions[string(r.Reads[0].Key)] {
				if v.at <= at {
					versions = append(versions, wire.Version{Commit: wire.Timestamp{HLC: v.at, Node: 1},
						Value: v.value, Deleted: v.value == nil})
				}
			}
			return &wire.Response{Matched: true, Failed: -1, Commit: *r.At, Versions: versions}, nil
		}
		for _, read := range r.Reads {
			if !read.Range {
				if v := f.latest(string(read.Key), at); v != nil {
					rows = append(rows, wire.Row{Key: read.Key, Value: v})
				}
				continue
			}
			var keys []string
			for k := range f.versions {
				if k >= string(read.Key) && (read.End == nil || k < string(read.End)) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			page := read.Page
			if page == nil {
				page = &wire.Page{} // a snapshot range read always pages
			}
			if page.Reverse {
				slices.Reverse(keys)
			}
			limit, budget := int(page.Limit), int(page.Bytes)
			if limit == 0 {
				limit = wire.MaxPageRows
			}
			if budget == 0 {
				budget = wire.MaxPageBytes
			}
			used, more := 0, false
			for _, k := range keys {
				v := f.latest(k, at)
				if v == nil {
					continue
				}
				if page.KeyOnly {
					v = []byte{}
				}
				cost := 16 + len(k) + len(v)
				if len(rows) == limit || (len(rows) > 0 && used+cost > budget) {
					more = true
					break
				}
				used += cost
				rows = append(rows, wire.Row{Key: []byte(k), Value: v})
			}
			f.pages++
			return &wire.Response{Matched: true, Failed: -1, Rows: rows, Snapshot: token(at), More: more}, nil
		}
		return &wire.Response{Matched: true, Failed: -1, Rows: rows, Snapshot: token(at)}, nil
	}
	if len(r.Reads) > 0 {
		return nil, errors.New("fake: serializable reads are not modeled")
	}
	for i, g := range r.Guards {
		key := string(g.Key)
		held := false
		switch {
		case g.Since != nil:
			since := binary.BigEndian.Uint64(g.Since)
			held = true
			for _, v := range f.versions[key] {
				if v.at > since {
					held = false
				}
			}
		case g.Absent:
			held = f.latest(key, f.high) == nil
		default:
			held = bytes.Equal(f.latest(key, f.high), g.Expected)
		}
		if !held {
			return &wire.Response{Failed: i}, nil
		}
	}
	f.high++
	for _, w := range r.Writes {
		f.versions[string(w.Key)] = append(f.versions[string(w.Key)], version{at: f.high, value: w.Value})
	}
	return &wire.Response{Matched: true, Failed: -1, Commit: wire.Timestamp{HLC: f.high, Node: 1}}, nil
}
