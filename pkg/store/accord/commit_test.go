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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	"github.com/pingcap/tidb/pkg/store/hlcclock"
	"github.com/stretchr/testify/require"
)

type testClock struct{ at atomic.Int64 }

func (c *testClock) now() time.Time { return time.UnixMicro(c.at.Load()) }

func newSession(f *fakeStore) (*session, *testClock) {
	wall := &testClock{}
	wall.at.Store(100)
	return &session{exec: f, client: 7, clock: hlcclock.NewWithWall(wall.now)}, wall
}

// writeTxn buffers puts (a nil value deletes), reads keys first so the
// snapshot holds a token, and commits.
func writeTxn(t *testing.T, s *session, read []string, puts map[string][]byte) (*snapshot, error) {
	ctx := context.Background()
	snap := newSnapshot(s, s.clock.NowMicros())
	for _, k := range read {
		_, err := snap.Get(ctx, kv.Key(k))
		if err != nil && !kv.ErrNotExist.Equal(err) {
			return snap, err
		}
	}
	m := newMemBuffer()
	var first []byte
	for k, v := range puts {
		if v == nil {
			require.NoError(t, m.Delete(kv.Key(k)))
		} else {
			require.NoError(t, m.Set(kv.Key(k), v))
		}
		first = []byte(k)
	}
	position, err := snap.position(ctx, first)
	require.NoError(t, err)
	_, err = commit(ctx, s, planCommit(m.rows(), m.locked(), m.presumedAbsent(), position), hlcclock.FromMicros(snap.label))
	return snap, err
}

func TestSnapshotReadsAtTheLabel(t *testing.T) {
	f := newFakeStore()
	s, _ := newSession(f)
	_, err := writeTxn(t, s, nil, map[string][]byte{"ta": []byte("1"), "tb": []byte("2")})
	require.NoError(t, err)
	old := newSnapshot(s, 50)
	_, err = old.Get(context.Background(), kv.Key("ta"))
	require.True(t, kv.ErrNotExist.Equal(err), "a label below the commit does not see it")

	fresh := newSnapshot(s, s.clock.NowMicros())
	got, err := fresh.BatchGet(context.Background(), []kv.Key{kv.Key("ta"), kv.Key("tc")})
	require.NoError(t, err)
	require.Equal(t, map[string]kv.ValueEntry{"ta": kv.NewValueEntry([]byte("1"), 0)}, got)
	it, err := fresh.Iter(nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"ta=1", "tb=2"}, keys(t, it))
	it, err = fresh.IterReverse(kv.Key("tb"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"ta=1"}, keys(t, it))
	reads := 0
	for _, r := range f.requests {
		if r.At == nil {
			require.NotEmpty(t, r.Writes, "only the commit is not a snapshot read")
			continue
		}
		reads++
		require.Equal(t, uint32(0xffffffff), r.At.Node, "a label covers every node's versions")
		require.Empty(t, r.Writes)
	}
	require.Equal(t, 5, reads)
}

func TestCommitIsOneDecisionAndIsObserved(t *testing.T) {
	f := newFakeStore()
	s, wall := newSession(f)
	f.high = 1_000 // the store's clock is ahead of this process
	_, err := writeTxn(t, s, nil, map[string][]byte{"ta": []byte("1"), "tb": nil})
	require.NoError(t, err)
	last := f.requests[len(f.requests)-1]
	require.Len(t, last.Writes, 2)
	require.Equal(t, wire.Write{Key: []byte("tb")}, last.Writes[1], "an empty value commits as a delete")
	require.Len(t, last.Guards, 2)
	// Read-your-writes: the next label is above executeAt even though the
	// wall clock is behind it.
	wall.at.Store(200)
	require.Greater(t, s.clock.NowMicros(), f.high)
}

func TestConcurrentWritersConflict(t *testing.T) {
	f := newFakeStore()
	s, _ := newSession(f)
	ctx := context.Background()
	first := newSnapshot(s, s.clock.NowMicros())
	second := newSnapshot(s, s.clock.NowMicros())
	pos1, err := first.position(ctx, []byte("tk"))
	require.NoError(t, err)
	pos2, err := second.position(ctx, []byte("tk"))
	require.NoError(t, err)
	put := func(v string) []row { return []row{{key: []byte("tk"), value: []byte(v)}} }
	_, err = commit(ctx, s, planCommit(put("1"), nil, nil, pos1), 1)
	require.NoError(t, err)
	_, err = commit(ctx, s, planCommit(put("2"), nil, nil, pos2), 2)
	require.True(t, kv.ErrWriteConflict.Equal(err), "%v", err)
	require.Equal(t, []byte("1"), f.latest("tk", f.high), "the losing commit wrote nothing")
}

func TestLockedReadAndUniquenessGuards(t *testing.T) {
	f := newFakeStore()
	s, _ := newSession(f)
	ctx := context.Background()
	_, err := writeTxn(t, s, nil, map[string][]byte{"tu": []byte("x")})
	require.NoError(t, err)

	// INSERT under presume-not-exists: the key exists, so the commit fails.
	snap := newSnapshot(s, s.clock.NowMicros())
	pos, err := snap.position(ctx, []byte("tu"))
	require.NoError(t, err)
	m := newMemBuffer()
	require.NoError(t, m.SetWithFlags(kv.Key("tu"), []byte("y"), kv.SetPresumeKeyNotExists))
	_, err = commit(ctx, s, planCommit(m.rows(), m.locked(), m.presumedAbsent(), pos), 1)
	require.True(t, kv.ErrKeyExists.Equal(err), "%v", err)

	// SELECT ... FOR UPDATE on tl, then another writer changes it.
	lock := newSnapshot(s, s.clock.NowMicros())
	pos, err = lock.position(ctx, []byte("tl"))
	require.NoError(t, err)
	_, err = writeTxn(t, s, nil, map[string][]byte{"tl": []byte("other")})
	require.NoError(t, err)
	m = newMemBuffer()
	m.UpdateFlags(kv.Key("tl"), kv.SetNeedLocked)
	require.NoError(t, m.Set(kv.Key("tw"), []byte("w")))
	_, err = commit(ctx, s, planCommit(m.rows(), m.locked(), m.presumedAbsent(), pos), 2)
	require.True(t, kv.ErrWriteConflict.Equal(err), "%v", err)
	require.Contains(t, err.Error(), "LockedKeyChanged")
	require.Nil(t, f.latest("tw", f.high))
}

func TestBlindWriteTakesAPosition(t *testing.T) {
	f := newFakeStore()
	s, _ := newSession(f)
	snap := newSnapshot(s, s.clock.NowMicros())
	pos, err := snap.position(context.Background(), []byte("tz"))
	require.NoError(t, err)
	require.Len(t, pos, wire.SnapshotLen)
	require.NotNil(t, f.requests[0].At, "the position comes from a snapshot read, never built here")
}

func TestRangeReadsPageAtOneLabel(t *testing.T) {
	old := pageRows
	pageRows = 2
	t.Cleanup(func() { pageRows = old })
	ctx := context.Background()
	f := newFakeStore()
	s, _ := newSession(f)
	puts := map[string][]byte{}
	for _, k := range []string{"ta", "tb", "tc", "td", "te"} {
		puts[k] = []byte(k)
	}
	_, err := writeTxn(t, s, nil, puts)
	require.NoError(t, err)
	snap := newSnapshot(s, s.clock.NowMicros())

	// A later commit must not show up in later pages: every page reads at
	// the snapshot's label.
	_, err = writeTxn(t, s, nil, map[string][]byte{"tf": []byte("late"), "ta": nil})
	require.NoError(t, err)

	f.pages = 0
	it, err := snap.Iter(kv.Key("tb"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"tb=tb", "tc=tc", "td=td", "te=te"}, keys(t, it))
	require.Equal(t, 2, f.pages, "two full pages; the second ends the range, so no more")

	it, err = snap.IterReverse(kv.Key("te"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"td=td", "tc=tc", "tb=tb", "ta=ta"}, keys(t, it))

	// A visitor that stops early fetches no further page.
	f.pages = 0
	var seen []string
	err = snap.scan(ctx, nil, nil, false, func(key, _ []byte) error {
		seen = append(seen, string(key))
		if len(seen) == 3 {
			return errStop
		}
		return nil
	})
	require.ErrorIs(t, err, errStop)
	require.Equal(t, []string{"ta", "tb", "tc"}, seen)
	require.Equal(t, 2, f.pages)
}

var errStop = errors.New("stop")
