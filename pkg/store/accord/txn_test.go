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
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	derr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/stretchr/testify/require"
)

func begin(s *session) *txn { return newTxn(s, s.clock.Now()) }

func TestTxnMergesBufferOverSnapshot(t *testing.T) {
	ctx := context.Background()
	f := newFakeStore()
	s, _ := newSession(f)
	seed := begin(s)
	for _, k := range []string{"ta", "tb", "tc"} {
		require.NoError(t, seed.Set(kv.Key(k), []byte("old-"+k)))
	}
	require.NoError(t, seed.Commit(ctx))
	require.NotZero(t, seed.CommitTS())
	require.Greater(t, seed.CommitTS(), seed.StartTS())

	tx := begin(s)
	require.NoError(t, tx.Set(kv.Key("tb"), []byte("new-tb")))
	require.NoError(t, tx.Delete(kv.Key("tc")))
	require.NoError(t, tx.Set(kv.Key("td"), []byte("new-td")))
	_, err := tx.Get(ctx, kv.Key("tc"))
	require.True(t, kv.ErrNotExist.Equal(err), "a buffered delete hides the stored row")
	got, err := tx.Get(ctx, kv.Key("ta"))
	require.NoError(t, err)
	require.Equal(t, "old-ta", string(got.Value))
	batch, err := tx.BatchGet(ctx, []kv.Key{kv.Key("ta"), kv.Key("tb"), kv.Key("tc")})
	require.NoError(t, err)
	require.Len(t, batch, 2)
	require.Equal(t, "new-tb", string(batch["tb"].Value))

	it, err := tx.Iter(kv.Key("ta"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"ta=old-ta", "tb=new-tb", "td=new-td"}, keys(t, it))
	it, err = tx.IterReverse(nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"td=new-td", "tb=new-tb", "ta=old-ta"}, keys(t, it))
	require.NoError(t, tx.Commit(ctx))

	after := begin(s)
	it, err = after.Iter(nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"ta=old-ta", "tb=new-tb", "td=new-td"}, keys(t, it), "the next transaction reads its own session's commit")
}

func TestTxnConflictAndReadOnly(t *testing.T) {
	ctx := context.Background()
	f := newFakeStore()
	s, _ := newSession(f)
	a, b := begin(s), begin(s)
	_, err := a.Get(ctx, kv.Key("tk"))
	require.True(t, kv.ErrNotExist.Equal(err))
	_, err = b.Get(ctx, kv.Key("tk"))
	require.True(t, kv.ErrNotExist.Equal(err))
	require.NoError(t, a.Set(kv.Key("tk"), []byte("a")))
	require.NoError(t, b.Set(kv.Key("tk"), []byte("b")))
	require.NoError(t, a.Commit(ctx))
	err = b.Commit(ctx)
	require.True(t, kv.ErrWriteConflict.Equal(err), "%v", err)
	require.True(t, kv.IsTxnRetryableError(err))
	require.Error(t, b.Commit(ctx), "a decided transaction cannot commit again")

	sent := len(f.requests)
	ro := begin(s)
	_, _ = ro.Get(ctx, kv.Key("tk"))
	require.True(t, ro.IsReadOnly())
	require.NoError(t, ro.Commit(ctx))
	require.Len(t, f.requests, sent+1, "a read-only commit sends nothing")
	require.Zero(t, ro.CommitTS())
}

func TestLockKeysGuardsAtCommit(t *testing.T) {
	ctx := context.Background()
	f := newFakeStore()
	s, _ := newSession(f)
	seed := begin(s)
	require.NoError(t, seed.Set(kv.Key("tl"), []byte("v1")))
	require.NoError(t, seed.Commit(ctx))

	tx := begin(s)
	lockCtx := &kv.LockCtx{ReturnValues: true}
	require.NoError(t, tx.LockKeys(ctx, lockCtx, kv.Key("tl"), kv.Key("tm")))
	require.Equal(t, "v1", string(lockCtx.Values["tl"].Value))
	require.True(t, lockCtx.Values["tl"].Exists)
	require.False(t, lockCtx.Values["tm"].Exists)
	require.False(t, tx.IsReadOnly(), "a locked key makes the commit a decision")

	other := begin(s)
	require.NoError(t, other.Set(kv.Key("tl"), []byte("v2")))
	require.NoError(t, other.Commit(ctx))
	err := tx.Commit(ctx)
	require.True(t, kv.ErrWriteConflict.Equal(err), "%v", err)
}

func TestSavepointRestoresTheBuffer(t *testing.T) {
	ctx := context.Background()
	f := newFakeStore()
	s, _ := newSession(f)
	tx := begin(s)
	require.NoError(t, tx.Set(kv.Key("ta"), []byte("1")))
	sp := tx.GetMemDBCheckpoint()
	require.NoError(t, tx.Set(kv.Key("ta"), []byte("2")))
	require.NoError(t, tx.Set(kv.Key("tb"), []byte("3")))
	tx.RollbackMemDBToCheckpoint(sp)
	require.Equal(t, 1, tx.Len())
	got, err := tx.Get(ctx, kv.Key("ta"))
	require.NoError(t, err)
	require.Equal(t, "1", string(got.Value))
	_, err = tx.Get(ctx, kv.Key("tb"))
	require.True(t, kv.ErrNotExist.Equal(err))
	require.NoError(t, tx.Commit(ctx))
	require.Len(t, f.requests[len(f.requests)-1].Writes, 1)
}

func TestRollbackWritesNothing(t *testing.T) {
	f := newFakeStore()
	s, _ := newSession(f)
	tx := begin(s)
	require.NoError(t, tx.Set(kv.Key("ta"), []byte("1")))
	require.NoError(t, tx.Rollback())
	require.False(t, tx.Valid())
	require.Empty(t, f.requests)
}

func TestTxnAtMaxVersionReadsThePresent(t *testing.T) {
	ctx := context.Background()
	f := newFakeStore()
	s, _ := newSession(f)
	tx := newTxn(s, math.MaxUint64)
	_, err := tx.Get(ctx, kv.Key("ta"))
	require.True(t, kv.ErrNotExist.Equal(err), "%v", err)
	require.Less(t, f.requests[0].At.HLC, uint64(1)<<40, "the latest is the clock's reading, not a label at the end of time")
	require.NoError(t, tx.Set(kv.Key("ta"), []byte("1")))
	require.NoError(t, tx.Commit(ctx))
	require.Less(t, s.clock.NowMicros(), uint64(1)<<40)
}

func TestKeyCommitTSFromHistory(t *testing.T) {
	ctx := context.Background()
	f := newFakeStore()
	st := NewStore(f, 7, "t", nil)
	st.s, _ = newSession(f)
	_, err := st.KeyCommitTS(ctx, kv.Key("mk"), st.s.clock.Now())
	require.Error(t, err, "no version yet")
	var commits []uint64
	for _, v := range []string{"1", "2"} {
		tx := newTxn(st.s, st.s.clock.Now())
		require.NoError(t, tx.Set(kv.Key("mk"), []byte(v)))
		require.NoError(t, tx.Commit(ctx))
		commits = append(commits, tx.CommitTS())
	}
	got, err := st.KeyCommitTS(ctx, kv.Key("mk"), st.s.clock.Now())
	require.NoError(t, err)
	require.Equal(t, commits[1], got, "the newest version")
	got, err = st.KeyCommitTS(ctx, kv.Key("mk"), commits[1]-1)
	require.NoError(t, err)
	require.Equal(t, commits[0], got, "the newest at or below the read timestamp")
	require.True(t, f.requests[len(f.requests)-1].History)
}

func TestReadBelowTheFloorIsTiDBsGCError(t *testing.T) {
	f := newFakeStore()
	s, _ := newSession(f)
	tx := newTxn(s, s.clock.Now())
	f.floor = s.clock.NowMicros()
	_, err := tx.Get(context.Background(), kv.Key("ta"))
	require.True(t, derr.ErrTxnAbortedByGC.Equal(err), "%v", err)
	require.Contains(t, err.Error(), "GC life time is shorter than transaction duration")
	require.False(t, kv.IsTxnRetryableError(err))
	require.False(t, wire.SnapshotTooOld.Retryable(), "never resent at the same label")
}
