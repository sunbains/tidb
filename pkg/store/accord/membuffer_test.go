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
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/stretchr/testify/require"
)

func value(t *testing.T, g kv.Getter, key string) (string, bool) {
	v, err := g.Get(context.Background(), kv.Key(key))
	if kv.ErrNotExist.Equal(err) {
		return "", false
	}
	require.NoError(t, err)
	return string(v.Value), true
}

func keys(t *testing.T, it kv.Iterator) []string {
	var out []string
	for it.Valid() {
		out = append(out, string(it.Key())+"="+string(it.Value()))
		require.NoError(t, it.Next())
	}
	it.Close()
	return out
}

func TestBufferPutDeleteAndCounts(t *testing.T) {
	m := newMemBuffer()
	require.Error(t, m.Set(kv.Key("a"), nil), "an empty put is a delete, not a value")
	require.NoError(t, m.Set(kv.Key("a"), []byte("1")))
	require.NoError(t, m.Delete(kv.Key("b")))
	got, ok := value(t, m, "a")
	require.True(t, ok)
	require.Equal(t, "1", got)
	got, ok = value(t, m, "b")
	require.True(t, ok, "a buffered delete is an empty value")
	require.Equal(t, "", got)
	_, ok = value(t, m, "c")
	require.False(t, ok)
	require.Equal(t, 2, m.Len())
	require.Equal(t, len("a1b"), m.Size())
	m.RemoveFromBuffer(kv.Key("a"))
	require.Equal(t, 1, m.Len())
	require.Equal(t, len("b"), m.Size())
}

func TestStagingCleanupRestoresAndReleaseKeeps(t *testing.T) {
	m := newMemBuffer()
	require.NoError(t, m.Set(kv.Key("a"), []byte("1")))
	outer := m.Staging()
	require.NoError(t, m.Set(kv.Key("a"), []byte("2")))
	inner := m.Staging()
	require.NoError(t, m.Set(kv.Key("a"), []byte("3")))
	require.NoError(t, m.Set(kv.Key("b"), []byte("x")))
	m.UpdateFlags(kv.Key("b"), kv.SetPresumeKeyNotExists)
	m.Cleanup(inner)
	got, _ := value(t, m, "a")
	require.Equal(t, "2", got)
	_, ok := value(t, m, "b")
	require.False(t, ok)
	flags, err := m.GetFlags(kv.Key("b"))
	require.NoError(t, err, "flags are not rolled back")
	require.True(t, flags.HasPresumeKeyNotExists())

	inner = m.Staging()
	require.NoError(t, m.Set(kv.Key("c"), []byte("y")))
	m.Release(inner)
	m.Cleanup(outer)
	got, _ = value(t, m, "a")
	require.Equal(t, "1", got, "a released level's changes belong to the enclosing level")
	_, ok = value(t, m, "c")
	require.False(t, ok)
	require.Equal(t, 1, m.Len())
}

func TestOnlyTheInnermostLevelMoves(t *testing.T) {
	m := newMemBuffer()
	outer := m.Staging()
	m.Staging()
	require.NoError(t, m.Set(kv.Key("a"), []byte("1")))
	m.Cleanup(outer) // not the innermost: ignored
	_, ok := value(t, m, "a")
	require.True(t, ok)
	m.Cleanup(kv.LastActiveStagingHandle)
	_, ok = value(t, m, "a")
	require.False(t, ok)
}

func TestSnapshotViewIsTheOutermostLevel(t *testing.T) {
	m := newMemBuffer()
	require.NoError(t, m.Set(kv.Key("a"), []byte("1")))
	h := m.Staging()
	require.NoError(t, m.Set(kv.Key("a"), []byte("2")))
	require.NoError(t, m.Set(kv.Key("b"), []byte("3")))
	got, _ := value(t, m.SnapshotGetter(), "a")
	require.Equal(t, "1", got)
	_, ok := value(t, m.SnapshotGetter(), "b")
	require.False(t, ok)
	require.Equal(t, []string{"a=1"}, keys(t, m.SnapshotIter(nil, nil)))
	m.Release(h)
	require.Equal(t, []string{"a=2", "b=3"}, keys(t, m.SnapshotIter(nil, nil)))
}

func TestIterationBounds(t *testing.T) {
	m := newMemBuffer()
	for _, k := range []string{"a", "b", "c", "d"} {
		require.NoError(t, m.Set(kv.Key(k), []byte(k)))
	}
	require.NoError(t, m.Delete(kv.Key("c")))
	it, _ := m.Iter(kv.Key("b"), kv.Key("d"))
	require.Equal(t, []string{"b=b", "c="}, keys(t, it))
	it, _ = m.Iter(kv.Key("b"), nil)
	require.Equal(t, []string{"b=b", "c=", "d=d"}, keys(t, it))
	it, _ = m.IterReverse(kv.Key("d"), kv.Key("b"))
	require.Equal(t, []string{"c=", "b=b"}, keys(t, it), "the reverse start is exclusive")
	it, _ = m.IterReverse(nil, nil)
	require.Equal(t, []string{"d=d", "c=", "b=b", "a=a"}, keys(t, it))
}

func TestInspectStageAndCommitViews(t *testing.T) {
	m := newMemBuffer()
	require.NoError(t, m.Set(kv.Key("a"), []byte("1")))
	h := m.Staging()
	require.NoError(t, m.Set(kv.Key("b"), []byte("2")))
	m.UpdateFlags(kv.Key("l"), kv.SetPresumeKeyNotExists)
	var seen []string
	m.InspectStage(h, func(k kv.Key, _ kv.KeyFlags, v []byte) { seen = append(seen, string(k)+"="+string(v)) })
	require.Equal(t, []string{"b=2"}, seen)
	m.Release(h)
	require.Equal(t, []row{{[]byte("a"), []byte("1")}, {[]byte("b"), []byte("2")}}, m.rows())
	require.Empty(t, m.locked(), "presume-not-exists is not a lock request")
	m.UpdateFlags(kv.Key("l"), kv.SetNeedLocked)
	require.Equal(t, [][]byte{[]byte("l")}, m.locked())
	require.NoError(t, m.SetWithFlags(kv.Key("u"), []byte("v"), kv.SetPresumeKeyNotExists))
	require.Equal(t, [][]byte{[]byte("u")}, m.presumedAbsent())
}
