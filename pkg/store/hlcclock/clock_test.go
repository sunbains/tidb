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

package hlcclock

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type wall struct{ at atomic.Int64 }

func (w *wall) now() time.Time { return time.UnixMicro(w.at.Load()) }

func TestReadingsIncreaseWhateverTheWallClockDoes(t *testing.T) {
	w := &wall{}
	w.at.Store(1_000_000)
	c := NewWithWall(w.now)
	require.Equal(t, uint64(1_000_000), c.NowMicros())
	// A stalled clock still advances.
	require.Equal(t, uint64(1_000_001), c.NowMicros())
	// A clock stepping back never moves the reading back.
	w.at.Store(500)
	require.Equal(t, uint64(1_000_002), c.NowMicros())
	// A clock moving ahead is followed.
	w.at.Store(2_000_000)
	require.Equal(t, uint64(2_000_000), c.NowMicros())
}

func TestTimestampFormConvertsExactly(t *testing.T) {
	for _, u := range []uint64{0, 1, 999, 1000, 1001, 1_735_084_800_123_456} {
		ts := FromMicros(u)
		require.Equal(t, u, ToMicros(ts))
		require.Equal(t, u/1000, ts>>LogicalBits, "physical part is milliseconds")
		require.Less(t, ts&(1<<LogicalBits-1), uint64(1000))
	}
	// The TiDB form orders as the microseconds do.
	require.Less(t, FromMicros(1999), FromMicros(2000))
	// A foreign logical part saturates within its millisecond.
	require.Equal(t, uint64(7999), ToMicros(7<<LogicalBits|5000))
}

func TestObserveOnlyAdvances(t *testing.T) {
	w := &wall{}
	w.at.Store(10)
	c := NewWithWall(w.now)
	c.ObserveMicros(50_000)
	require.Equal(t, uint64(50_001), c.NowMicros())
	c.ObserveMicros(20_000)
	require.Equal(t, uint64(50_002), c.NowMicros())
	require.Equal(t, FromMicros(50_003), c.Now())
}

func TestConcurrentReadingsAreUnique(t *testing.T) {
	w := &wall{}
	w.at.Store(1)
	c := NewWithWall(w.now)
	const workers, each = 8, 10_000
	var wg sync.WaitGroup
	got := make([][]uint64, workers)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				got[i] = append(got[i], c.NowMicros())
			}
		}()
	}
	wg.Wait()
	seen := make(map[uint64]struct{}, workers*each)
	for _, readings := range got {
		for j, u := range readings {
			if j > 0 {
				require.Greater(t, u, readings[j-1])
			}
			seen[u] = struct{}{}
		}
	}
	require.Len(t, seen, workers*each)
}

func TestRangeIsCheckedBeforeConversion(t *testing.T) {
	require.Less(t, FromMicros(MaxMicros-1), uint64(math.MaxInt64))
	c := New()
	require.Panics(t, func() { c.ObserveMicros(ToMicros(math.MaxUint64)) },
		"a reading past the range would wrap in FromMicros")
	c.ObserveMicros(MaxMicros - 2)
	require.Equal(t, uint64(MaxMicros-1), c.NowMicros())
	require.Panics(t, func() { c.NowMicros() })
}
