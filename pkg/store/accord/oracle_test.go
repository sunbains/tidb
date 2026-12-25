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

	"github.com/pingcap/tidb/pkg/store/hlcclock"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestOracleReadsTheProcessClock(t *testing.T) {
	ctx := context.Background()
	wall := &testClock{}
	wall.at.Store(5_000_000_000)
	o := &hlcOracle{clock: hlcclock.NewWithWall(wall.now)}
	a, err := o.GetTimestamp(ctx, nil)
	require.NoError(t, err)
	b, err := o.GetTimestampAsync(ctx, nil).Wait()
	require.NoError(t, err)
	c, err := o.GetLowResolutionTimestamp(ctx, nil)
	require.NoError(t, err)
	require.Less(t, a, b, "readings strictly increase on a frozen wall clock")
	require.Less(t, b, c)

	stale, err := o.GetStaleTimestamp(ctx, oracle.GlobalTxnScope, 3)
	require.NoError(t, err)
	require.InDelta(t, float64(hlcclock.ToMicros(c)-3_000_000), float64(hlcclock.ToMicros(stale)), 10)
	_, err = o.GetStaleTimestamp(ctx, oracle.GlobalTxnScope, 1<<40)
	require.Error(t, err)

	// A 1 s TTL from now expires after the wall moves 1 s on.
	now, _ := o.GetTimestamp(ctx, nil)
	require.False(t, o.IsExpired(now, 1000, nil))
	wall.at.Add(1_000_001)
	require.True(t, o.IsExpired(now, 1000, nil))
}

func TestOracleValidatesReadTimestamps(t *testing.T) {
	ctx := context.Background()
	wall := &testClock{}
	wall.at.Store(5_000_000_000)
	o := &hlcOracle{clock: hlcclock.NewWithWall(wall.now)}
	now, _ := o.GetTimestamp(ctx, nil)
	require.NoError(t, o.ValidateReadTS(ctx, now-1, false, nil))
	require.NoError(t, o.ValidateReadTS(ctx, math.MaxUint64, false, nil))
	require.ErrorAs(t, o.ValidateReadTS(ctx, math.MaxUint64, true, nil), &oracle.ErrLatestStaleRead{})
	var future oracle.ErrFutureTSRead
	require.ErrorAs(t, o.ValidateReadTS(ctx, now+hlcclock.FromMicros(1_000_000), false, nil), &future)

	require.NoError(t, o.SetExternalTimestamp(ctx, 10))
	require.Error(t, o.SetExternalTimestamp(ctx, 10), "the external timestamp only increases")
	ext, _ := o.GetExternalTimestamp(ctx)
	require.Equal(t, uint64(10), ext)
}
