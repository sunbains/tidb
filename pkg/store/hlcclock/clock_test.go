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
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/pkg/caller"
)

type wall struct{ at atomic.Int64 }

func (w *wall) now() time.Time { return time.UnixMilli(w.at.Load()) }

func TestReadingsIncreaseWhateverTheWallClockDoes(t *testing.T) {
	w := &wall{}
	w.at.Store(1_000)
	c := NewWithWall(w.now)
	first := c.Now()
	require.Equal(t, oracle.ComposeTS(1_000, 0), first)
	// A stalled clock advances the logical part.
	require.Equal(t, first+1, c.Now())
	// A clock stepping back never moves the reading back.
	w.at.Store(500)
	require.Equal(t, first+2, c.Now())
	// A clock moving ahead resets the logical part.
	w.at.Store(2_000)
	require.Equal(t, oracle.ComposeTS(2_000, 0), c.Now())
}

func TestLogicalOverflowCarriesIntoPhysical(t *testing.T) {
	w := &wall{}
	w.at.Store(7)
	c := NewWithWall(w.now)
	c.Observe(oracle.ComposeTS(7, 1<<LogicalBits-1))
	physical, logical := Split(c.Now())
	require.Equal(t, int64(8), physical)
	require.Equal(t, int64(0), logical)
}

func TestObserveOnlyAdvances(t *testing.T) {
	w := &wall{}
	w.at.Store(10)
	c := NewWithWall(w.now)
	c.Observe(oracle.ComposeTS(50, 3))
	require.Equal(t, oracle.ComposeTS(50, 4), c.Now())
	c.Observe(oracle.ComposeTS(20, 0))
	require.Equal(t, oracle.ComposeTS(50, 5), c.Now())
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
				got[i] = append(got[i], c.Now())
			}
		}()
	}
	wg.Wait()
	seen := make(map[uint64]struct{}, workers*each)
	for _, readings := range got {
		for j, ts := range readings {
			if j > 0 {
				require.Greater(t, ts, readings[j-1])
			}
			seen[ts] = struct{}{}
		}
	}
	require.Len(t, seen, workers*each)
}

// stub is a PD client whose timestamp methods must never be reached.
type stub struct {
	pd.Client
	component caller.Component
}

func (s *stub) WithCallerComponent(component caller.Component) pd.Client {
	return &stub{component: component}
}

func TestClientAnswersTimestampsFromTheClock(t *testing.T) {
	w := &wall{}
	w.at.Store(100)
	clock := NewWithWall(w.now)
	cli := Wrap(&stub{}, clock)
	ctx := context.Background()
	p, l, err := cli.GetTS(ctx)
	require.NoError(t, err)
	require.Equal(t, [2]int64{100, 0}, [2]int64{p, l})
	p, l, err = cli.GetTSAsync(ctx).Wait()
	require.NoError(t, err)
	require.Equal(t, [2]int64{100, 1}, [2]int64{p, l})
	p, l, err = cli.GetMinTS(ctx)
	require.NoError(t, err)
	require.Equal(t, [2]int64{100, 2}, [2]int64{p, l})
	p, l, err = cli.GetLocalTSAsync(ctx, "dc").Wait()
	require.NoError(t, err)
	require.Equal(t, [2]int64{100, 3}, [2]int64{p, l})
	// A derived client keeps the clock and the inner component.
	derived := cli.WithCallerComponent("oracle")
	require.Equal(t, caller.Component("oracle"), derived.(*client).Client.(*stub).component)
	p, l, err = derived.GetLocalTS(ctx, "dc")
	require.NoError(t, err)
	require.Equal(t, [2]int64{100, 4}, [2]int64{p, l})
}
