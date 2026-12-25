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
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/store/hlcclock"
	"github.com/tikv/client-go/v2/oracle"
)

// hlcOracle answers TiDB's timestamp questions from the process clock. There
// is no timestamp service: every reading is local, so there is nothing to
// batch, cache or wait for, and the "low resolution" reading is the reading.
type hlcOracle struct {
	clock    *hlcclock.Clock
	external atomic.Uint64
}

var _ oracle.Oracle = (*hlcOracle)(nil)

func (o *hlcOracle) GetTimestamp(context.Context, *oracle.Option) (uint64, error) {
	return o.clock.Now(), nil
}

type reading uint64

func (r reading) Wait() (uint64, error) { return uint64(r), nil }

func (o *hlcOracle) GetTimestampAsync(context.Context, *oracle.Option) oracle.Future {
	return reading(o.clock.Now())
}

func (o *hlcOracle) GetLowResolutionTimestamp(ctx context.Context, opt *oracle.Option) (uint64, error) {
	return o.GetTimestamp(ctx, opt)
}

func (o *hlcOracle) GetLowResolutionTimestampAsync(ctx context.Context, opt *oracle.Option) oracle.Future {
	return o.GetTimestampAsync(ctx, opt)
}

func (*hlcOracle) SetLowResolutionTimestampUpdateInterval(time.Duration) error { return nil }

// GetStaleTimestamp is the label prevSecond seconds ago. Reads there wait for
// nothing: the store closed through it long ago.
func (o *hlcOracle) GetStaleTimestamp(_ context.Context, _ string, prevSecond uint64) (uint64, error) {
	now := o.clock.NowMicros()
	back := prevSecond * uint64(time.Second/time.Microsecond)
	if back >= now {
		return 0, errors.New("stale read reaches before the clock's epoch")
	}
	return hlcclock.FromMicros(now - back), nil
}

// IsExpired and UntilExpired measure a TTL from a timestamp's physical time.
// Accord leaves no locks, so TiDB asks these only of its own leases.
func (o *hlcOracle) IsExpired(ts, ttl uint64, opt *oracle.Option) bool {
	return o.UntilExpired(ts, ttl, opt) <= 0
}

func (o *hlcOracle) UntilExpired(ts, ttl uint64, _ *oracle.Option) int64 {
	now := int64(hlcclock.ToMicros(o.clock.Now()) / 1000)
	return int64(hlcclock.ToMicros(ts)/1000) + int64(ttl) - now
}

func (*hlcOracle) Close() {}

// The external timestamp (TiCDC's) is process state here until md-server
// carries it for Accord deployments.
func (o *hlcOracle) GetExternalTimestamp(context.Context) (uint64, error) {
	return o.external.Load(), nil
}

func (o *hlcOracle) SetExternalTimestamp(_ context.Context, ts uint64) error {
	for {
		old := o.external.Load()
		if ts <= old {
			return errors.New("external timestamp must increase")
		}
		if o.external.CompareAndSwap(old, ts) {
			return nil
		}
	}
}

// GetAllTSOKeyspaceGroupMinTS is the current reading: there are no TSO
// groups, only clocks.
func (o *hlcOracle) GetAllTSOKeyspaceGroupMinTS(ctx context.Context) (uint64, error) {
	return o.GetTimestamp(ctx, nil)
}

// ValidateReadTS refuses a read timestamp from the future of this process's
// clock: a user-supplied snapshot (tidb_snapshot, AS OF) must name the past.
func (o *hlcOracle) ValidateReadTS(_ context.Context, readTS uint64, isStaleRead bool, _ *oracle.Option) error {
	if readTS == math.MaxUint64 {
		if isStaleRead {
			return oracle.ErrLatestStaleRead{}
		}
		return nil
	}
	if readTS >= math.MaxInt64 {
		return errors.New("read timestamp out of range")
	}
	if now := o.clock.Now(); readTS > now {
		return oracle.ErrFutureTSRead{ReadTS: readTS, CurrentTS: now}
	}
	return nil
}
