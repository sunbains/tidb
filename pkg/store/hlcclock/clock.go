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

// Package hlcclock issues TiDB's timestamps from a process-local hybrid
// logical clock instead of a centralized TSO.
//
// A store ordered by Accord (dist-kv) orders conflicting transactions itself,
// so a client needs no central timestamp authority; a central TSO would put a
// single serialization point back in front of a leaderless protocol. The
// clock keeps TSO's encoding (physical milliseconds << 18 | logical), so the
// rest of TiDB and client-go, which decode timestamps that way, is unchanged.
package hlcclock

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/tikv/client-go/v2/oracle"
)

// LogicalBits is the width of the logical counter in a TSO-format timestamp.
const LogicalBits = 18

// Clock is a hybrid logical clock. Every reading is strictly greater than
// every earlier reading and every observed timestamp, whatever the wall clock
// does; when the wall clock stalls or steps back the logical part advances
// (and carries into the physical part, as an HLC does).
type Clock struct {
	last atomic.Uint64
	wall func() time.Time
}

// New returns a clock reading the system wall clock.
func New() *Clock {
	return NewWithWall(time.Now)
}

// NewWithWall returns a clock reading wall, for tests.
func NewWithWall(wall func() time.Time) *Clock {
	return &Clock{wall: wall}
}

// Default is the process's clock. Every store and PD client in one process
// shares it, so their timestamps form a single increasing sequence.
var Default = New()

// Now returns a timestamp above every earlier reading and observation.
func (c *Clock) Now() uint64 {
	wall := oracle.GoTimeToTS(c.wall())
	for {
		last := c.last.Load()
		next := max(wall, last+1)
		if next >= math.MaxInt64 {
			// TiDB treats readTS >= MaxInt64 as invalid; never issue one.
			panic("hlcclock: timestamp space exhausted")
		}
		if c.last.CompareAndSwap(last, next) {
			return next
		}
	}
}

// Observe advances the clock to at least ts, so the next reading follows a
// timestamp learned from elsewhere (a store reply, another process).
func (c *Clock) Observe(ts uint64) {
	for {
		last := c.last.Load()
		if ts <= last || c.last.CompareAndSwap(last, ts) {
			return
		}
	}
}

// Split returns a timestamp's physical and logical parts, as PD returns them.
func Split(ts uint64) (physical, logical int64) {
	return oracle.ExtractPhysical(ts), int64(ts & (1<<LogicalBits - 1))
}
