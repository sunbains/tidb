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
// logical clock. Accord (dist-kv) orders transactions itself, so no central
// timestamp service exists: a client labels its snapshots from its own clock
// and the store answers once its replicas have closed through the label.
//
// The clock counts microseconds, the unit of dist-kv's HLC. A reading u is
// written in TiDB's timestamp form as (u / 1000) << 18 | u % 1000: the
// physical part stays milliseconds, so TiDB code that decodes timestamps
// (GC lifetimes, TIDB_PARSE_TSO) is unchanged, and the logical part stays
// below 1000, so the two forms convert exactly.
package hlcclock

import (
	"math"
	"sync/atomic"
	"time"
)

const (
	// LogicalBits is the width of the logical part of a TiDB timestamp.
	LogicalBits    = 18
	microsPerMilli = 1000
)

// Clock is a hybrid logical clock in microseconds. Every reading is strictly
// greater than every earlier reading and every observed timestamp, whatever
// the wall clock does.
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

// Default is the process's clock: every store in one process shares it.
var Default = New()

// NowMicros returns a reading above every earlier reading and observation.
func (c *Clock) NowMicros() uint64 {
	wall := uint64(max(c.wall().UnixMicro(), 0))
	for {
		last := c.last.Load()
		next := max(wall, last+1)
		if next >= MaxMicros {
			panic("hlcclock: timestamp space exhausted")
		}
		if c.last.CompareAndSwap(last, next) {
			return next
		}
	}
}

// Now returns NowMicros in TiDB's timestamp form.
func (c *Clock) Now() uint64 {
	return FromMicros(c.NowMicros())
}

// ObserveMicros advances the clock to at least u, so that the next reading
// follows a timestamp learned from the store (a commit's executeAt).
func (c *Clock) ObserveMicros(u uint64) {
	if u >= MaxMicros {
		panic("hlcclock: observed a timestamp beyond the clock's range")
	}
	for {
		last := c.last.Load()
		if u <= last || c.last.CompareAndSwap(last, u) {
			return
		}
	}
}

// MaxMicros bounds readings: FromMicros of anything below it is below
// math.MaxInt64, the largest timestamp TiDB accepts. Checking the reading
// rather than its conversion matters, since the conversion wraps.
const MaxMicros = (math.MaxInt64 >> LogicalBits) * microsPerMilli

// FromMicros writes a microsecond reading in TiDB's timestamp form.
func FromMicros(u uint64) uint64 {
	return (u/microsPerMilli)<<LogicalBits | u%microsPerMilli
}

// ToMicros reads a TiDB timestamp as microseconds. Timestamps this clock
// issued convert exactly; a foreign one with a logical part of 1000 or more
// (user input such as tidb_snapshot) saturates within its millisecond.
func ToMicros(ts uint64) uint64 {
	logical := min(ts&(1<<LogicalBits-1), microsPerMilli-1)
	return (ts>>LogicalBits)*microsPerMilli + logical
}
