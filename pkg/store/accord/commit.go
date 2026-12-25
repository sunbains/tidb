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
	"encoding/hex"
	"errors"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	"github.com/pingcap/tidb/pkg/store/hlcclock"
)

var errNoPosition = errors.New("dist-kv snapshot read returned no commit position")

// guardKind says why a commit guards a key, to name the failure.
type guardKind uint8

const (
	guardWritten guardKind = iota // snapshot isolation on a written key
	guardLocked                   // SELECT ... FOR UPDATE on a read key
	guardAbsent                   // INSERT's uniqueness: the key must not exist
)

// plan is one commit: every buffered write, and the guards that decide it in
// the same Accord transaction (AccordTxn.tla, Commit and Conflict).
type plan struct {
	writes []wire.Write
	guards []wire.Guard
	kinds  []guardKind
}

// planCommit builds the commit of rows (a buffer's values, deletes as empty
// values) against the snapshot position token:
//   - every written key and every key locked for update is guarded unchanged
//     since the token: snapshot isolation without locks;
//   - every key written under the presume-not-exists flag is also guarded
//     absent, decided at executeAt rather than at prewrite.
func planCommit(rows []row, locked, absent [][]byte, token []byte) *plan {
	p := &plan{
		writes: make([]wire.Write, 0, len(rows)),
		guards: make([]wire.Guard, 0, len(rows)+len(locked)+len(absent)),
	}
	for _, r := range rows {
		w := wire.Write{Key: r.key}
		if len(r.value) > 0 {
			w.Value = r.value
		}
		p.writes = append(p.writes, w)
		p.guard(wire.Guard{Key: r.key, Since: token}, guardWritten)
	}
	for _, key := range locked {
		p.guard(wire.Guard{Key: key, Since: token}, guardLocked)
	}
	for _, key := range absent {
		p.guard(wire.Guard{Key: key, Absent: true}, guardAbsent)
	}
	return p
}

func (p *plan) guard(g wire.Guard, kind guardKind) {
	p.guards = append(p.guards, g)
	p.kinds = append(p.kinds, kind)
}

// commitResult is a decided commit: its executeAt, or the guard that
// refused it.
type commitResult struct {
	executeAt uint64 // microseconds
	failedKey []byte
}

// commit sends the plan as one Execute. The reply's commit timestamp is the
// version every write took; a failed guard means nothing was written.
func commit(ctx context.Context, s *session, p *plan, startTS uint64) (*commitResult, error) {
	r := s.request()
	r.Writes = p.writes
	r.Guards = p.guards
	reply, err := s.exec.Execute(ctx, r)
	if err != nil {
		return nil, err
	}
	if !reply.Matched {
		if reply.Failed < 0 || reply.Failed >= len(p.guards) {
			return nil, errors.New("dist-kv commit refused without naming a guard")
		}
		g := p.guards[reply.Failed]
		return &commitResult{failedKey: g.Key}, guardFailure(g, p.kinds[reply.Failed], startTS)
	}
	if reply.Commit.HLC >= hlcclock.MaxMicros {
		return nil, errors.New("dist-kv commit timestamp is beyond the HLC range")
	}
	s.clock.ObserveMicros(reply.Commit.HLC)
	return &commitResult{executeAt: reply.Commit.HLC}, nil
}

func guardFailure(g wire.Guard, kind guardKind, startTS uint64) error {
	key := hex.EncodeToString(g.Key)
	switch kind {
	case guardAbsent:
		return kv.ErrKeyExists.FastGenByArgs(key, "?")
	case guardLocked:
		return kv.ErrWriteConflict.FastGenByArgs(startTS, 0, 0, "", key, "", "", "LockedKeyChanged")
	default:
		return kv.ErrWriteConflict.FastGenByArgs(startTS, 0, 0, "", key, "", "", "Optimistic")
	}
}
