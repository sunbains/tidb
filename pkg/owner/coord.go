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
// See the License for the specific language governing permissions and
// limitations under the License.

package owner

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/coord"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// CoordSessionTTL is an owner session's TTL on md-server.
var CoordSessionTTL = 10 * time.Second

// coordManager is a Manager on md-server's coordination service: the seat
// is the election `key`, held by this process's session, valued
// id + "_" + op as with etcd (specs/TidbCoord.tla Campaign, OwnerHeld).
type coordManager struct {
	c      *coord.Client
	id     string
	key    []byte
	prompt string
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	session  *coord.Session
	listener Listener
	loop     context.CancelFunc
	loopDone chan struct{}
	op       OpType

	owner atomic.Bool
}

// NewCoordManager creates a Manager on md-server's coordination service.
func NewCoordManager(ctx context.Context, c *coord.Client, prompt, id, key string) Manager {
	ctx, cancel := context.WithCancel(ctx)
	return &coordManager{c: c, id: id, key: []byte(key), prompt: prompt, ctx: ctx, cancel: cancel}
}

// NewManagerFor is the owner manager for a store: on md-server when the
// store names one, else the mock.
func NewManagerFor(ctx context.Context, store any, prompt, id, key string) (Manager, bool) {
	if c := coord.ForStore(store); c != nil {
		return NewCoordManager(ctx, c, prompt, id, key), true
	}
	return nil, false
}

func (m *coordManager) logger() *zap.Logger {
	return logutil.BgLogger().With(zap.String("owner key", string(m.key)), zap.String("ownerID", m.id),
		zap.String("prompt", m.prompt))
}

func (m *coordManager) ID() string { return m.id }

// IsOwner: this process won the seat and its session's deadline has not
// passed, so md-meta still holds the seat for it.
func (m *coordManager) IsOwner() bool {
	if !m.owner.Load() {
		return false
	}
	m.mu.Lock()
	s := m.session
	m.mu.Unlock()
	return s != nil && s.Live()
}

func (m *coordManager) RetireOwner() { m.retire() }

func (m *coordManager) retire() {
	if m.owner.CompareAndSwap(true, false) {
		m.logger().Info("owner manager retires owner")
		m.mu.Lock()
		l := m.listener
		m.mu.Unlock()
		if l != nil {
			l.OnRetireOwner()
		}
	}
}

func (m *coordManager) become() {
	if m.owner.CompareAndSwap(false, true) {
		m.logger().Info("owner manager gets owner")
		m.mu.Lock()
		l := m.listener
		m.mu.Unlock()
		if l != nil {
			l.OnBecomeOwner()
		}
	}
}

func (m *coordManager) GetOwnerID(ctx context.Context) (string, error) {
	leader, err := m.c.Leader(ctx, m.key)
	if err != nil {
		return "", errors.Trace(err)
	}
	if leader == nil {
		return "", errors.New("no owner")
	}
	id, _ := splitOwnerValues(leader.Value)
	return string(id), nil
}

// OpValue is the owner's op value (GetOwnerOpValue on etcd).
func (m *coordManager) OpValue(ctx context.Context) (OpType, error) {
	leader, err := m.c.Leader(ctx, m.key)
	if err != nil {
		return OpNone, errors.Trace(err)
	}
	if leader == nil {
		return OpNone, errors.New("no owner")
	}
	_, op := splitOwnerValues(leader.Value)
	return op, nil
}

func (m *coordManager) value(op OpType) []byte {
	return joinOwnerValues([]byte(m.id), []byte{byte(op)})
}

func (m *coordManager) SetOwnerOpValue(ctx context.Context, op OpType) error {
	m.mu.Lock()
	s := m.session
	m.mu.Unlock()
	if s == nil || !m.IsOwner() {
		return errors.New("not owner")
	}
	won, _, err := m.c.Campaign(ctx, m.key, s.ID(), m.value(op))
	if err != nil {
		return errors.Trace(err)
	}
	if !won {
		m.retire()
		return errors.New("not owner")
	}
	m.mu.Lock()
	m.op = op
	m.mu.Unlock()
	return nil
}

func (m *coordManager) ensureSession(ctx context.Context) (*coord.Session, error) {
	m.mu.Lock()
	s := m.session
	m.mu.Unlock()
	if s != nil && s.Live() {
		return s, nil
	}
	s, err := coord.NewSession(ctx, m.c, CoordSessionTTL)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.session = s
	m.mu.Unlock()
	return s, nil
}

func (m *coordManager) CampaignOwner(...int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loop != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(m.ctx)
	m.loop, m.loopDone = cancel, make(chan struct{})
	go m.campaignLoop(ctx, m.loopDone)
	return nil
}

func (m *coordManager) campaignLoop(ctx context.Context, done chan struct{}) {
	defer close(done)
	for ctx.Err() == nil {
		s, err := m.ensureSession(ctx)
		if err != nil {
			m.logger().Info("owner session failed, retrying", zap.Error(err))
			coordPause(ctx, time.Second)
			continue
		}
		m.mu.Lock()
		op := m.op
		m.mu.Unlock()
		won, leader, err := m.c.Campaign(ctx, m.key, s.ID(), m.value(op))
		if err != nil {
			coordPause(ctx, 200*time.Millisecond)
			continue
		}
		from := int64(1)
		if leader != nil {
			from = leader.Revision + 1
		}
		if won {
			m.become()
		}
		// Hold, or wait for the seat to change hands, until the session ends.
		m.waitSeat(ctx, s, won, from)
		if won {
			m.retire()
		}
	}
}

// waitSeat returns when the seat leaves this session (holder) or is
// vacated or changes (candidate), or when the session or ctx ends.
func (m *coordManager) waitSeat(ctx context.Context, s *coord.Session, holder bool, from int64) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-s.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	for ctx.Err() == nil {
		events, header, err := m.c.WatchSeat(ctx, m.key, from, coord.FollowWait)
		if err != nil {
			return // compacted or failing: campaign again, which re-reads
		}
		for _, ev := range events {
			if !holder || ev.Delete || ev.Session != s.ID() {
				return
			}
		}
		from = coord.Next(events, header, from)
	}
}

func (m *coordManager) stopLoop() {
	m.mu.Lock()
	cancel, done := m.loop, m.loopDone
	m.loop, m.loopDone = nil, nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// CampaignCancel stops campaigning and ends the session: the seat leaves.
func (m *coordManager) CampaignCancel() {
	m.stopLoop()
	m.retire()
	m.mu.Lock()
	s := m.session
	m.session = nil
	m.mu.Unlock()
	if s != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			m.logger().Warn("close owner session failed", zap.Error(err))
		}
	}
}

// BreakCampaignLoop stops the loop but keeps the session, so a holder
// keeps the seat and wins again when it campaigns again.
func (m *coordManager) BreakCampaignLoop() {
	m.stopLoop()
	m.retire()
}

func (m *coordManager) ResignOwner(ctx context.Context) error {
	m.mu.Lock()
	s := m.session
	m.mu.Unlock()
	if s == nil || !m.owner.Load() {
		return nil
	}
	if _, err := m.c.Resign(ctx, m.key, s.ID()); err != nil {
		return errors.Trace(err)
	}
	m.retire()
	return nil
}

func (m *coordManager) Close() {
	m.CampaignCancel()
	m.cancel()
}

func (m *coordManager) SetListener(listener Listener) {
	m.mu.Lock()
	m.listener = listener
	m.mu.Unlock()
}

// ForceToBeOwner vacates the seat whoever holds it and takes it (upgrade
// only, under the bootstrap's distributed lock).
func (m *coordManager) ForceToBeOwner(ctx context.Context) error {
	s, err := m.ensureSession(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	for ctx.Err() == nil {
		if err := m.c.ForceResign(ctx, m.key, s.ID()); err != nil {
			return errors.Trace(err)
		}
		won, _, err := m.c.Campaign(ctx, m.key, s.ID(), m.value(OpNone))
		if err != nil {
			return errors.Trace(err)
		}
		if won {
			m.become()
			return nil
		}
	}
	return errors.Trace(ctx.Err())
}

func coordPause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
