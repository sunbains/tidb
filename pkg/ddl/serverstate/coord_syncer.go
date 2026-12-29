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

package serverstate

import (
	"context"
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/coord"
	clientv3 "go.etcd.io/etcd/client/v3"
	atomicutil "go.uber.org/atomic"
)

// coordSyncer keeps the cluster's global state in one md-server key and
// follows it, as etcdSyncer does with etcd.
type coordSyncer struct {
	c     *coord.Client
	path  []byte
	state *atomicutil.Pointer[StateInfo]
	ch    chan clientv3.WatchResponse

	mu     sync.Mutex
	cancel context.CancelFunc
}

// NewCoordSyncer creates a Syncer on md-server's coordination service.
func NewCoordSyncer(c *coord.Client, path string) Syncer {
	return &coordSyncer{
		c:     c,
		path:  []byte(path),
		state: atomicutil.NewPointer(NewStateInfo(StateNormalRunning)),
		ch:    make(chan clientv3.WatchResponse, 1),
	}
}

func (s *coordSyncer) Init(ctx context.Context) error {
	if _, err := s.GetGlobalState(ctx); err != nil {
		return errors.Trace(err)
	}
	s.Rewatch(ctx)
	return nil
}

func (s *coordSyncer) decode(entries []coord.Entry) {
	state := &StateInfo{}
	if len(entries) == 1 {
		if err := state.Unmarshal(entries[0].Value); err != nil {
			return
		}
	}
	s.state.Store(state)
}

func (s *coordSyncer) GetGlobalState(ctx context.Context) (*StateInfo, error) {
	entries, _, err := s.c.Get(ctx, s.path, false)
	if err != nil {
		return nil, errors.Trace(err)
	}
	s.decode(entries)
	return s.state.Load(), nil
}

func (s *coordSyncer) UpdateGlobalState(ctx context.Context, stateInfo *StateInfo) error {
	buf, err := stateInfo.Marshal()
	if err != nil {
		return err
	}
	_, _, err = s.c.Put(ctx, s.path, buf)
	return errors.Trace(err)
}

func (s *coordSyncer) IsUpgradingState() bool { return s.state.Load().State == StateUpgrading }

func (s *coordSyncer) WatchChan() clientv3.WatchChan { return s.ch }

// Rewatch follows the key: each change updates the state and wakes the
// job scheduler.
func (s *coordSyncer) Rewatch(context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	notify := func() {
		select {
		case s.ch <- clientv3.WatchResponse{}:
		default:
		}
	}
	go s.c.Follow(ctx, s.path, false,
		func(entries []coord.Entry, _ int64) { s.decode(entries) },
		func(events []coord.Event, _ int64) {
			last := events[len(events)-1]
			if last.Delete {
				s.decode(nil)
			} else {
				s.decode([]coord.Entry{last.Entry})
			}
			notify()
		})
}
