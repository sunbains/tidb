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

package coord

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Margin is held back from each deadline: md-meta stamps a lease's expiry
// from its own clock, which may lead real time by its skew bound
// (md-server's DkvLease, M ≥ 2·Skew).
const Margin = 500 * time.Millisecond

// Session is an md-meta lease held for this process. Its deadline is the
// send time of the request that set the expiry, plus the TTL, less Margin
// (specs/DkvLease.tla FromSend and Margin), so the process stops trusting
// it before md-meta can expire it (specs/TidbCoord.tla ExpireStopped).
type Session struct {
	c        *Client
	id       int64
	ttl      time.Duration
	deadline atomic.Int64 // unix nanos
	done     chan struct{}
	doneOnce sync.Once
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewSession opens a session and keeps it alive until Close or loss.
func NewSession(ctx context.Context, c *Client, ttl time.Duration) (*Session, error) {
	if ttl <= 2*Margin {
		return nil, errors.New("coord: session ttl must exceed twice the margin")
	}
	sent := time.Now()
	id, granted, err := c.OpenSession(ctx, ttl)
	if err != nil {
		return nil, err
	}
	if id <= 0 || granted <= 2*Margin {
		return nil, errors.New("coord: md-server granted no usable session")
	}
	loop, cancel := context.WithCancel(context.Background())
	s := &Session{c: c, id: id, ttl: granted, done: make(chan struct{}), cancel: cancel}
	s.deadline.Store(sent.Add(granted - Margin).UnixNano())
	s.wg.Add(1)
	go s.keepAlive(loop)
	return s, nil
}

// ID is the session's md-meta lease id.
func (s *Session) ID() int64 { return s.id }

// TTL is the granted TTL.
func (s *Session) TTL() time.Duration { return s.ttl }

// Live reports whether the session's deadline has not passed.
func (s *Session) Live() bool {
	select {
	case <-s.done:
		return false
	default:
	}
	return time.Now().UnixNano() < s.deadline.Load()
}

// Done is closed once the session is lost, expired or closed.
func (s *Session) Done() <-chan struct{} { return s.done }

func (s *Session) lose() { s.doneOnce.Do(func() { close(s.done) }) }

func (s *Session) keepAlive(ctx context.Context) {
	defer s.wg.Done()
	defer s.lose()
	interval := s.ttl / 3
	for {
		deadline := time.Unix(0, s.deadline.Load())
		wait := min(interval, time.Until(deadline))
		if wait <= 0 {
			return
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !time.Now().Before(deadline) {
			return
		}
		sent := time.Now()
		callCtx, cancel := context.WithDeadline(ctx, deadline)
		granted, err := s.c.KeepAlive(callCtx, s.id)
		cancel()
		switch {
		case err == nil && granted > 2*Margin:
			if d := sent.Add(granted - Margin).UnixNano(); d > s.deadline.Load() {
				s.deadline.Store(d)
			}
		case errors.Is(err, ErrSessionNotFound):
			return
		default:
			// Retry until the deadline passes; then the session is lost.
			interval = max(s.ttl/30, 50*time.Millisecond)
			continue
		}
		interval = s.ttl / 3
	}
}

// Close stops renewal and revokes the session; its keys and seats leave.
func (s *Session) Close(ctx context.Context) error {
	s.cancel()
	s.wg.Wait()
	s.lose()
	return s.c.CloseSession(ctx, s.id)
}

// Orphan stops renewal without revoking: the session expires on its own.
func (s *Session) Orphan() {
	s.cancel()
	s.wg.Wait()
	s.lose()
}
