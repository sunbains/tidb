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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const testTTL = 1500 * time.Millisecond

func TestSessionKeysLeaveWithSession(t *testing.T) {
	ctx := context.Background()
	f := NewFake()
	c := f.Client()
	s, err := NewSession(ctx, c, testTTL)
	require.NoError(t, err)
	_, applied, err := c.Put(ctx, []byte("v/1"), []byte("1"), WithSession(s.ID()))
	require.NoError(t, err)
	require.True(t, applied)
	entries, _, err := c.Get(ctx, []byte("v/"), true)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, s.ID(), entries[0].Session)

	require.NoError(t, s.Close(ctx))
	require.False(t, s.Live())
	entries, _, err = c.Get(ctx, []byte("v/"), true)
	require.NoError(t, err)
	require.Empty(t, entries, "a closed session's keys leave with it")

	// An ended session binds no key: the caller learns to open another.
	_, _, err = c.Put(ctx, []byte("v/2"), []byte("1"), WithSession(s.ID()))
	require.ErrorIs(t, err, ErrSessionNotFound)
}

func TestGuards(t *testing.T) {
	ctx := context.Background()
	c := NewFake().Client()
	rev, applied, err := c.Put(ctx, []byte("g"), []byte("1"), IfAbsent())
	require.NoError(t, err)
	require.True(t, applied)
	_, applied, err = c.Put(ctx, []byte("g"), []byte("2"), IfAbsent())
	require.NoError(t, err)
	require.False(t, applied)
	_, applied, err = c.Put(ctx, []byte("g"), []byte("2"), IfRevision(rev-1))
	require.NoError(t, err)
	require.False(t, applied)
	_, applied, err = c.Put(ctx, []byte("g"), []byte("2"), IfRevision(rev))
	require.NoError(t, err)
	require.True(t, applied)
	entries, _, err := c.Get(ctx, []byte("g"), false)
	require.NoError(t, err)
	require.Equal(t, "2", string(entries[0].Value))
}

func TestSessionLostOnExpiry(t *testing.T) {
	ctx := context.Background()
	f := NewFake()
	s, err := NewSession(ctx, f.Client(), testTTL)
	require.NoError(t, err)
	require.True(t, s.Live())
	f.Expire(s.ID())
	select {
	case <-s.Done():
	case <-time.After(3 * testTTL):
		t.Fatal("an expired session was not reported lost")
	}
	require.False(t, s.Live())
}

func TestSessionRenewed(t *testing.T) {
	ctx := context.Background()
	f := NewFake()
	s, err := NewSession(ctx, f.Client(), testTTL)
	require.NoError(t, err)
	defer s.Orphan()
	// Past two TTLs, the keep-alive has kept it.
	time.Sleep(2 * testTTL)
	require.True(t, s.Live())
	_, err = f.Client().KeepAlive(ctx, s.ID())
	require.NoError(t, err)
}

func TestWatch(t *testing.T) {
	ctx := context.Background()
	c := NewFake().Client()
	rev, _, err := c.Put(ctx, []byte("w/a"), []byte("1"))
	require.NoError(t, err)
	// Nothing changes: the wait ends empty, before from.
	events, header, err := c.Watch(ctx, []byte("w/"), true, rev+1, 100*time.Millisecond)
	require.NoError(t, err)
	require.Empty(t, events)
	require.Equal(t, rev, header)
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _, _ = c.Put(ctx, []byte("w/b"), []byte("2"))
	}()
	events, _, err = c.Watch(ctx, []byte("w/"), true, rev+1, 5*time.Second)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "w/b", string(events[0].Key))
	require.False(t, events[0].Delete)
}

func TestCampaignAndSeatWatch(t *testing.T) {
	ctx := context.Background()
	f := NewFake()
	c := f.Client()
	s1, err := NewSession(ctx, c, testTTL)
	require.NoError(t, err)
	s2, err := NewSession(ctx, c, testTTL)
	require.NoError(t, err)
	defer s2.Orphan()

	won, leader, err := c.Campaign(ctx, []byte("owner"), s1.ID(), []byte("a"))
	require.NoError(t, err)
	require.True(t, won)
	won, leader2, err := c.Campaign(ctx, []byte("owner"), s2.ID(), []byte("b"))
	require.NoError(t, err)
	require.False(t, won)
	require.Equal(t, s1.ID(), leader2.Session)

	// Seats are not keys: a key watch does not see them.
	events, _, err := c.Watch(ctx, []byte("owner"), false, leader.Revision, 50*time.Millisecond)
	require.NoError(t, err)
	require.Empty(t, events)

	// The candidate sees the seat leave with its holder's session.
	got := make(chan []Event, 1)
	go func() {
		events, _, _ := c.WatchSeat(ctx, []byte("owner"), leader.Revision+1, 5*time.Second)
		got <- events
	}()
	time.Sleep(50 * time.Millisecond)
	f.Expire(s1.ID())
	events = <-got
	require.Len(t, events, 1)
	require.True(t, events[0].Delete)
	won, _, err = c.Campaign(ctx, []byte("owner"), s2.ID(), []byte("b"))
	require.NoError(t, err)
	require.True(t, won)
	// An ended session takes no vacant seat.
	ok, err := c.Resign(ctx, []byte("owner"), s2.ID())
	require.NoError(t, err)
	require.True(t, ok)
	_, _, err = c.Campaign(ctx, []byte("owner"), s1.ID(), []byte("a"))
	require.ErrorIs(t, err, ErrSessionNotFound)
}

func TestFailoverOnUnavailable(t *testing.T) {
	ctx := context.Background()
	down, up := NewFake(), NewFake()
	down.Unavailable = func(string) bool { return true }
	c := NewWithConns([]Conn{down, up})
	c.Backoff = time.Millisecond
	_, applied, err := c.Put(ctx, []byte("k"), []byte("v"))
	require.NoError(t, err)
	require.True(t, applied)
	require.Equal(t, int64(1), up.Revision())
}

func TestFollow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := NewFake().Client()
	_, _, err := c.Put(ctx, []byte("f"), []byte("0"))
	require.NoError(t, err)
	var reset, changes atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Follow(ctx, []byte("f"), false,
			func(entries []Entry, _ int64) {
				if len(entries) == 1 {
					reset.Add(1)
				}
			},
			func(events []Event, _ int64) { changes.Add(int32(len(events))) })
	}()
	require.Eventually(t, func() bool { return reset.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	for i := range 3 {
		_, _, err := c.Put(ctx, []byte("f"), []byte{byte('1' + i)})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return changes.Load() == 3 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	<-done
}

func TestNextNeverSkips(t *testing.T) {
	ev := func(rev int64) Event { return Event{Entry: Entry{Revision: rev}} }
	// One revision group short of the header: resume right after it.
	require.Equal(t, int64(6), Next([]Event{ev(5)}, 9, 3))
	// An empty wait reports from-1: stay.
	require.Equal(t, int64(3), Next(nil, 2, 3))
	// Progress past from with nothing in range: move past the header.
	require.Equal(t, int64(10), Next(nil, 9, 3))
}
