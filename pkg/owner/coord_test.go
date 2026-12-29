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
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/coord"
	"github.com/stretchr/testify/require"
)

func coordOwners(ms []Manager) (n int, at int) {
	at = -1
	for i, m := range ms {
		if m.IsOwner() {
			n++
			at = i
		}
	}
	return n, at
}

// Two TiDBs campaign: one owns (Elected); when its session ends, the other
// takes over (Released, then Elected); at no sampled moment do both own
// while the sessions run their course (OwnerHeld).
func TestCoordOwnerFailover(t *testing.T) {
	old := CoordSessionTTL
	CoordSessionTTL = 1500 * time.Millisecond
	oldWait := coord.FollowWait
	coord.FollowWait = 200 * time.Millisecond
	defer func() { CoordSessionTTL, coord.FollowWait = old, oldWait }()

	ctx := context.Background()
	f := coord.NewFake()
	ms := []Manager{
		NewCoordManager(ctx, f.Client(), "test", "a", "/owner/test"),
		NewCoordManager(ctx, f.Client(), "test", "b", "/owner/test"),
	}
	for _, m := range ms {
		require.NoError(t, m.CampaignOwner())
	}
	var first int
	require.Eventually(t, func() bool {
		n, at := coordOwners(ms)
		first = at
		return n == 1
	}, 5*time.Second, 10*time.Millisecond)
	id, err := ms[1-first].GetOwnerID(ctx)
	require.NoError(t, err)
	require.Equal(t, ms[first].ID(), id)
	for range 20 {
		n, _ := coordOwners(ms)
		require.LessOrEqual(t, n, 1)
		time.Sleep(10 * time.Millisecond)
	}

	// The owner's session expires on md-meta (a crash, or a partition).
	f.Expire(ms[first].(*coordManager).session.ID())
	require.Eventually(t, func() bool {
		n, at := coordOwners(ms)
		return n == 1 && at == 1-first
	}, 10*time.Second, 10*time.Millisecond)

	// The old owner campaigns again with a new session and stays a candidate.
	for range 20 {
		n, at := coordOwners(ms)
		require.Equal(t, 1, n)
		require.Equal(t, 1-first, at)
		time.Sleep(10 * time.Millisecond)
	}
	for _, m := range ms {
		m.Close()
	}
}

// ResignOwner starts a new election; CampaignCancel hands the seat over;
// ForceToBeOwner takes it whoever holds it.
func TestCoordOwnerResign(t *testing.T) {
	old := CoordSessionTTL
	CoordSessionTTL = 1500 * time.Millisecond
	oldWait := coord.FollowWait
	coord.FollowWait = 200 * time.Millisecond
	defer func() { CoordSessionTTL, coord.FollowWait = old, oldWait }()

	ctx := context.Background()
	f := coord.NewFake()
	a := NewCoordManager(ctx, f.Client(), "test", "a", "/owner/r")
	require.NoError(t, a.CampaignOwner())
	require.Eventually(t, a.IsOwner, 5*time.Second, 10*time.Millisecond)
	b := NewCoordManager(ctx, f.Client(), "test", "b", "/owner/r")
	require.NoError(t, b.CampaignOwner())
	require.NoError(t, a.ResignOwner(ctx))
	// Either may win the new election, but only one owns.
	ms := []Manager{a, b}
	require.Eventually(t, func() bool { n, _ := coordOwners(ms); return n == 1 }, 5*time.Second, 10*time.Millisecond)
	_, at := coordOwners(ms)
	ms[at].CampaignCancel()
	require.Eventually(t, ms[1-at].IsOwner, 5*time.Second, 10*time.Millisecond)
	require.False(t, ms[at].IsOwner())

	// The upgrade start takes the seat from the holder.
	c := NewCoordManager(ctx, f.Client(), "test", "c", "/owner/r")
	require.NoError(t, c.ForceToBeOwner(ctx))
	require.True(t, c.IsOwner())
	id, err := b.GetOwnerID(ctx)
	require.NoError(t, err)
	require.Equal(t, "c", id)
	require.Eventually(t, func() bool { return !ms[1-at].IsOwner() }, 5*time.Second, 10*time.Millisecond)
	a.Close()
	b.Close()
	c.Close()
}
