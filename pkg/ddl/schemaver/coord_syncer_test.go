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

package schemaver

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/coord"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/stretchr/testify/require"
)

func withCoordTTL(t *testing.T) {
	ttl, wait, sitl := CoordSessionTTL, coord.FollowWait, serverinfo.CoordSessionTTL
	CoordSessionTTL, coord.FollowWait, serverinfo.CoordSessionTTL = 1500*time.Millisecond, 200*time.Millisecond, 1500*time.Millisecond
	t.Cleanup(func() { CoordSessionTTL, coord.FollowWait, serverinfo.CoordSessionTTL = ttl, wait, sitl })
}

func waitFails(t *testing.T, s Syncer, job, ver int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := s.WaitVersionSynced(ctx, job, ver, false)
	require.Error(t, err, "a server behind must hold the wait (Synced)")
}

// Without MDL: every registered server must publish the version; a server
// registered with no newer version is behind (WaitAll), and a closed one
// leaves the set.
func TestCoordSyncerWithoutMDL(t *testing.T) {
	withCoordTTL(t)
	defer vardef.SetEnableMDL(vardef.IsMDLEnabled())
	vardef.SetEnableMDL(false)
	ctx := context.Background()
	f := coord.NewFake()
	owner := NewCoordSyncer(f.Client(), "a")
	other := NewCoordSyncer(f.Client(), "b")
	require.NoError(t, owner.Init(ctx))
	require.NoError(t, other.Init(ctx))
	defer owner.Close()

	// The global key is written once, absent-guarded.
	entries, _, err := f.Client().Get(ctx, []byte(util.DDLGlobalSchemaVersion), false)
	require.NoError(t, err)
	require.Equal(t, InitialVersion, string(entries[0].Value))

	require.NoError(t, owner.OwnerUpdateGlobalVersion(ctx, 5))
	select {
	case <-other.GlobalVersionCh():
	case <-time.After(5 * time.Second):
		t.Fatal("a global version change did not wake the reload loop (Load)")
	}
	require.NoError(t, owner.UpdateSelfVersion(ctx, 0, 5))
	waitFails(t, owner, 0, 5)
	require.NoError(t, other.UpdateSelfVersion(ctx, 0, 5))
	summary, err := owner.WaitVersionSynced(ctx, 0, 5, false)
	require.NoError(t, err)
	require.Equal(t, 2, summary.ServerCount)

	// A server that leaves no longer holds the wait.
	require.NoError(t, owner.OwnerUpdateGlobalVersion(ctx, 6))
	require.NoError(t, owner.UpdateSelfVersion(ctx, 0, 6))
	waitFails(t, owner, 0, 6)
	other.Close()
	summary, err = owner.WaitVersionSynced(ctx, 0, 6, false)
	require.NoError(t, err)
	require.Equal(t, 1, summary.ServerCount)
}

// With MDL: the servers are the registered TiDBs; one with no per-job
// version is behind; a synced job's versions are removed.
func TestCoordSyncerWithMDL(t *testing.T) {
	withCoordTTL(t)
	defer vardef.SetEnableMDL(vardef.IsMDLEnabled())
	vardef.SetEnableMDL(true)
	ctx := context.Background()
	f := coord.NewFake()
	var infos []*serverinfo.Syncer
	var syncers []Syncer
	defer config.RestoreFunc()()
	for i, id := range []string{"a", "b"} {
		// Distinct instances: the wait counts a TiDB per address.
		config.UpdateGlobal(func(c *config.Config) { c.Port = uint(4000 + i) })
		info := serverinfo.NewSyncer(id, func() uint64 { return 1 }, nil, nil, serverinfo.WithCoord(f.Client()))
		require.NoError(t, info.NewSessionAndStoreServerInfo(ctx))
		infos = append(infos, info)
		s := NewCoordSyncer(f.Client(), id)
		require.NoError(t, s.Init(ctx))
		s.SetServerInfoSyncer(info)
		syncers = append(syncers, s)
	}
	defer func() {
		for i := range syncers {
			syncers[i].Close()
			infos[i].RevokeSession()
		}
	}()
	all, err := infos[0].GetAllServerInfo(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2)

	const job = 42
	require.NoError(t, syncers[0].UpdateSelfVersion(ctx, job, 7))
	waitFails(t, syncers[0], job, 7)
	require.NoError(t, syncers[1].UpdateSelfVersion(ctx, job, 7))
	summary, err := syncers[0].WaitVersionSynced(ctx, job, 7, false)
	require.NoError(t, err)
	require.Equal(t, 2, summary.ServerCount)

	require.NoError(t, syncers[0].(JobVersionCleaner).DeleteJobVersions(ctx, job))
	entries, _, err := f.Client().Get(ctx, []byte(util.DDLAllSchemaVersionsByJob+"/"), true)
	require.NoError(t, err)
	require.Empty(t, entries)
}
