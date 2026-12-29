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
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/coord"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// CoordSessionTTL is the schema syncer's session TTL on md-server.
var CoordSessionTTL = 10 * time.Second

// coordSyncer is the Syncer on md-server's coordination service
// (specs/TidbCoord.tla):
//   - the global version is the key DDLGlobalSchemaVersion;
//   - each server's version is a key bound to its session (Register,
//     Publish), and with MDL, a per-job key
//     DDLAllSchemaVersionsByJob/<job>/<server>;
//   - WaitVersionSynced lists the live servers and their versions, and a
//     server without a version is behind (Synced with WaitAll).
type coordSyncer struct {
	c        *coord.Client
	ddlID    string
	selfPath string

	session  atomic.Pointer[coord.Session]
	globalCh chan clientv3.WatchResponse

	mu            sync.Mutex
	watchCancel   context.CancelFunc
	svrInfoSyncer *serverinfo.Syncer
}

// NewCoordSyncer creates a Syncer on md-server's coordination service.
func NewCoordSyncer(c *coord.Client, id string) Syncer {
	return &coordSyncer{
		c:        c,
		ddlID:    id,
		selfPath: fmt.Sprintf("%s/%s", util.DDLAllSchemaVersions, id),
		globalCh: make(chan clientv3.WatchResponse, 1),
	}
}

func (s *coordSyncer) Init(ctx context.Context) error {
	if _, _, err := s.c.Put(ctx, []byte(util.DDLGlobalSchemaVersion), []byte(InitialVersion), coord.IfAbsent()); err != nil {
		return errors.Trace(err)
	}
	session, err := coord.NewSession(ctx, s.c, CoordSessionTTL)
	if err != nil {
		return errors.Trace(err)
	}
	s.session.Store(session)
	s.WatchGlobalSchemaVer(ctx)
	// Register before the first schema load (Register before Load).
	_, _, err = s.c.Put(ctx, []byte(s.selfPath), []byte(InitialVersion), coord.WithSession(session.ID()))
	return errors.Trace(err)
}

func (s *coordSyncer) Done() <-chan struct{} {
	if session := s.session.Load(); session != nil {
		return session.Done()
	}
	done := make(chan struct{})
	close(done)
	return done
}

func (s *coordSyncer) Restart(ctx context.Context) error {
	for {
		session, err := coord.NewSession(ctx, s.c, CoordSessionTTL)
		if err == nil {
			if old := s.session.Swap(session); old != nil {
				old.Orphan()
			}
			_, _, err = s.c.Put(ctx, []byte(s.selfPath), []byte(InitialVersion), coord.WithSession(session.ID()))
			if err == nil {
				return nil
			}
		}
		if ctx.Err() != nil {
			return errors.Trace(ctx.Err())
		}
		logutil.DDLLogger().Warn("restart schema syncer session failed, retrying", zap.Error(err))
		time.Sleep(200 * time.Millisecond)
	}
}

func (s *coordSyncer) GlobalVersionCh() clientv3.WatchChan { return s.globalCh }

// WatchGlobalSchemaVer follows the global version key: every change wakes
// the schema reload loop (Load's fairness).
func (s *coordSyncer) WatchGlobalSchemaVer(context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watchCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.watchCancel = cancel
	notify := func() {
		select {
		case s.globalCh <- clientv3.WatchResponse{}:
		default:
		}
	}
	go s.c.Follow(ctx, []byte(util.DDLGlobalSchemaVersion), false,
		func([]coord.Entry, int64) { notify() },
		func([]coord.Event, int64) { notify() })
}

// UpdateSelfVersion publishes a version the server has loaded
// (PublishLoaded: the caller has just loaded it).
func (s *coordSyncer) UpdateSelfVersion(ctx context.Context, jobID int64, version int64) error {
	ver := []byte(strconv.FormatInt(version, 10))
	if vardef.IsMDLEnabled() {
		if jobID == 0 {
			return nil
		}
		path := fmt.Sprintf("%s/%d/%s", util.DDLAllSchemaVersionsByJob, jobID, s.ddlID)
		_, _, err := s.c.Put(ctx, []byte(path), ver)
		return errors.Trace(err)
	}
	session := s.session.Load()
	if session == nil {
		return errors.New("schema syncer has no session")
	}
	_, _, err := s.c.Put(ctx, []byte(s.selfPath), ver, coord.WithSession(session.ID()))
	return errors.Trace(err)
}

func (s *coordSyncer) OwnerUpdateGlobalVersion(ctx context.Context, version int64) error {
	_, _, err := s.c.Put(ctx, []byte(util.DDLGlobalSchemaVersion), []byte(strconv.FormatInt(version, 10)))
	return errors.Trace(err)
}

// WaitVersionSynced returns once every live server has published at least
// latestVer (Synced). A server registered with no version yet is behind.
func (s *coordSyncer) WaitVersionSynced(ctx context.Context, jobID int64, latestVer int64, checkAssumedSvr bool) (*SyncSummary, error) {
	if !vardef.IsMDLEnabled() {
		time.Sleep(CheckVersFirstWaitTime)
	}
	logged := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return nil, errors.Trace(err)
		}
		summary, behind, err := s.synced(ctx, jobID, latestVer, checkAssumedSvr)
		if err != nil {
			logutil.DDLLogger().Info("syncer check all versions failed, continue checking.", zap.Error(err))
		} else if behind == "" {
			return summary, nil
		} else if time.Since(logged) > time.Second {
			logged = time.Now()
			logutil.DDLLogger().Info("syncer check all versions, someone is not synced",
				zap.String("server", behind), zap.Int64("ddl job id", jobID), zap.Int64("ver", latestVer))
		}
		time.Sleep(checkVersInterval)
	}
}

func (s *coordSyncer) synced(ctx context.Context, jobID, latestVer int64, checkAssumedSvr bool) (*SyncSummary, string, error) {
	if vardef.IsMDLEnabled() {
		if s.svrInfoSyncer == nil {
			return nil, "", errors.New("schema syncer has no server info syncer")
		}
		svrs, err := s.svrInfoSyncer.GetAllServerInfo(ctx)
		if err != nil {
			return nil, "", err
		}
		if kerneltype.IsNextGen() && !checkAssumedSvr {
			for k, svr := range svrs {
				if svr.IsAssumed() {
					delete(svrs, k)
				}
			}
		}
		updated, summary := calculateUpdatedMap(svrs)
		prefix := fmt.Sprintf("%s/%d/", util.DDLAllSchemaVersionsByJob, jobID)
		entries, _, err := s.c.Get(ctx, []byte(prefix), true)
		if err != nil {
			return nil, "", err
		}
		versions := make(map[string]int64, len(entries))
		for _, e := range entries {
			ver, err := strconv.ParseInt(string(e.Value), 10, 64)
			if err != nil {
				continue
			}
			versions[strings.TrimPrefix(string(e.Key), prefix)] = ver
		}
		for id, info := range updated {
			if ver, ok := versions[id]; !ok || ver < latestVer {
				return nil, info, nil
			}
		}
		return summary, "", nil
	}
	entries, _, err := s.c.Get(ctx, []byte(util.DDLAllSchemaVersions+"/"), true)
	if err != nil {
		return nil, "", err
	}
	for _, e := range entries {
		ver, err := strconv.ParseInt(string(e.Value), 10, 64)
		if err != nil || ver < latestVer {
			return nil, string(e.Key), nil
		}
	}
	return &SyncSummary{ServerCount: len(entries)}, "", nil
}

// SyncJobSchemaVerLoop: WaitVersionSynced reads the job's versions itself.
func (*coordSyncer) SyncJobSchemaVerLoop(ctx context.Context) { <-ctx.Done() }

func (s *coordSyncer) SetServerInfoSyncer(syncer *serverinfo.Syncer) { s.svrInfoSyncer = syncer }

// DeleteJobVersions removes a synced job's per-job versions.
func (s *coordSyncer) DeleteJobVersions(ctx context.Context, jobID int64) error {
	prefix := fmt.Sprintf("%s/%d/", util.DDLAllSchemaVersionsByJob, jobID)
	_, _, err := s.c.Delete(ctx, []byte(prefix), true, 0)
	return errors.Trace(err)
}

func (s *coordSyncer) Close() {
	s.mu.Lock()
	if s.watchCancel != nil {
		s.watchCancel()
		s.watchCancel = nil
	}
	s.mu.Unlock()
	if session := s.session.Swap(nil); session != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Ending the session removes the server's version key.
		if err := session.Close(ctx); err != nil {
			logutil.DDLLogger().Error("close schema syncer session failed", zap.Error(err))
		}
	}
}

// JobVersionCleaner is a Syncer that can remove a synced job's versions.
type JobVersionCleaner interface {
	DeleteJobVersions(ctx context.Context, jobID int64) error
}
