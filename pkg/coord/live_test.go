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
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestLiveParkedWatches runs against a live md-server named by
// COORD_LIVE_ADDR (md-server's scripts/tidb-coord-live.py, probe mode).
// Two TiDBs park about a dozen long-poll watches (schema version, server
// state, notices, owner seats). While they are parked, KeepAlive must still
// answer well inside a session's renewal interval (TTL/3), or sessions
// expire and owners flap (TidbCoord ExpireStopped, Elected).
func TestLiveParkedWatches(t *testing.T) {
	addr := os.Getenv("COORD_LIVE_ADDR")
	if addr == "" {
		t.Skip("COORD_LIVE_ADDR is not set")
	}
	c, err := New(strings.Split(addr, ","))
	require.NoError(t, err)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s, err := NewSession(ctx, c, 10*time.Second)
	require.NoError(t, err)
	defer s.Close(ctx)

	prefix := fmt.Sprintf("probe/%d/", time.Now().UnixNano())
	_, rev, err := c.Get(ctx, []byte(prefix), true)
	require.NoError(t, err)
	parked := 12 // two TiDBs' follows and seat watches
	if n, err := strconv.Atoi(os.Getenv("COORD_LIVE_PARKED")); err == nil {
		parked = n
	}
	watchCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := range parked {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for watchCtx.Err() == nil {
				_, _, _ = c.Watch(watchCtx, []byte(fmt.Sprintf("%sw%d", prefix, i)), false, rev+1, 10*time.Second)
			}
		}()
	}
	time.Sleep(time.Second) // let them park
	var keepAlive, put []time.Duration
	for i := range 10 {
		began := time.Now()
		_, err := c.KeepAlive(ctx, s.ID())
		keepAlive = append(keepAlive, time.Since(began))
		require.NoError(t, err)
		began = time.Now()
		_, _, err = c.Put(ctx, []byte(fmt.Sprintf("%sk%d", prefix, i)), []byte("v"))
		put = append(put, time.Since(began))
		require.NoError(t, err)
		time.Sleep(200 * time.Millisecond)
	}
	stop()
	wg.Wait()
	_, _, _ = c.Delete(ctx, []byte(prefix), true, 0)
	report := func(name string, d []time.Duration) time.Duration {
		sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
		t.Logf("%s with %d parked watches: median %v max %v", name, parked, d[len(d)/2], d[len(d)-1])
		return d[len(d)-1]
	}
	maxKeepAlive := report("KeepAlive", keepAlive)
	report("Put", put)
	require.Less(t, maxKeepAlive, s.TTL()/3, "a KeepAlive must answer within the renewal interval while watches park")
}
