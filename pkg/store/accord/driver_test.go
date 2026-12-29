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
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/pd/client/constants"
)

func TestStorePath(t *testing.T) {
	got, err := parsePath("distkv://10.0.0.1:7000?client=42")
	require.NoError(t, err)
	require.Equal(t, &target{router: "10.0.0.1:7000", client: 42}, got)
	_, err = parsePath("DistKV://r:1?client=1")
	require.NoError(t, err, "TiDB lowercases the scheme to pick the driver")

	got, err = parsePath("distkv://r:1?pd=m1:2379,m2:2379&etcd=e1:2379")
	require.NoError(t, err)
	require.Equal(t, &target{router: "r:1", pd: []string{"m1:2379", "m2:2379"}, etcd: []string{"e1:2379"}}, got,
		"with md-server the client id is allocated, not named")

	for path, reason := range map[string]string{
		"tikv://r:1?client=1":            "scheme",
		"distkv://?client=1":             "no router",
		"distkv://a:1,b:2?client=1":      "one router",
		"distkv://r:1":                   "needs pd=md-server",
		"distkv://r:1?client=0":          "nonzero",
		"distkv://r:1?client=4294967296": "nonzero 32-bit",
		"distkv://r:1?client=x":          "nonzero",
	} {
		_, err := parsePath(path)
		require.ErrorContains(t, err, reason, path)
	}
}

func TestOpenNamesTheProcess(t *testing.T) {
	st, err := Driver{}.Open("distkv://127.0.0.1:1?client=9")
	require.NoError(t, err, "dialing is lazy")
	require.Equal(t, "distkv-127.0.0.1:1-9", st.UUID())
	require.Equal(t, "distkv", st.Name())
	require.NoError(t, st.Close())
}

func TestClientIDFromMdServer(t *testing.T) {
	ctx := context.Background()
	ids := []uint64{0}
	calls := 0
	m := &pdServices{alloc: func(context.Context) (uint64, error) {
		calls++
		if calls < 3 {
			return 0, errors.New("not leader")
		}
		return ids[0], nil
	}}
	ids[0] = 77
	id, err := m.allocClient(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(77), id, "a lost leader is retried")
	require.Equal(t, 3, calls)

	ids[0] = 0
	_, err = m.allocClient(ctx)
	require.ErrorContains(t, err, "id 0")
	ids[0] = math.MaxUint32 + 1
	_, err = m.allocClient(ctx)
	require.ErrorContains(t, err, "beyond", "never truncated into a possible reuse")
}

// TestLiveClientIDsFromMdServer opens the driver against a running md-server
// named by ACCORD_LIVE_PD; no dist-kv is needed, since the router is dialed
// lazily.
func TestLiveClientIDsFromMdServer(t *testing.T) {
	pdAddr := os.Getenv("ACCORD_LIVE_PD")
	if pdAddr == "" {
		t.Skip("ACCORD_LIVE_PD names no md-server")
	}
	path := "distkv://127.0.0.1:1?pd=" + pdAddr
	open := func() *Store {
		st, err := Driver{}.Open(path)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		return st.(*Store)
	}
	a, b := open(), open()
	require.NotZero(t, a.s.client)
	require.NotEqual(t, a.s.client, b.s.client, "every process start takes a fresh id")
	require.NotZero(t, a.GetClusterID())
	addrs, err := a.GetPDAddrs()
	require.NoError(t, err)
	require.NotEmpty(t, addrs)
	members, err := a.GetPDClient().GetAllMembers(context.Background())
	require.NoError(t, err)
	require.NotEmpty(t, members)
	t.Logf("client ids %d, %d; cluster %d; members %v", a.s.client, b.s.client, a.GetClusterID(), addrs)
}

// TestLiveGCSafePointsThroughMdServer makes the GC worker's PD calls against
// the md-server named by ACCORD_LIVE_PD: advance the txn safe point, then the
// GC safe point, as runGCJob does, and read them back. The safe points never
// move backward.
func TestLiveGCSafePointsThroughMdServer(t *testing.T) {
	pdAddr := os.Getenv("ACCORD_LIVE_PD")
	if pdAddr == "" {
		t.Skip("ACCORD_LIVE_PD names no md-server")
	}
	st, err := Driver{}.Open("distkv://127.0.0.1:1?pd=" + pdAddr)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	pdClient := st.(*Store).GetPDClient()
	ctx := context.Background()
	ctl := pdClient.GetGCInternalController(constants.NullKeyspaceID)
	states := pdClient.GetGCStatesClient(constants.NullKeyspaceID)

	target := oracle.GoTimeToTS(time.Now().Add(-10 * time.Minute))
	txn, err := ctl.AdvanceTxnSafePoint(ctx, target)
	require.NoError(t, err)
	require.Equal(t, target, txn.NewTxnSafePoint)
	gc, err := ctl.AdvanceGCSafePoint(ctx, target)
	require.NoError(t, err)
	require.Equal(t, target, gc.NewGCSafePoint)

	state, err := states.GetGCState(ctx)
	require.NoError(t, err)
	require.Equal(t, target, state.TxnSafePoint)
	require.Equal(t, target, state.GCSafePoint)

	_, err = ctl.AdvanceGCSafePoint(ctx, target-1)
	require.Error(t, err, "the GC safe point never decreases")
	_, err = ctl.AdvanceGCSafePoint(ctx, target+1)
	require.Error(t, err, "the GC safe point never passes the txn safe point")
	state, err = states.GetGCState(ctx)
	require.NoError(t, err)
	require.Equal(t, target, state.GCSafePoint)
}
