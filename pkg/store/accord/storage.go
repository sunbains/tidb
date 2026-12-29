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
	"crypto/tls"
	"errors"
	"fmt"
	"sync"

	deadlockpb "github.com/pingcap/kvproto/pkg/deadlock"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	"github.com/pingcap/tidb/pkg/store/gcworker"
	"github.com/pingcap/tidb/pkg/store/hlcclock"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
)

// Store is a kv.Storage over dist-kv's V3 Accord API. It holds no timestamp
// service, region cache or lock resolver: the process clock labels every
// snapshot, Accord orders every commit, and the coprocessor runs here.
type Store struct {
	s       *session
	uuid    string
	oracle  *hlcOracle
	client  *copClient
	cache   kv.MemManager
	closer  func() error
	codec   tikv.Codec
	meta    *pdServices        // md-server, the cluster's PD; nil without one
	gc      *gcworker.GCWorker // advances the safe points; nil without md-server
	etcd    []string
	mu      sync.Mutex
	options map[any]any
}

var _ kv.Storage = (*Store)(nil)

// NewStore returns a store over an executor with the process's client id.
func NewStore(exec executor, client uint32, uuid string, closer func() error) *Store {
	s := &session{exec: exec, client: client, clock: hlcclock.Default}
	return &Store{
		s:       s,
		uuid:    uuid,
		oracle:  &hlcOracle{clock: s.clock},
		client:  &copClient{s: s},
		cache:   kv.NewCacheDB(),
		closer:  closer,
		codec:   tikv.NewCodecV1(tikv.ModeTxn),
		options: map[any]any{},
	}
}

// Begin starts a transaction at the clock's reading, or at a given start.
func (st *Store) Begin(opts ...tikv.TxnOption) (kv.Transaction, error) {
	var options transaction.TxnOptions
	for _, opt := range opts {
		opt(&options)
	}
	startTS := st.s.clock.Now()
	if options.StartTS != nil {
		startTS = *options.StartTS
	}
	return newTxn(st.s, startTS), nil
}

var _ kv.KeyCommitTSReader = (*Store)(nil)

// KeyCommitTS reads the key's history at readTS (one replica-local read, no
// Accord round) and returns the newest version's executeAt.
func (st *Store) KeyCommitTS(ctx context.Context, key kv.Key, readTS uint64) (uint64, error) {
	sn := newSnapshot(st.s, label(st.s, readTS))
	r := st.s.request()
	r.At = sn.at()
	r.Reads = []wire.Read{{Key: key}}
	r.History = true
	reply, err := st.s.exec.Execute(ctx, r)
	if err != nil {
		return 0, err
	}
	if len(reply.Versions) == 0 {
		return 0, errors.New("dist-kv holds no version of the key at the read timestamp")
	}
	return hlcclock.FromMicros(reply.Versions[len(reply.Versions)-1].Commit.HLC), nil
}

// GetSnapshot reads at a version; kv.MaxVersion is the clock's reading.
func (st *Store) GetSnapshot(ver kv.Version) kv.Snapshot {
	return newSnapshot(st.s, label(st.s, ver.Ver))
}

func (st *Store) GetClient() kv.Client { return st.client }

// GetMPPClient is nil: there is no TiFlash, and the planner never builds MPP
// tasks without TiFlash replicas.
func (*Store) GetMPPClient() kv.MPPClient { return nil }

func (st *Store) Close() error {
	if st.gc != nil {
		st.gc.Close()
	}
	if st.closer != nil {
		return st.closer()
	}
	return nil
}

func (st *Store) UUID() string { return st.uuid }

func (st *Store) CurrentVersion(string) (kv.Version, error) {
	return kv.NewVersion(st.s.clock.Now()), nil
}

func (st *Store) GetOracle() oracle.Oracle { return st.oracle }

// SupportDeleteRange is false: DDL drops go through TiDB's delete-range
// emulation until dist-kv's range delete is wired to the GC worker.
func (*Store) SupportDeleteRange() bool { return false }

func (*Store) Name() string     { return "distkv" }
func (*Store) Describe() string { return "dist-kv V3 (Accord) store" }

func (*Store) ShowStatus(context.Context, string) (any, error) {
	return nil, kv.ErrNotImplemented
}

func (st *Store) GetMemCache() kv.MemManager { return st.cache }

// GetMinSafeTS is 0: stale reads wait for closure rather than check a
// published safe point.
func (*Store) GetMinSafeTS(string) uint64 { return 0 }

// GetLockWaits is empty: Accord never waits on a lock.
func (*Store) GetLockWaits() ([]*deadlockpb.WaitForEntry, error) { return nil, nil }

func (st *Store) GetCodec() tikv.Codec { return st.codec }

func (st *Store) SetOption(k, v any) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.options[k] = v
}

func (st *Store) GetOption(k any) (any, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	v, ok := st.options[k]
	return v, ok
}

// GetClusterID is md-server's cluster id, or 0 without md-server.
func (st *Store) GetClusterID() uint64 {
	if st.meta == nil {
		return 0
	}
	return st.meta.client.GetClusterID(context.Background())
}

func (*Store) GetKeyspace() string { return "" }

// EtcdAddrs is the etcd behind md-server, when the path names one.
func (st *Store) EtcdAddrs() ([]string, error) { return st.etcd, nil }

// GetPDAddrs is md-server's members.
func (st *Store) GetPDAddrs() ([]string, error) {
	if st.meta == nil {
		return nil, nil
	}
	return st.meta.client.GetServiceDiscovery().GetServiceURLs(), nil
}

func (*Store) TLSConfig() *tls.Config { return nil }

// StartGCWorker starts nothing: dist-kv reclaims history by its own
// retention horizon.
var _ kv.LockFreeStorage = (*Store)(nil)

// LockFree marks the store for TiDB's GC worker: an Accord commit is one
// decision and leaves no locks, and dist-kv reclaims history at the GC safe
// point the worker publishes to md-server.
func (*Store) LockFree() {}

// StartGCWorker runs TiDB's GC worker, which advances the txn and GC safe
// points through md-server. Without md-server nothing can be published.
func (st *Store) StartGCWorker() error {
	if st.meta == nil {
		return nil
	}
	w, err := gcworker.NewGCWorker(st, st.meta.client)
	if err != nil {
		return err
	}
	w.Start()
	st.gc = w
	return nil
}

// GetPDClient is md-server's PD client, or nil without md-server. Its TSO
// methods are never the store's clock: TiDB timestamps come from GetOracle.
func (st *Store) GetPDClient() pd.Client {
	if st.meta == nil {
		return nil
	}
	return st.meta.client
}

func (st *Store) GetPDHTTPClient() pdhttp.Client {
	if st.meta == nil {
		return nil
	}
	return st.meta.http
}
func (st *Store) String() string { return fmt.Sprintf("distkv(%s)", st.uuid) }
