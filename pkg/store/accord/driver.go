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
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/accord/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Driver opens a Store at a path
//
//	distkv://router:port?pd=md-server:port[,…][&etcd=host:port[,…]][&client=N]
//
// md-server is the cluster's PD: the store's PD client reaches it for
// resource groups, keyspaces, GC states and placement, and it allocates this
// process's dist-kv client id with AllocID, whose counter is durable and
// never reissues an id. dist-kv needs exactly that: (client, sequence) is a
// transaction's identity and its retry key, so a reused id could collide
// with an old outcome. client=N overrides the allocation (tests, or a
// cluster without md-server); without pd it is required.
//
// etcd names the etcd md-server keeps its metadata in, for TiDB's DDL
// ownership and schema sync, until md-server serves them from md-meta.
// Without it TiDB runs as the only TiDB of its cluster.
type Driver struct{}

var _ kv.Driver = Driver{}

// target is a parsed store path.
type target struct {
	router string
	pd     []string
	etcd   []string
	client uint32
}

func list(raw string) []string {
	var out []string
	for _, a := range strings.Split(raw, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

func parsePath(path string) (*target, error) {
	u, err := url.Parse(path)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if !strings.EqualFold(u.Scheme, "distkv") {
		return nil, errors.Errorf("distkv store path has scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("distkv store path names no router address")
	}
	if strings.Contains(u.Host, ",") {
		return nil, errors.New("distkv store path names one router, not a list")
	}
	q := u.Query()
	t := &target{router: u.Host, pd: list(q.Get("pd")), etcd: list(q.Get("etcd"))}
	raw := q.Get("client")
	if raw == "" {
		if len(t.pd) == 0 {
			return nil, errors.New("distkv store path needs pd=md-server to allocate a client id, or client=N")
		}
		return t, nil
	}
	client, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || client == 0 {
		return nil, errors.Errorf("distkv client id %q is not a nonzero 32-bit integer", raw)
	}
	t.client = uint32(client)
	return t, nil
}

// Open dials md-server and the router and returns a Store over them.
func (Driver) Open(path string) (_ kv.Storage, err error) {
	t, err := parsePath(path)
	if err != nil {
		return nil, err
	}
	var closers []func() error
	closeAll := func() error {
		var first error
		for i := len(closers) - 1; i >= 0; i-- {
			if e := closers[i](); e != nil && first == nil {
				first = e
			}
		}
		return first
	}
	defer func() {
		if err != nil {
			_ = closeAll()
		}
	}()
	var meta *pdServices
	if len(t.pd) > 0 {
		if meta, err = dialPD(context.Background(), t.pd); err != nil {
			return nil, err
		}
		closers = append(closers, meta.close)
		if t.client == 0 {
			if t.client, err = meta.allocClient(context.Background()); err != nil {
				return nil, err
			}
		}
	}
	conn, err := grpc.NewClient(t.router, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, errors.Trace(err)
	}
	closers = append(closers, conn.Close)
	uuid := fmt.Sprintf("distkv-%s-%d", t.router, t.client)
	st := NewStore(wire.NewClient(conn), t.client, uuid, closeAll)
	st.meta, st.etcd = meta, t.etcd
	return st, nil
}
