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
//	distkv://router:port?client=N[&coord=md-server:port[,…]]
//
// The store depends on dist-kv, and on md-server for coordination: no PD.
// coord names md-server's members, whose md.coord.v1 service carries the
// DDL owner election, schema-version sync and server registry that several
// TiDBs need (md-server docs/tidb-coord-contract.md). Without it TiDB runs
// as the only TiDB of its cluster. client=N is this process's
// dist-kv client id, nonzero and never reused: (client, sequence) is a
// transaction's identity and its retry key, so a reused id could collide
// with an old outcome. dist-kv has no allocator yet, so the caller assigns
// it.
type Driver struct{}

var _ kv.Driver = Driver{}

// target is a parsed store path.
type target struct {
	router string
	client uint32
	coord  []string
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
	for name := range q {
		if name != "client" && name != "coord" {
			return nil, errors.Errorf("distkv store path has unknown parameter %q", name)
		}
	}
	raw := q.Get("client")
	client, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || client == 0 {
		return nil, errors.Errorf("distkv store path needs client=N, a nonzero 32-bit id; got %q", raw)
	}
	t := &target{router: u.Host, client: uint32(client)}
	for _, a := range strings.Split(q.Get("coord"), ",") {
		if a = strings.TrimSpace(a); a != "" {
			t.coord = append(t.coord, a)
		}
	}
	return t, nil
}

// Open dials the router and returns a Store over it.
func (Driver) Open(path string) (kv.Storage, error) {
	t, err := parsePath(path)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(t.router, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, errors.Trace(err)
	}
	uuid := fmt.Sprintf("distkv-%s-%d", t.router, t.client)
	st := NewStore(wire.NewClient(conn), t.client, uuid, conn.Close)
	st.coord = t.coord
	return st, nil
}
