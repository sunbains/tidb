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
//	distkv://router:port?client=N
//
// The store depends on dist-kv alone: no PD. client=N is this process's
// dist-kv client id, nonzero and never reused: (client, sequence) is a
// transaction's identity and its retry key, so a reused id could collide
// with an old outcome. dist-kv has no allocator yet, so the caller assigns
// it. Without coordination services TiDB runs as the only TiDB of its
// cluster.
type Driver struct{}

var _ kv.Driver = Driver{}

// target is a parsed store path.
type target struct {
	router string
	client uint32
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
		if name != "client" {
			return nil, errors.Errorf("distkv store path has unknown parameter %q", name)
		}
	}
	raw := q.Get("client")
	client, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || client == 0 {
		return nil, errors.Errorf("distkv store path needs client=N, a nonzero 32-bit id; got %q", raw)
	}
	return &target{router: u.Host, client: uint32(client)}, nil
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
	return NewStore(wire.NewClient(conn), t.client, uuid, conn.Close), nil
}
