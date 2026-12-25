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
	"math"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/pdpb"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	pdhttp "github.com/tikv/pd/client/http"
)

// pdServices are md-server's PD services for the store. Timestamps are not
// among them: the store's oracle is the process clock.
type pdServices struct {
	client pd.Client
	http   pdhttp.Client
	// alloc sends one AllocID to the serving member; a seam for tests.
	alloc func(ctx context.Context) (uint64, error)
}

func dialPD(ctx context.Context, addrs []string) (*pdServices, error) {
	// md-server reports the API service mode, in which the client would
	// look for a TSO microservice for 100 s; an Accord cluster runs none,
	// and the store never asks PD for a timestamp. The proxy option keeps the
	// client on the PD path, which opens no TSO stream until a timestamp is
	// requested.
	cli, err := pd.NewClientWithContext(ctx, "tidb-accord-driver", addrs, pd.SecurityOption{},
		opt.WithTSOServerProxyOption(true))
	if err != nil {
		return nil, errors.Trace(err)
	}
	m := &pdServices{client: cli, http: pdhttp.NewClient("tidb-accord-driver", addrs)}
	m.alloc = func(ctx context.Context) (uint64, error) {
		conn := cli.GetServiceDiscovery().GetServingEndpointClientConn()
		if conn == nil {
			return 0, errors.New("md-server has no serving member")
		}
		resp, err := pdpb.NewPDClient(conn).AllocID(ctx, &pdpb.AllocIDRequest{
			Header: &pdpb.RequestHeader{ClusterId: cli.GetClusterID(ctx)},
		})
		if err != nil {
			return 0, err
		}
		if e := resp.GetHeader().GetError(); e != nil {
			return 0, errors.Errorf("md-server AllocID: %s", e.GetMessage())
		}
		return resp.GetId(), nil
	}
	return m, nil
}

// allocClient takes a fresh dist-kv client id from md-server's durable ID
// counter, retrying a lost leader for up to ten seconds. The counter is
// shared with store and region ids, so ids are sparse but never reissued; an
// id past 32 bits is refused rather than truncated into a possible reuse.
func (m *pdServices) allocClient(ctx context.Context) (uint32, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	delay := 50 * time.Millisecond
	for {
		id, err := m.alloc(ctx)
		switch {
		case err == nil && id == 0:
			return 0, errors.New("md-server allocated id 0, which dist-kv refuses")
		case err == nil && id > math.MaxUint32:
			return 0, errors.Errorf("md-server allocated id %d, beyond dist-kv's 32-bit client ids", id)
		case err == nil:
			return uint32(id), nil
		}
		select {
		case <-ctx.Done():
			return 0, errors.Annotate(err, "allocating a dist-kv client id from md-server")
		case <-time.After(delay):
			delay = min(2*delay, time.Second)
		}
	}
}

func (m *pdServices) close() error {
	m.http.Close()
	m.client.Close()
	return nil
}
