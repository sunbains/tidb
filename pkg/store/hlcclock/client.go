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

package hlcclock

import (
	"context"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/logutil"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/pkg/caller"
)

// client answers every timestamp request of a PD client from a Clock and
// passes everything else to PD. Wrapping at the PD client covers every
// timestamp consumer at once: client-go's oracle (including its
// low-resolution cache and read-timestamp validation) and the callers that
// ask PD directly (DDL ingest, IMPORT INTO, checksums).
type client struct {
	pd.Client
	clock *Clock
}

// Apply answers inner's timestamp requests from the process clock when the
// global config's timestamp-source is local-hlc (stores ordered by Accord,
// which need no TSO); otherwise it returns inner, served by PD's TSO.
func Apply(inner pd.Client) pd.Client {
	if config.GetGlobalConfig().TimestampSource != config.TimestampSourceLocalHLC {
		return inner
	}
	logutil.BgLogger().Info("taking transaction timestamps from the process-local HLC, not PD's TSO")
	return Wrap(inner, Default)
}

// Wrap returns inner with its timestamps taken from clock.
func Wrap(inner pd.Client, clock *Clock) pd.Client {
	return &client{Client: inner, clock: clock}
}

func (c *client) reading() (int64, int64, error) {
	physical, logical := Split(c.clock.Now())
	return physical, logical, nil
}

// GetTS implements tso.Client.
func (c *client) GetTS(context.Context) (int64, int64, error) {
	return c.reading()
}

// GetTSAsync implements tso.Client. The reading is taken now, at the call, so
// it follows everything that happened before the call, as PD's would.
func (c *client) GetTSAsync(context.Context) tso.TSFuture {
	physical, logical, err := c.reading()
	return ready{physical, logical, err}
}

// GetLocalTS implements tso.Client; local TSO is deprecated and equals GetTS.
func (c *client) GetLocalTS(ctx context.Context, _ string) (int64, int64, error) {
	return c.GetTS(ctx)
}

// GetLocalTSAsync implements tso.Client; it equals GetTSAsync.
func (c *client) GetLocalTSAsync(ctx context.Context, _ string) tso.TSFuture {
	return c.GetTSAsync(ctx)
}

// GetMinTS implements tso.Client. Without TSO keyspace groups there is one
// clock, so its current reading is the minimum, as PD answers outside
// microservice mode.
func (c *client) GetMinTS(context.Context) (int64, int64, error) {
	return c.reading()
}

// WithCallerComponent keeps the clock on the derived client.
func (c *client) WithCallerComponent(component caller.Component) pd.Client {
	return &client{Client: c.Client.WithCallerComponent(component), clock: c.clock}
}

type ready struct {
	physical, logical int64
	err               error
}

func (r ready) Wait() (int64, int64, error) {
	return r.physical, r.logical, r.err
}
