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
	"errors"
	"strings"
	"sync"
	"time"
)

// Backend is a store that names md-server's coordination service.
type Backend interface {
	// CoordAddrs is md-server's members, or nil when the store has none.
	CoordAddrs() []string
}

var clients sync.Map // joined addresses -> *Client

// ForStore is the process's client for the store's md-server, or nil when
// the store names none.
func ForStore(store any) *Client {
	b, ok := store.(Backend)
	if !ok {
		return nil
	}
	addrs := b.CoordAddrs()
	if len(addrs) == 0 {
		return nil
	}
	key := strings.Join(addrs, ",")
	if c, ok := clients.Load(key); ok {
		return c.(*Client)
	}
	c, err := New(addrs)
	if err != nil {
		return nil
	}
	actual, _ := clients.LoadOrStore(key, c)
	return actual.(*Client)
}

// FollowWait is how long one watch call waits for a change.
var FollowWait = 10 * time.Second

// Follow reads key (or the keys under it) and then follows its changes
// until ctx ends: reset receives each full read and its revision, changes
// each batch of events in revision order. A compacted start reads again.
func (c *Client) Follow(ctx context.Context, key []byte, prefix bool,
	reset func([]Entry, int64), changes func([]Event, int64)) {
	for ctx.Err() == nil {
		entries, rev, err := c.Get(ctx, key, prefix)
		if err != nil {
			pause(ctx, time.Second)
			continue
		}
		reset(entries, rev)
		from := rev + 1
		for ctx.Err() == nil {
			events, header, err := c.Watch(ctx, key, prefix, from, FollowWait)
			var compacted *CompactedError
			if errors.As(err, &compacted) {
				break
			}
			if err != nil {
				pause(ctx, time.Second)
				continue
			}
			from = Next(events, header, from)
			if len(events) > 0 {
				changes(events, header)
			}
		}
	}
}

func pause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// Next is the revision to watch from after a reply: past its last event,
// or, for an empty reply, past its header. A reply may stop short of the
// header (one revision group at a time), so a non-empty reply never skips
// to the header.
func Next(events []Event, header, from int64) int64 {
	if n := len(events); n > 0 {
		return max(from, events[n-1].Revision+1)
	}
	return max(from, header+1)
}
