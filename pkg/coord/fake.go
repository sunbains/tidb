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
	"bytes"
	"context"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Fake is an in-memory md.coord.v1 service for tests, with md-server's
// semantics (md-server crates/coord-vm): leases with TTLs whose expiry
// removes their keys and seats in one revision, guarded puts, a revision
// per change, long-poll watches, and seats taken only when absent.
type Fake struct {
	mu          sync.Mutex
	changed     chan struct{}
	rev         int64
	nextID      int64
	leases      map[int64]time.Time
	ttls        map[int64]time.Duration
	keys        map[string]Entry
	seats       map[string]Entry
	history     []fakeEvent
	Now         func() time.Time
	Unavailable func(method string) bool
}

type fakeEvent struct {
	Event
	seat bool
}

// NewFake returns an empty service.
func NewFake() *Fake {
	return &Fake{
		changed: make(chan struct{}),
		nextID:  1000,
		leases:  map[int64]time.Time{},
		ttls:    map[int64]time.Duration{},
		keys:    map[string]Entry{},
		seats:   map[string]Entry{},
		Now:     time.Now,
	}
}

// Client returns a client of the fake.
func (f *Fake) Client() *Client { return NewWithConns([]Conn{f}) }

// Expire ends a lease now, as md-meta's reaper does once it lapses.
func (f *Fake) Expire(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revoke(id)
}

// Revision is the latest revision.
func (f *Fake) Revision() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rev
}

func (f *Fake) wake() {
	close(f.changed)
	f.changed = make(chan struct{})
}

// reap expires lapsed leases.
func (f *Fake) reap() {
	now := f.Now()
	for id, exp := range f.leases {
		if !now.Before(exp) {
			f.revoke(id)
		}
	}
}

// revoke removes a lease, its keys and its seats in one revision.
func (f *Fake) revoke(id int64) bool {
	if _, ok := f.leases[id]; !ok {
		return false
	}
	delete(f.leases, id)
	delete(f.ttls, id)
	f.rev++
	for k, e := range f.keys {
		if e.Session == id {
			delete(f.keys, k)
			f.history = append(f.history, fakeEvent{Event: Event{Delete: true, Entry: Entry{Key: []byte(k), Revision: f.rev}}})
		}
	}
	for k, e := range f.seats {
		if e.Session == id {
			delete(f.seats, k)
			f.history = append(f.history, fakeEvent{Event: Event{Delete: true, Entry: Entry{Key: []byte(k), Revision: f.rev}}, seat: true})
		}
	}
	f.wake()
	return true
}

func (f *Fake) put(seat bool, key string, value []byte, session int64) int64 {
	m := f.keys
	if seat {
		m = f.seats
	}
	f.rev++
	created := f.rev
	if old, ok := m[key]; ok {
		created = old.Created
	}
	e := Entry{Key: []byte(key), Value: append([]byte(nil), value...), Session: session, Revision: f.rev, Created: created}
	m[key] = e
	f.history = append(f.history, fakeEvent{Event: Event{Entry: e}, seat: seat})
	f.wake()
	return f.rev
}

// Invoke implements Conn.
func (f *Fake) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	req := args.(*frame).data
	out, err := f.serve(ctx, method, req)
	if err != nil {
		return err
	}
	reply.(*frame).data = out
	return nil
}

func refuse(code uint64) []byte {
	var e []byte
	e = varintField(e, 1, code)
	return bytesField(nil, 15, e)
}

func entryBytes(e Entry) []byte {
	var b []byte
	b = bytesField(b, 1, e.Key)
	b = bytesField(b, 2, e.Value)
	b = varintField(b, 3, uint64(e.Session))
	b = varintField(b, 4, uint64(e.Revision))
	return varintField(b, 5, uint64(e.Created))
}

func (f *Fake) serve(ctx context.Context, method string, req []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.Unavailable != nil && f.Unavailable(method) {
		return refuse(CodeUnavailable), nil
	}
	f.reap()
	key := string(bytesOf(req, 1))
	switch method {
	case methodOpenSession:
		ttl := time.Duration(integer(req, 1)) * time.Millisecond
		f.nextID++
		f.leases[f.nextID] = f.Now().Add(ttl)
		f.ttls[f.nextID] = ttl
		return varintField(varintField(nil, 1, uint64(f.nextID)), 2, uint64(ttl.Milliseconds())), nil
	case methodKeepAlive:
		id := int64(integer(req, 1))
		if _, ok := f.leases[id]; !ok {
			return refuse(CodeSessionNotFound), nil
		}
		f.leases[id] = f.Now().Add(f.ttls[id])
		return varintField(varintField(nil, 1, uint64(id)), 2, uint64(f.ttls[id].Milliseconds())), nil
	case methodCloseSession:
		f.revoke(int64(integer(req, 1)))
		return nil, nil
	case methodPut:
		session := int64(integer(req, 3))
		if session != 0 {
			if _, ok := f.leases[session]; !ok {
				return refuse(CodeSessionNotFound), nil
			}
		}
		old, present := f.keys[key]
		applied := true
		switch integer(req, 4) {
		case guardAbsent:
			applied = !present
		case guardRevision:
			applied = present && old.Revision == int64(integer(req, 5))
		}
		rev := f.rev
		if applied {
			rev = f.put(false, key, bytesOf(req, 2), session)
		}
		return commitReply(rev, applied), nil
	case methodDelete:
		prefix := integer(req, 2) != 0
		session := int64(integer(req, 3))
		var gone []string
		for k, e := range f.keys {
			if (prefix && len(k) >= len(key) && k[:len(key)] == key) || (!prefix && k == key) {
				if session == 0 || prefix || e.Session == session {
					gone = append(gone, k)
				}
			}
		}
		if !prefix && session != 0 && len(gone) == 0 {
			return commitReply(f.rev, false), nil
		}
		f.rev++
		for _, k := range gone {
			delete(f.keys, k)
			f.history = append(f.history, fakeEvent{Event: Event{Delete: true, Entry: Entry{Key: []byte(k), Revision: f.rev}}})
		}
		f.wake()
		return commitReply(f.rev, true), nil
	case methodGet:
		prefix := integer(req, 2) != 0
		var keys []string
		for k := range f.keys {
			if (prefix && len(k) >= len(key) && k[:len(key)] == key) || (!prefix && k == key) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		out := varintField(nil, 1, uint64(f.rev))
		for _, k := range keys {
			out = bytesField(out, 2, entryBytes(f.keys[k]))
		}
		return out, nil
	case methodWatch:
		prefix := integer(req, 2) != 0
		election := integer(req, 5) != 0
		from := int64(integer(req, 3))
		wait := time.Duration(integer(req, 4)) * time.Millisecond
		deadline := time.NewTimer(wait)
		defer deadline.Stop()
		for {
			var events []fakeEvent
			for _, ev := range f.history {
				k := string(ev.Key)
				if ev.seat == election && ev.Revision >= from && ((prefix && len(k) >= len(key) && k[:len(key)] == key) || (!prefix && k == key)) {
					events = append(events, ev)
				}
			}
			if len(events) > 0 {
				out := varintField(nil, 1, uint64(f.rev))
				for _, ev := range events {
					var b []byte
					if ev.Delete {
						b = varintField(b, 1, 1)
					} else {
						b = varintField(b, 1, 0)
					}
					b = bytesField(b, 2, entryBytes(ev.Entry))
					out = bytesField(out, 2, b)
				}
				return out, nil
			}
			changed := f.changed
			f.mu.Unlock()
			select {
			case <-changed:
				f.mu.Lock()
				f.reap()
				continue
			case <-deadline.C:
				f.mu.Lock()
				return varintField(nil, 1, uint64(from-1)), nil
			case <-ctx.Done():
				f.mu.Lock()
				return nil, ctx.Err()
			}
		}
	case methodCampaign:
		session := int64(integer(req, 2))
		value := bytesOf(req, 3)
		seat, held := f.seats[key]
		if _, ok := f.leases[session]; !ok && !held {
			// md-meta refuses the seat's put: its lease is gone.
			return refuse(CodeSessionNotFound), nil
		}
		switch {
		case !held:
			f.put(true, key, value, session)
		case seat.Session == session && !bytes.Equal(seat.Value, value):
			f.put(true, key, value, session)
		}
		seat = f.seats[key]
		won := uint64(0)
		if seat.Session == session {
			won = 1
		}
		out := varintField(nil, 1, won)
		out = bytesField(out, 2, entryBytes(seat))
		return varintField(out, 3, uint64(f.rev)), nil
	case methodResign:
		session := int64(integer(req, 2))
		seat, held := f.seats[key]
		if !held || (seat.Session != session && integer(req, 3) == 0) {
			return commitReply(f.rev, false), nil
		}
		delete(f.seats, key)
		f.rev++
		f.history = append(f.history, fakeEvent{Event: Event{Delete: true, Entry: Entry{Key: []byte(key), Revision: f.rev}}, seat: true})
		f.wake()
		return commitReply(f.rev, true), nil
	case methodLeader:
		out := varintField(nil, 1, 0)
		if seat, held := f.seats[key]; held {
			out = bytesField(out, 2, entryBytes(seat))
		}
		return varintField(out, 3, uint64(f.rev)), nil
	}
	return refuse(CodeInvalid), nil
}

func commitReply(rev int64, applied bool) []byte {
	out := varintField(nil, 1, uint64(rev))
	if applied {
		return varintField(out, 2, 1)
	}
	return varintField(out, 2, 0)
}
