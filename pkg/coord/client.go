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

// Package coord is the client of md-server's coordination service,
// md.coord.v1.Coord: sessions, session-bound keys, global keys, watches and
// elections, kept in dist-kv's md-meta (md-server
// docs/tidb-coord-contract.md, specs/TidbCoord.tla). TiDB's owner manager,
// schema syncer, server-state syncer and server registry run on it when the
// store names md-server, in place of PD's etcd.
package coord

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	methodOpenSession  = "/md.coord.v1.Coord/OpenSession"
	methodKeepAlive    = "/md.coord.v1.Coord/KeepAlive"
	methodCloseSession = "/md.coord.v1.Coord/CloseSession"
	methodPut          = "/md.coord.v1.Coord/Put"
	methodDelete       = "/md.coord.v1.Coord/Delete"
	methodGet          = "/md.coord.v1.Coord/Get"
	methodWatch        = "/md.coord.v1.Coord/Watch"
	methodCampaign     = "/md.coord.v1.Coord/Campaign"
	methodResign       = "/md.coord.v1.Coord/Resign"
	methodLeader       = "/md.coord.v1.Coord/Leader"
)

// Reply error codes (field 15 {1 code, 2 message}).
const (
	CodeInvalid         = 1
	CodeSessionNotFound = 2
	CodeUnavailable     = 3
	CodeCompacted       = 4
)

// Put guards.
const (
	guardNone     = 0
	guardAbsent   = 1
	guardRevision = 2
)

var (
	// ErrSessionNotFound: the session expired or was closed.
	ErrSessionNotFound = errors.New("coord: session not found")
)

// Error is a definite refusal from md-server.
type Error struct {
	Code    uint64
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("coord: code %d: %s", e.Code, e.Message) }

// CompactedError: a watch start was reclaimed. Re-read and watch again.
type CompactedError struct{ Revision int64 }

func (e *CompactedError) Error() string {
	return fmt.Sprintf("coord: watch start compacted at revision %d", e.Revision)
}

// Entry is one key's record.
type Entry struct {
	Key      []byte
	Value    []byte
	Session  int64
	Revision int64
	Created  int64
}

// Event is one change: a put, or a delete (Value empty).
type Event struct {
	Delete bool
	Entry
}

type raw struct{}

type frame struct{ data []byte }

func (raw) Name() string                  { return "proto" }
func (raw) Marshal(v any) ([]byte, error) { return v.(*frame).data, nil }
func (raw) Unmarshal(data []byte, v any) error {
	v.(*frame).data = append([]byte(nil), data...)
	return nil
}

// Conn is the part of a gRPC connection the client uses.
type Conn interface {
	Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error
}

// Client calls md-server members, failing over on transport errors and on
// UNAVAILABLE refusals. Any member serves any call: md-server keeps no
// state of its own here, every change is one md-meta commit.
type Client struct {
	addrs []string
	mu    sync.Mutex
	conns []Conn
	next  atomic.Uint32
	// Backoff is the first retry delay; it doubles up to a second.
	Backoff time.Duration
	closers []func() error
}

// New returns a client of the md-server members at addrs (host:port).
func New(addrs []string) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("coord: no md-server address")
	}
	c := &Client{addrs: addrs, conns: make([]Conn, len(addrs)), Backoff: 20 * time.Millisecond}
	return c, nil
}

// NewWithConns returns a client over given connections (tests).
func NewWithConns(conns []Conn) *Client {
	addrs := make([]string, len(conns))
	return &Client{addrs: addrs, conns: conns, Backoff: time.Millisecond}
}

// Addrs is the md-server members.
func (c *Client) Addrs() []string { return c.addrs }

// Close closes the connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var first error
	for _, close := range c.closers {
		if err := close(); err != nil && first == nil {
			first = err
		}
	}
	c.closers = nil
	return first
}

func (c *Client) conn(at int) (Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns[at] != nil {
		return c.conns[at], nil
	}
	conn, err := grpc.NewClient(c.addrs[at], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c.conns[at] = conn
	c.closers = append(c.closers, conn.Close)
	return conn, nil
}

func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Unknown, codes.Canceled:
		return true
	}
	return false
}

// call sends body until md-server answers definitely or ctx ends. A
// transport failure or UNAVAILABLE moves to the next member.
func (c *Client) call(ctx context.Context, method string, body []byte) ([]byte, error) {
	delay := c.Backoff
	for {
		at := int(c.next.Load()) % len(c.conns)
		reply, err := c.once(ctx, at, method, body)
		if err == nil {
			code, message := replyError(reply)
			switch code {
			case 0:
				return reply, nil
			case CodeUnavailable:
				err = &Error{Code: code, Message: message}
			case CodeCompacted:
				return nil, &CompactedError{Revision: int64(integer(reply, 3))}
			case CodeSessionNotFound:
				return nil, ErrSessionNotFound
			default:
				return nil, &Error{Code: code, Message: message}
			}
		} else if ctx.Err() != nil || !transient(err) {
			if ctx.Err() != nil {
				return nil, errors.Join(ctx.Err(), err)
			}
			return nil, err
		}
		c.next.CompareAndSwap(uint32(at), uint32(at+1))
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), err)
		case <-time.After(delay):
		}
		delay = min(2*delay, time.Second)
	}
}

func (c *Client) once(ctx context.Context, at int, method string, body []byte) ([]byte, error) {
	conn, err := c.conn(at)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	var reply frame
	if err := conn.Invoke(ctx, method, &frame{data: body}, &reply, grpc.ForceCodec(raw{})); err != nil {
		return nil, err
	}
	return reply.data, nil
}

// OpenSession grants a session with the given TTL.
func (c *Client) OpenSession(ctx context.Context, ttl time.Duration) (id int64, granted time.Duration, err error) {
	body := protowire.AppendTag(nil, 1, protowire.VarintType)
	body = protowire.AppendVarint(body, uint64(ttl.Milliseconds()))
	reply, err := c.call(ctx, methodOpenSession, body)
	if err != nil {
		return 0, 0, err
	}
	return int64(integer(reply, 1)), time.Duration(integer(reply, 2)) * time.Millisecond, nil
}

// KeepAlive renews a session; ErrSessionNotFound once it has expired.
func (c *Client) KeepAlive(ctx context.Context, id int64) (time.Duration, error) {
	reply, err := c.call(ctx, methodKeepAlive, varintField(nil, 1, uint64(id)))
	if err != nil {
		return 0, err
	}
	return time.Duration(integer(reply, 2)) * time.Millisecond, nil
}

// CloseSession revokes a session: its keys and seats leave with it.
func (c *Client) CloseSession(ctx context.Context, id int64) error {
	_, err := c.call(ctx, methodCloseSession, varintField(nil, 1, uint64(id)))
	if errors.Is(err, ErrSessionNotFound) {
		return nil
	}
	return err
}

// PutOption guards or binds a Put.
type PutOption func(*putOptions)

type putOptions struct {
	session  int64
	guard    uint64
	revision int64
}

// WithSession binds the key to a session: it leaves when the session ends.
func WithSession(id int64) PutOption { return func(o *putOptions) { o.session = id } }

// IfAbsent applies the put only when the key is absent.
func IfAbsent() PutOption { return func(o *putOptions) { o.guard = guardAbsent } }

// IfRevision applies the put only when the key was last changed at rev.
func IfRevision(rev int64) PutOption {
	return func(o *putOptions) { o.guard, o.revision = guardRevision, rev }
}

// Put writes key. It returns the commit's revision and whether its guard held.
func (c *Client) Put(ctx context.Context, key, value []byte, opts ...PutOption) (int64, bool, error) {
	var o putOptions
	for _, opt := range opts {
		opt(&o)
	}
	body := bytesField(nil, 1, key)
	body = bytesField(body, 2, value)
	if o.session != 0 {
		body = varintField(body, 3, uint64(o.session))
	}
	if o.guard != guardNone {
		body = varintField(body, 4, o.guard)
	}
	if o.revision != 0 {
		body = varintField(body, 5, uint64(o.revision))
	}
	reply, err := c.call(ctx, methodPut, body)
	if err != nil {
		return 0, false, err
	}
	return int64(integer(reply, 1)), integer(reply, 2) != 0, nil
}

// Delete removes key, or every key under it when prefix is set. With a
// session (one key only) it removes the key only while the session holds it.
func (c *Client) Delete(ctx context.Context, key []byte, prefix bool, session int64) (int64, bool, error) {
	body := bytesField(nil, 1, key)
	if prefix {
		body = varintField(body, 2, 1)
	}
	if session != 0 {
		body = varintField(body, 3, uint64(session))
	}
	reply, err := c.call(ctx, methodDelete, body)
	if err != nil {
		return 0, false, err
	}
	return int64(integer(reply, 1)), integer(reply, 2) != 0, nil
}

// Get reads key, or every key under it when prefix is set, at the latest
// revision, which it returns.
func (c *Client) Get(ctx context.Context, key []byte, prefix bool) ([]Entry, int64, error) {
	body := bytesField(nil, 1, key)
	if prefix {
		body = varintField(body, 2, 1)
	}
	reply, err := c.call(ctx, methodGet, body)
	if err != nil {
		return nil, 0, err
	}
	var entries []Entry
	if err := each(reply, 2, func(b []byte) error {
		e, err := decodeEntry(b)
		entries = append(entries, e)
		return err
	}); err != nil {
		return nil, 0, err
	}
	return entries, int64(integer(reply, 1)), nil
}

// Watch waits up to wait for the changes under key (or of key) from
// revision from on. It returns them in revision order and the revision
// covered, from − 1 when the wait ended first. A reclaimed start is a
// *CompactedError.
func (c *Client) Watch(ctx context.Context, key []byte, prefix bool, from int64, wait time.Duration) ([]Event, int64, error) {
	return c.watch(ctx, key, prefix, false, from, wait)
}

// WatchSeat waits for changes of the election seat name at or after
// revision from: a holder taking it (put) or leaving it (delete).
func (c *Client) WatchSeat(ctx context.Context, name []byte, from int64, wait time.Duration) ([]Event, int64, error) {
	return c.watch(ctx, name, false, true, from, wait)
}

func (c *Client) watch(ctx context.Context, key []byte, prefix, election bool, from int64, wait time.Duration) ([]Event, int64, error) {
	body := bytesField(nil, 1, key)
	if prefix {
		body = varintField(body, 2, 1)
	}
	body = varintField(body, 3, uint64(from))
	body = varintField(body, 4, uint64(wait.Milliseconds()))
	if election {
		body = varintField(body, 5, 1)
	}
	callCtx, cancel := context.WithTimeout(ctx, wait+10*time.Second)
	defer cancel()
	reply, err := c.call(callCtx, methodWatch, body)
	if err != nil {
		return nil, 0, err
	}
	var events []Event
	if err := each(reply, 2, func(b []byte) error {
		var ev Event
		ev.Delete = integer(b, 1) == 1
		var err error
		ev.Entry, err = decodeEntry(bytesOf(b, 2))
		events = append(events, ev)
		return err
	}); err != nil {
		return nil, 0, err
	}
	return events, int64(integer(reply, 1)), nil
}

// Campaign takes the election seat for session if it is vacant, or updates
// the value if session already holds it. It returns whether session holds
// it and the holder.
func (c *Client) Campaign(ctx context.Context, name []byte, session int64, value []byte) (bool, *Entry, error) {
	body := bytesField(nil, 1, name)
	body = varintField(body, 2, uint64(session))
	body = bytesField(body, 3, value)
	reply, err := c.call(ctx, methodCampaign, body)
	if err != nil {
		return false, nil, err
	}
	leader, err := leaderOf(reply)
	return integer(reply, 1) != 0, leader, err
}

// Resign vacates the seat if session holds it.
func (c *Client) Resign(ctx context.Context, name []byte, session int64) (bool, error) {
	return c.resign(ctx, name, session, false)
}

// ForceResign vacates the seat whoever holds it: only for TiDB's upgrade
// start, which runs under the bootstrap's distributed lock.
func (c *Client) ForceResign(ctx context.Context, name []byte, session int64) error {
	_, err := c.resign(ctx, name, session, true)
	return err
}

func (c *Client) resign(ctx context.Context, name []byte, session int64, force bool) (bool, error) {
	body := bytesField(nil, 1, name)
	body = varintField(body, 2, uint64(session))
	if force {
		body = varintField(body, 3, 1)
	}
	reply, err := c.call(ctx, methodResign, body)
	if err != nil {
		return false, err
	}
	return integer(reply, 2) != 0, nil
}

// Leader is the seat's holder, or nil.
func (c *Client) Leader(ctx context.Context, name []byte) (*Entry, error) {
	reply, err := c.call(ctx, methodLeader, bytesField(nil, 1, name))
	if err != nil {
		return nil, err
	}
	return leaderOf(reply)
}

func leaderOf(reply []byte) (*Entry, error) {
	b := bytesOf(reply, 2)
	if b == nil {
		return nil, nil
	}
	e, err := decodeEntry(b)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func decodeEntry(b []byte) (Entry, error) {
	var e Entry
	err := fields(b, func(n protowire.Number, v uint64, data []byte) {
		switch n {
		case 1:
			e.Key = append([]byte(nil), data...)
		case 2:
			e.Value = append([]byte(nil), data...)
		case 3:
			e.Session = int64(v)
		case 4:
			e.Revision = int64(v)
		case 5:
			e.Created = int64(v)
		}
	})
	return e, err
}

func varintField(b []byte, n protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, n, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func bytesField(b []byte, n protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, n, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

// fields visits every field; varints get v, length-delimited fields data.
func fields(b []byte, visit func(n protowire.Number, v uint64, data []byte)) error {
	for len(b) > 0 {
		n, t, l := protowire.ConsumeTag(b)
		if l < 0 {
			return protowire.ParseError(l)
		}
		b = b[l:]
		switch t {
		case protowire.VarintType:
			v, l := protowire.ConsumeVarint(b)
			if l < 0 {
				return protowire.ParseError(l)
			}
			visit(n, v, nil)
			b = b[l:]
		case protowire.BytesType:
			v, l := protowire.ConsumeBytes(b)
			if l < 0 {
				return protowire.ParseError(l)
			}
			visit(n, 0, v)
			b = b[l:]
		default:
			l := protowire.ConsumeFieldValue(n, t, b)
			if l < 0 {
				return protowire.ParseError(l)
			}
			b = b[l:]
		}
	}
	return nil
}

func integer(b []byte, tag protowire.Number) uint64 {
	var out uint64
	_ = fields(b, func(n protowire.Number, v uint64, _ []byte) {
		if n == tag {
			out = v
		}
	})
	return out
}

func bytesOf(b []byte, tag protowire.Number) []byte {
	var out []byte
	_ = fields(b, func(n protowire.Number, _ uint64, data []byte) {
		if n == tag {
			out = data
		}
	})
	return out
}

func each(b []byte, tag protowire.Number, visit func([]byte) error) error {
	var err error
	ferr := fields(b, func(n protowire.Number, _ uint64, data []byte) {
		if n == tag && err == nil {
			err = visit(data)
		}
	})
	if ferr != nil {
		return ferr
	}
	return err
}

func replyError(reply []byte) (uint64, string) {
	e := bytesOf(reply, 15)
	if e == nil {
		return 0, ""
	}
	return integer(e, 1), string(bytesOf(e, 2))
}
