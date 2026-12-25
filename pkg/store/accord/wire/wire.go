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

// Package wire speaks dist-kv's V3 transaction API (`/distkv.v3.Kv/Execute`,
// dist-kv docs/API_V3.md "Wire", src/regions/txn/v3.rs).
//
// One Execute is one Accord transaction: reads, guards and writes decided
// together. A request with a snapshot timestamp (`At`) or `Closed` is a
// replica-local read and needs no Accord round.
package wire

import (
	"bytes"
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
)

// ExecuteMethod is the gRPC method of one V3 transaction.
const ExecuteMethod = "/distkv.v3.Kv/Execute"

// SnapshotMethod holds, renews and releases snapshot leases.
const SnapshotMethod = "/distkv.v3.Kv/Snapshot"

// SnapshotLen is the length of a commit position (`snapshot` token).
const SnapshotLen = 40

// Timestamp is a dist-kv timestamp: an HLC in microseconds and the node that
// issued it.
type Timestamp struct {
	HLC  uint64
	Node uint32
}

// encode writes {1 msb, 2 lsb, 3 node}: msb holds the HLC's top 4 bits, lsb
// its low 60 bits above 4 flag bits (zero for a client), as
// src/timestamp.rs lays them out.
func (t Timestamp) encode(out []byte) []byte {
	out = protowire.AppendTag(out, 1, protowire.VarintType)
	out = protowire.AppendVarint(out, t.HLC>>60)
	out = protowire.AppendTag(out, 2, protowire.VarintType)
	out = protowire.AppendVarint(out, (t.HLC&(1<<60-1))<<4)
	out = protowire.AppendTag(out, 3, protowire.VarintType)
	return protowire.AppendVarint(out, uint64(t.Node))
}

func decodeTimestamp(data []byte) (Timestamp, error) {
	var msb, lsb, node uint64
	err := fields(data, func(number protowire.Number, typ protowire.Type, value []byte, n uint64) error {
		switch {
		case number == 1 && typ == protowire.VarintType:
			msb = n
		case number == 2 && typ == protowire.VarintType:
			lsb = n
		case number == 3 && typ == protowire.VarintType:
			node = n
		default:
			return errors.New("timestamp field")
		}
		return nil
	})
	if err != nil {
		return Timestamp{}, err
	}
	if msb>>4 != 0 || node > 1<<32-1 {
		return Timestamp{}, errors.New("noncanonical timestamp")
	}
	return Timestamp{HLC: msb<<60 | lsb>>4, Node: uint32(node)}, nil
}

// Read is a point read (End nil and !Range) or a range [Start, End); a nil
// End in a range is unbounded.
type Read struct {
	Key   []byte
	Range bool
	End   []byte
	// Page bounds a range read (dist-kv#530). It is allowed only on the one
	// range read of a snapshot request, which pages with the default bounds
	// even when Page is nil.
	Page *Page
}

// Page bounds one page of a snapshot range read. Zero bounds are dist-kv's
// defaults, which are also its caps: MaxPageRows rows and MaxPageBytes
// bytes, counting 16 + key + value bytes a row.
type Page struct {
	Limit   uint32
	Bytes   uint32
	Reverse bool
	KeyOnly bool
}

// dist-kv's page caps (src/regions/txn/v3.rs, #530).
const (
	MaxPageRows  = 4096
	MaxPageBytes = 1<<20 - 4096
)

// Guard is a value guard (the key holds Expected; Absent: it holds nothing)
// or, when Since is set, "unchanged since": nothing in [Key, End) committed
// after the commit position Since. End nil with Since set guards one key.
type Guard struct {
	Key      []byte
	Expected []byte
	Absent   bool
	End      []byte
	Since    []byte
}

// Write is a put (Value non-nil), a delete (Value nil, !Range) or a range
// delete of [Key, End).
type Write struct {
	Key   []byte
	Value []byte
	Range bool
	End   []byte
}

// Request is one ExecuteRequest.
type Request struct {
	Client   uint32
	Sequence uint64
	Tenant   *uint32
	At       *Timestamp
	Closed   bool
	Reads    []Read
	Guards   []Guard
	Writes   []Write
	// History asks for the versions of the one point read at or below the
	// snapshot (field 10): the admin history read that replaces TiKV's
	// MvccGetByKey.
	History bool
}

// HoldAction is a snapshot lease request's action (field 12).
type HoldAction uint8

// The lease actions.
const (
	Acquire HoldAction = 1
	Renew   HoldAction = 2
	Release HoldAction = 3
)

// Hold is a /distkv.v3.Kv/Snapshot request. A lease protects history at or
// above its snapshot from reclamation until released or expired; it does not
// prevent conflicts. Acquire's invocation identity becomes the lease's
// identity (Lease); renew and release name that lease and use their own
// fresh invocation identity.
type Hold struct {
	Client   uint32 // invocation
	Sequence uint64
	Lease    [2]uint64 // acquisition client and sequence
	Tenant   *uint32
	Action   HoldAction
	TTL      uint64 // seconds, for acquire and renew
	Snapshot []byte // the 40-byte token, acquire only
}

// maxTTL is the largest TTL in seconds whose microseconds fit 64 bits.
const maxTTL = math.MaxUint64 / 1_000_000

// Encode writes the request, refusing what dist-kv refuses.
func (h *Hold) Encode() ([]byte, error) {
	if h.Client == 0 || h.Sequence == 0 || h.Lease[0] == 0 || h.Lease[1] == 0 {
		return nil, errors.New("snapshot hold identities are nonzero")
	}
	switch h.Action {
	case Acquire:
		if h.Lease != [2]uint64{uint64(h.Client), h.Sequence} || len(h.Snapshot) != SnapshotLen {
			return nil, errors.New("an acquisition is its own lease, at a 40-byte snapshot")
		}
	case Renew, Release:
		if h.Snapshot != nil {
			return nil, errors.New("only an acquisition names the snapshot")
		}
	default:
		return nil, errors.New("snapshot hold action")
	}
	if (h.Action == Release) != (h.TTL == 0) || h.TTL > maxTTL {
		return nil, errors.New("acquire and renew take a positive TTL; release none")
	}
	out := make([]byte, 0, 64)
	out = appendVarint(out, 1, uint64(h.Client))
	out = appendVarint(out, 2, h.Sequence)
	out = appendVarint(out, 3, h.Lease[0])
	out = appendVarint(out, 4, h.Lease[1])
	out = appendVarint(out, 12, uint64(h.Action))
	if h.Tenant != nil {
		out = protowire.AppendTag(out, 6, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(*h.Tenant))
	}
	out = appendVarint(out, 13, h.TTL)
	if h.Snapshot != nil {
		out = appendBytes(out, 14, h.Snapshot)
	}
	return out, nil
}

// Version is one committed version a history read returned.
type Version struct {
	Commit  Timestamp // the version's executeAt
	Value   []byte
	Deleted bool
}

// Row is one key and value a read returned.
type Row struct {
	Key, Value []byte
}

// Response is one ExecuteResponse.
type Response struct {
	Commit   Timestamp
	Matched  bool
	Failed   int // index of the first failed guard, or -1
	Rows     []Row
	Code     *Code
	Snapshot []byte
	// Versions are a history read's versions, oldest first, at most the
	// newest 1024 at or below the snapshot.
	Versions []Version
	// More is a paged read stopped by its bound with rows left: resume
	// after the last row (forward) or before it (reverse).
	More bool
}

// Code is a V3 wire failure code (src/wire.rs Failure).
type Code uint64

// The failure codes.
const (
	Invalid          Code = 0
	Busy             Code = 1
	Capacity         Code = 2
	Storage          Code = 3
	Faulted          Code = 4
	Transport        Code = 5
	Aborted          Code = 6
	NoSpace          Code = 7
	DependencyLimit  Code = 8
	IdentityMismatch Code = 14
	// SnapshotTooOld: the read's timestamp is below the retention floor (the
	// GC safe point). Definitely not answered; re-read at a newer snapshot
	// (dist-kv#535).
	SnapshotTooOld Code = 16
)

// Retryable reports whether the same request bytes may be sent again: the
// failure left the outcome unknown or refused the request without deciding.
// A retry with the same identity returns the original outcome.
func (c Code) Retryable() bool {
	switch c {
	case Busy, Capacity, Faulted, Transport, DependencyLimit:
		return true
	}
	return false
}

func (c Code) String() string {
	switch c {
	case Invalid:
		return "invalid"
	case Busy:
		return "busy"
	case Capacity:
		return "capacity"
	case Storage:
		return "storage"
	case Faulted:
		return "faulted"
	case Transport:
		return "transport"
	case Aborted:
		return "aborted"
	case NoSpace:
		return "no space"
	case DependencyLimit:
		return "dependency limit"
	case IdentityMismatch:
		return "identity mismatch"
	case SnapshotTooOld:
		return "snapshot too old"
	}
	return fmt.Sprintf("code %d", uint64(c))
}

// Error is a V3 failure reply.
type Error struct{ Code Code }

func (e *Error) Error() string { return "dist-kv execute: " + e.Code.String() }

// Encode writes the request. The default keyspace owns keys from 0x01 on, so
// a key starting 0x00 is refused here rather than by the store.
func (r *Request) Encode() ([]byte, error) {
	if r.Client == 0 || r.Sequence == 0 {
		return nil, errors.New("execute identity is (nonzero client, nonzero sequence)")
	}
	if r.At != nil && r.Closed {
		return nil, errors.New("execute reads at a timestamp or the closed timestamp, not both")
	}
	snapshot := r.At != nil || r.Closed
	if snapshot && (len(r.Guards) > 0 || len(r.Writes) > 0) {
		return nil, errors.New("a snapshot read has no guards or writes")
	}
	out := make([]byte, 0, 64)
	out = protowire.AppendTag(out, 1, protowire.VarintType)
	out = protowire.AppendVarint(out, uint64(r.Client))
	out = protowire.AppendTag(out, 2, protowire.VarintType)
	out = protowire.AppendVarint(out, r.Sequence)
	if r.Tenant != nil {
		out = protowire.AppendTag(out, 6, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(*r.Tenant))
	}
	if r.At != nil {
		out = protowire.AppendTag(out, 7, protowire.BytesType)
		out = protowire.AppendBytes(out, r.At.encode(nil))
	}
	if r.Closed {
		out = protowire.AppendTag(out, 8, protowire.VarintType)
		out = protowire.AppendVarint(out, 1)
	}
	out = appendVarint(out, 10, boolVarint(r.History))
	if r.History && (!snapshot || len(r.Reads) != 1 || r.Reads[0].Range || r.Reads[0].Page != nil) {
		return nil, errors.New("a history read is one point read of a snapshot request")
	}
	for _, read := range r.Reads {
		if read.Page != nil && (!snapshot || len(r.Reads) != 1 || !read.Range) {
			return nil, errors.New("a page bounds the one range read of a snapshot request")
		}
	}
	var inner []byte
	for _, read := range r.Reads {
		if err := r.checkKey(read.Key); err != nil {
			return nil, err
		}
		inner = inner[:0]
		if read.Range {
			inner = appendBytes(inner, 2, read.Key)
			if read.End != nil {
				if bytes.Compare(read.End, read.Key) <= 0 {
					return nil, errors.New("empty read range")
				}
				inner = appendBytes(inner, 3, read.End)
			}
			if pg := read.Page; pg != nil {
				if pg.Limit > MaxPageRows || pg.Bytes > MaxPageBytes {
					return nil, errors.New("a page bound is above dist-kv's cap")
				}
				inner = appendVarint(inner, 4, uint64(pg.Limit))
				inner = appendVarint(inner, 5, uint64(pg.Bytes))
				inner = appendVarint(inner, 6, boolVarint(pg.Reverse))
				inner = appendVarint(inner, 7, boolVarint(pg.KeyOnly))
			}
		} else {
			inner = appendBytes(inner, 1, read.Key)
		}
		out = appendBytes(out, 3, inner)
	}
	for _, guard := range r.Guards {
		if err := r.checkKey(guard.Key); err != nil {
			return nil, err
		}
		inner = inner[:0]
		if guard.Since != nil {
			if len(guard.Since) != SnapshotLen || guard.Expected != nil || guard.Absent {
				return nil, errors.New("an unchanged guard has a 40-byte position and no value")
			}
			end := guard.End
			if end == nil {
				end = append(append([]byte{}, guard.Key...), 0)
			}
			inner = appendBytes(inner, 3, guard.Key)
			inner = appendBytes(inner, 4, end)
			inner = appendBytes(inner, 5, guard.Since)
		} else {
			if guard.Absent == (guard.Expected != nil) || guard.End != nil {
				return nil, errors.New("a value guard expects a value or absence")
			}
			inner = appendBytes(inner, 1, guard.Key)
			if !guard.Absent {
				inner = appendBytes(inner, 2, guard.Expected)
			}
		}
		out = appendBytes(out, 4, inner)
	}
	for _, write := range r.Writes {
		if err := r.checkKey(write.Key); err != nil {
			return nil, err
		}
		inner = inner[:0]
		switch {
		case write.Range:
			if write.Value != nil {
				return nil, errors.New("a range delete has no value")
			}
			inner = appendBytes(inner, 3, write.Key)
			if write.End != nil {
				inner = appendBytes(inner, 4, write.End)
			}
		case write.Value != nil:
			inner = appendBytes(inner, 1, write.Key)
			inner = appendBytes(inner, 2, write.Value)
		default:
			inner = appendBytes(inner, 1, write.Key)
		}
		out = appendBytes(out, 5, inner)
	}
	return out, nil
}

func (r *Request) checkKey(key []byte) error {
	if r.Tenant == nil && (len(key) == 0 || key[0] == 0) {
		return errors.New("default-keyspace keys start at 0x01")
	}
	return nil
}

func appendBytes(out []byte, number protowire.Number, value []byte) []byte {
	out = protowire.AppendTag(out, number, protowire.BytesType)
	return protowire.AppendBytes(out, value)
}

// DecodeResponse reads an ExecuteResponse. Fields this client does not use
// (checksums, history, consistency, staging) are skipped.
func DecodeResponse(data []byte) (*Response, error) {
	r := &Response{Failed: -1}
	err := fields(data, func(number protowire.Number, typ protowire.Type, value []byte, n uint64) error {
		switch {
		case number == 1 && typ == protowire.BytesType:
			commit, err := decodeTimestamp(value)
			if err != nil {
				return err
			}
			r.Commit = commit
		case number == 2 && typ == protowire.VarintType:
			r.Matched = n == 1
		case number == 3 && typ == protowire.VarintType:
			if n == 0 {
				return errors.New("failed guard index is 1-based")
			}
			r.Failed = int(n - 1)
		case number == 4 && typ == protowire.BytesType:
			var row Row
			if err := fields(value, func(number protowire.Number, typ protowire.Type, value []byte, _ uint64) error {
				switch {
				case number == 1 && typ == protowire.BytesType:
					row.Key = value
				case number == 2 && typ == protowire.BytesType:
					row.Value = value
				default:
					return errors.New("row field")
				}
				return nil
			}); err != nil {
				return err
			}
			if row.Value == nil {
				row.Value = []byte{}
			}
			r.Rows = append(r.Rows, row)
		case number == 5 && typ == protowire.BytesType:
			code := Invalid
			if err := fields(value, func(number protowire.Number, typ protowire.Type, _ []byte, n uint64) error {
				if number == 1 && typ == protowire.VarintType {
					code = Code(n)
				}
				return nil
			}); err != nil {
				return err
			}
			r.Code = &code
		case number == 8 && typ == protowire.BytesType:
			v := Version{Deleted: true}
			if err := fields(value, func(number protowire.Number, typ protowire.Type, value []byte, _ uint64) error {
				switch {
				case number == 1 && typ == protowire.BytesType:
					commit, err := decodeTimestamp(value)
					if err != nil {
						return err
					}
					v.Commit = commit
				case number == 2 && typ == protowire.BytesType:
					v.Value, v.Deleted = value, false
				default:
					return errors.New("version field")
				}
				return nil
			}); err != nil {
				return err
			}
			r.Versions = append(r.Versions, v)
		case number == 14 && typ == protowire.VarintType:
			r.More = n == 1
		case number == 6 && typ == protowire.BytesType:
			if len(value) != SnapshotLen {
				return errors.New("snapshot position length")
			}
			r.Snapshot = value
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("dist-kv execute response: %w", err)
	}
	return r, nil
}

// appendVarint appends a nonzero varint field; zero is the field's absence.
func appendVarint(out []byte, number protowire.Number, v uint64) []byte {
	if v == 0 {
		return out
	}
	out = protowire.AppendTag(out, number, protowire.VarintType)
	return protowire.AppendVarint(out, v)
}

func boolVarint(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// fields calls visit for every field of a protobuf message, giving a
// length-delimited field's bytes or a varint's value.
func fields(data []byte, visit func(protowire.Number, protowire.Type, []byte, uint64) error) error {
	for len(data) > 0 {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
		var value []byte
		var scalar uint64
		switch typ {
		case protowire.VarintType:
			scalar, n = protowire.ConsumeVarint(data)
		case protowire.BytesType:
			value, n = protowire.ConsumeBytes(data)
		default:
			n = protowire.ConsumeFieldValue(number, typ, data)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
		if typ == protowire.VarintType || typ == protowire.BytesType {
			if err := visit(number, typ, value, scalar); err != nil {
				return err
			}
		}
	}
	return nil
}
