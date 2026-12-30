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

package wire

import (
	"time"

	"context"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

// The expected bytes come from dist-kv's reference encoder,
// scripts/exec_wire.py v3_execute, on the same requests.
func TestEncodeMatchesDistKVReference(t *testing.T) {
	tenant := uint32(3)
	position := make([]byte, SnapshotLen)
	for i := range position {
		position[i] = byte(i)
	}
	for name, c := range map[string]struct {
		request Request
		want    string
	}{
		"snapshot": {Request{Client: 7, Sequence: 9, At: &Timestamp{HLC: 1_735_084_800_123_456, Node: 0xffffffff},
			Reads: []Read{{Key: []byte("tk1")}, {Key: []byte("ta"), Range: true, End: []byte("tz")}, {Key: []byte("m"), Range: true}}},
			"080710093a1108001080c8a895e999a83118ffffffff0f1a050a03746b311a08120274611a02747a1a0312016d"},
		"closed": {Request{Client: 7, Sequence: 10, Tenant: &tenant, Closed: true, Reads: []Read{{Key: []byte("tk1")}}},
			"0807100a300340011a050a03746b31"},
		"commit": {Request{Client: 7, Sequence: 11,
			Guards: []Guard{{Key: []byte("tk"), Expected: []byte("v")}, {Key: []byte("tk2"), Absent: true},
				{Key: []byte("tk"), Since: position}},
			Writes: []Write{{Key: []byte("tk"), Value: []byte("v2")}, {Key: []byte("tk3")},
				{Key: []byte("ta"), Range: true, End: []byte("tb")}}},
			"0807100b22070a02746b12017622050a03746b3222331a02746b2203746b002a28000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20212223242526272a080a02746b120276322a050a03746b332a081a02746122027462"},
		"page": {Request{Client: 7, Sequence: 12, At: &Timestamp{HLC: 1_735_084_800_123_456, Node: 0xffffffff},
			Reads: []Read{{Key: []byte("ta"), Range: true, End: []byte("tz"),
				Page: &Page{Limit: 100, Bytes: 5000, Reverse: true, KeyOnly: true}}}},
			"0807100c3a1108001080c8a895e999a83118ffffffff0f1a11120274611a02747a206428882730013801"},
		"history": {Request{Client: 7, Sequence: 14, At: &Timestamp{HLC: 1_735_084_800_123_456, Node: 0xffffffff},
			Reads: []Read{{Key: []byte("mDiff")}}, History: true},
			"0807100e3a1108001080c8a895e999a83118ffffffff0f50011a070a056d44696666"},
		"page-limit": {Request{Client: 7, Sequence: 13, At: &Timestamp{HLC: 1_735_084_800_123_456, Node: 0xffffffff},
			Reads: []Read{{Key: []byte("ta"), Range: true, Page: &Page{Limit: 3}}}},
			"0807100d3a1108001080c8a895e999a83118ffffffff0f1a06120274612003"},
	} {
		got, err := c.request.Encode()
		require.NoError(t, err, name)
		require.Equal(t, c.want, hex.EncodeToString(got), name)
	}
}

func TestEncodeRefusesMalformedRequests(t *testing.T) {
	at := &Timestamp{HLC: 1, Node: 1}
	for name, r := range map[string]Request{
		"no client":         {Sequence: 1, Reads: []Read{{Key: []byte("t")}}},
		"no sequence":       {Client: 1, Reads: []Read{{Key: []byte("t")}}},
		"at and closed":     {Client: 1, Sequence: 1, At: at, Closed: true},
		"snapshot writes":   {Client: 1, Sequence: 1, At: at, Writes: []Write{{Key: []byte("t"), Value: []byte{}}}},
		"0x00 key":          {Client: 1, Sequence: 1, Reads: []Read{{Key: []byte{0, 1}}}},
		"empty key":         {Client: 1, Sequence: 1, Writes: []Write{{Key: nil}}},
		"empty range":       {Client: 1, Sequence: 1, Reads: []Read{{Key: []byte("b"), Range: true, End: []byte("a")}}},
		"short position":    {Client: 1, Sequence: 1, Guards: []Guard{{Key: []byte("t"), Since: []byte{1}}}},
		"value and absence": {Client: 1, Sequence: 1, Guards: []Guard{{Key: []byte("t"), Expected: []byte{}, Absent: true}}},
		"neither":           {Client: 1, Sequence: 1, Guards: []Guard{{Key: []byte("t")}}},
	} {
		_, err := r.Encode()
		require.Error(t, err, name)
	}
}

func timestamp(t Timestamp) []byte { return t.encode(nil) }

func response(fieldsOf ...[]byte) []byte {
	var out []byte
	for _, f := range fieldsOf {
		out = append(out, f...)
	}
	return out
}

func bytesField(number protowire.Number, value []byte) []byte {
	return appendBytes(nil, number, value)
}

func varintField(number protowire.Number, value uint64) []byte {
	out := protowire.AppendTag(nil, number, protowire.VarintType)
	return protowire.AppendVarint(out, value)
}

func TestDecodeResponse(t *testing.T) {
	commit := Timestamp{HLC: 1<<62 | 12345, Node: 4}
	position := make([]byte, SnapshotLen)
	r, err := DecodeResponse(response(
		bytesField(1, timestamp(commit)),
		varintField(2, 0),
		varintField(3, 2),
		bytesField(4, append(bytesField(1, []byte("ta")), bytesField(2, []byte("1"))...)),
		bytesField(4, bytesField(1, []byte("tb"))),
		bytesField(6, position),
		bytesField(7, []byte{1, 2}), // a checksum: skipped
	))
	require.NoError(t, err)
	require.Equal(t, commit, r.Commit)
	require.False(t, r.Matched)
	require.Equal(t, 1, r.Failed)
	require.Equal(t, []Row{{[]byte("ta"), []byte("1")}, {[]byte("tb"), []byte{}}}, r.Rows)
	require.Equal(t, position, r.Snapshot)
	require.Nil(t, r.Code)

	r, err = DecodeResponse(bytesField(5, varintField(1, uint64(IdentityMismatch))))
	require.NoError(t, err)
	require.Equal(t, IdentityMismatch, *r.Code)
	require.Equal(t, -1, r.Failed)

	for name, bad := range map[string][]byte{
		"short position":   bytesField(6, []byte{1}),
		"zero guard index": varintField(3, 0),
		"wide timestamp":   bytesField(1, varintField(1, 16)),
		"truncated":        {0x0a, 5, 1},
	} {
		_, err := DecodeResponse(bad)
		require.Error(t, err, name)
	}
}

type script struct {
	replies []func(reply any) error
	bodies  [][]byte
}

func (s *script) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	if method != ExecuteMethod {
		return status.Error(codes.Unimplemented, method)
	}
	s.bodies = append(s.bodies, args.(*frame).data)
	next := s.replies[0]
	s.replies = s.replies[1:]
	return next(reply)
}

func answer(data []byte) func(any) error {
	return func(reply any) error {
		reply.(*frame).data = data
		return nil
	}
}

func TestExecuteRetriesIdenticalBytesUntilDecided(t *testing.T) {
	s := &script{replies: []func(any) error{
		func(any) error { return status.Error(codes.Unavailable, "router restarting") },
		answer(bytesField(5, varintField(1, uint64(Busy)))),
		answer(bytesField(5, varintField(1, uint64(Faulted)))),
		answer(varintField(2, 1)),
	}}
	c := NewClient(s)
	c.Backoff = 0
	r, err := c.Execute(context.Background(), &Request{Client: 1, Sequence: 2, Writes: []Write{{Key: []byte("t"), Value: []byte("v")}}})
	require.NoError(t, err)
	require.True(t, r.Matched)
	require.Len(t, s.bodies, 4)
	for _, body := range s.bodies[1:] {
		require.Equal(t, s.bodies[0], body)
	}
}

func TestExecuteReturnsDecidedFailures(t *testing.T) {
	for _, code := range []Code{Invalid, Aborted, IdentityMismatch, Storage, NoSpace} {
		s := &script{replies: []func(any) error{answer(bytesField(5, varintField(1, uint64(code))))}}
		_, err := NewClient(s).Execute(context.Background(), &Request{Client: 1, Sequence: 2, Reads: []Read{{Key: []byte("t")}}})
		var failure *Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, code, failure.Code)
		require.Len(t, s.bodies, 1)
	}
	s := &script{replies: []func(any) error{func(any) error { return status.Error(codes.PermissionDenied, "no") }}}
	_, err := NewClient(s).Execute(context.Background(), &Request{Client: 1, Sequence: 2, Reads: []Read{{Key: []byte("t")}}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestExecuteStopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &script{replies: []func(any) error{func(any) error {
		cancel()
		return status.Error(codes.Unavailable, "down")
	}}}
	_, err := NewClient(s).Execute(ctx, &Request{Client: 1, Sequence: 2, Reads: []Read{{Key: []byte("t")}}})
	require.ErrorIs(t, err, context.Canceled)
}

func TestPagePlacementAndMore(t *testing.T) {
	at := &Timestamp{HLC: 1, Node: 1}
	page := &Page{Limit: 1}
	for name, r := range map[string]Request{
		"not a snapshot": {Client: 1, Sequence: 1, Reads: []Read{{Key: []byte("ta"), Range: true, Page: page}}},
		"point read":     {Client: 1, Sequence: 1, At: at, Reads: []Read{{Key: []byte("ta"), Page: page}}},
		"several reads": {Client: 1, Sequence: 1, At: at, Reads: []Read{
			{Key: []byte("ta"), Range: true, Page: page}, {Key: []byte("tb")}}},
		"above the row cap":  {Client: 1, Sequence: 1, At: at, Reads: []Read{{Key: []byte("ta"), Range: true, Page: &Page{Limit: MaxPageRows + 1}}}},
		"above the byte cap": {Client: 1, Sequence: 1, At: at, Reads: []Read{{Key: []byte("ta"), Range: true, Page: &Page{Bytes: MaxPageBytes + 1}}}},
	} {
		_, err := r.Encode()
		require.Error(t, err, name)
	}
	got, err := DecodeResponse([]byte{0x22, 0x04, 0x0a, 0x02, 't', 'a', 0x70, 0x01})
	require.NoError(t, err)
	require.True(t, got.More)
	require.Equal(t, []Row{{Key: []byte("ta"), Value: []byte{}}}, got.Rows, "a key-only row has no value")
	got, err = DecodeResponse([]byte{0x22, 0x04, 0x0a, 0x02, 't', 'a'})
	require.NoError(t, err)
	require.False(t, got.More)
}

func TestHistoryRead(t *testing.T) {
	at := &Timestamp{HLC: 1, Node: 1}
	for name, r := range map[string]Request{
		"no snapshot": {Client: 1, Sequence: 1, History: true, Reads: []Read{{Key: []byte("tk")}}},
		"range":       {Client: 1, Sequence: 1, At: at, History: true, Reads: []Read{{Key: []byte("tk"), Range: true}}},
		"two keys":    {Client: 1, Sequence: 1, At: at, History: true, Reads: []Read{{Key: []byte("tk")}, {Key: []byte("tl")}}},
	} {
		_, err := r.Encode()
		require.Error(t, err, name)
	}
	stamp := func(hlc uint64) []byte { return (&Timestamp{HLC: hlc, Node: 2}).encode(nil) }
	version := func(hlc uint64, value []byte) []byte {
		inner := appendBytes(nil, 1, stamp(hlc))
		if value != nil {
			inner = appendBytes(inner, 2, value)
		}
		return appendBytes(nil, 8, inner)
	}
	data := append(version(10, []byte("v1")), version(20, nil)...)
	data = append(data, version(30, []byte{})...)
	got, err := DecodeResponse(data)
	require.NoError(t, err)
	require.Equal(t, []Version{
		{Commit: Timestamp{HLC: 10, Node: 2}, Value: []byte("v1")},
		{Commit: Timestamp{HLC: 20, Node: 2}, Deleted: true},
		{Commit: Timestamp{HLC: 30, Node: 2}, Value: []byte{}},
	}, got.Versions, "oldest first; an absent value is a delete, an empty one a value")
}

func TestHoldMatchesDistKVReference(t *testing.T) {
	tenant := uint32(3)
	position := make([]byte, SnapshotLen)
	for i := range position {
		position[i] = byte(i)
	}
	lease := [2]uint64{7, 20}
	for name, c := range map[string]struct {
		hold Hold
		want string
	}{
		"acquire": {Hold{Client: 7, Sequence: 20, Lease: lease, Action: Acquire, TTL: 30, Snapshot: position},
			"08071014180720146001681e7228000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f2021222324252627"},
		"renew":   {Hold{Client: 7, Sequence: 21, Lease: lease, Tenant: &tenant, Action: Renew, TTL: 30}, "080710151807201460023003681e"},
		"release": {Hold{Client: 7, Sequence: 22, Lease: lease, Action: Release}, "08071016180720146003"},
	} {
		got, err := c.hold.Encode()
		require.NoError(t, err, name)
		require.Equal(t, c.want, hex.EncodeToString(got), name)
	}
	for name, h := range map[string]Hold{
		"acquire names another lease": {Client: 7, Sequence: 20, Lease: [2]uint64{7, 19}, Action: Acquire, TTL: 30, Snapshot: position},
		"acquire without snapshot":    {Client: 7, Sequence: 20, Lease: lease, Action: Acquire, TTL: 30},
		"renew names a snapshot":      {Client: 7, Sequence: 21, Lease: lease, Action: Renew, TTL: 30, Snapshot: position},
		"renew without TTL":           {Client: 7, Sequence: 21, Lease: lease, Action: Renew},
		"release with TTL":            {Client: 7, Sequence: 22, Lease: lease, Action: Release, TTL: 1},
		"no action":                   {Client: 7, Sequence: 22, Lease: lease},
		"zero identity":               {Client: 7, Lease: lease, Action: Release},
	} {
		_, err := h.Encode()
		require.Error(t, err, name)
	}
}

// silent never answers its first call, as a lost stream or a stalled
// replica does, and answers the second.
type silent struct {
	calls  int
	bodies [][]byte
}

func (s *silent) Invoke(ctx context.Context, _ string, args, reply any, _ ...grpc.CallOption) error {
	s.calls++
	s.bodies = append(s.bodies, args.(*frame).data)
	if s.calls == 1 {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	reply.(*frame).data = varintField(2, 1)
	return nil
}

// An unanswered attempt ends at Attempt and is resent with identical bytes
// (dist-kv's identity rule makes the resend answer the original outcome).
func TestUnansweredAttemptIsResent(t *testing.T) {
	s := &silent{}
	c := NewClient(s)
	c.Backoff, c.Attempt = 0, 50*time.Millisecond
	r, err := c.Execute(context.Background(), &Request{Client: 1, Sequence: 3, Writes: []Write{{Key: []byte("k"), Value: []byte("v")}}})
	require.NoError(t, err)
	require.True(t, r.Matched)
	require.Equal(t, 2, s.calls)
	require.Equal(t, s.bodies[0], s.bodies[1])

	// The caller's own deadline still ends the call.
	s = &silent{}
	c = NewClient(s)
	c.Attempt = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = c.Execute(ctx, &Request{Client: 1, Sequence: 4, Writes: []Write{{Key: []byte("k")}}})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
