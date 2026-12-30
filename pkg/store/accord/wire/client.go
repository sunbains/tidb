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
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// raw is a gRPC codec that sends and receives message bytes unchanged: the
// V3 messages are encoded here, not by generated code.
type raw struct{}

type frame struct{ data []byte }

func (raw) Name() string { return "proto" }

func (raw) Marshal(v any) ([]byte, error) { return v.(*frame).data, nil }

func (raw) Unmarshal(data []byte, v any) error {
	v.(*frame).data = append([]byte(nil), data...)
	return nil
}

// Conn is the part of a gRPC connection the client uses.
type Conn interface {
	Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error
}

// Client sends Execute requests to a dist-kv router.
type Client struct {
	conn Conn
	// Backoff is the first retry delay; it doubles up to a second.
	Backoff time.Duration
	// Attempt bounds one attempt. A call that gets no answer in time is
	// resent, identical, like a lost one: the store answers its original
	// outcome. Zero leaves attempts bounded only by the caller's context.
	Attempt time.Duration
}

// DefaultAttempt is a new client's Attempt. Commits and reads normally
// answer in well under a second; a lost stream or a stalled replica must
// not hold a caller forever.
const DefaultAttempt = 30 * time.Second

// NewClient returns a client on conn.
func NewClient(conn Conn) *Client {
	return &Client{conn: conn, Backoff: 5 * time.Millisecond, Attempt: DefaultAttempt}
}

// Execute sends r until it gets a decided answer or ctx ends. Every retry
// sends the identical bytes under the same identity, so the store answers
// the original outcome and never executes twice. A failure the store reports
// as decided (invalid, aborted, identity mismatch, storage, no space) returns
// at once as *Error.
func (c *Client) Execute(ctx context.Context, r *Request) (*Response, error) {
	body, err := r.Encode()
	if err != nil {
		return nil, err
	}
	return c.send(ctx, ExecuteMethod, body)
}

// Hold sends a snapshot lease request the same way: identical bytes until a
// decided answer.
func (c *Client) Hold(ctx context.Context, h *Hold) (*Response, error) {
	body, err := h.Encode()
	if err != nil {
		return nil, err
	}
	return c.send(ctx, SnapshotMethod, body)
}

func (c *Client) send(ctx context.Context, method string, body []byte) (*Response, error) {
	delay := c.Backoff
	for {
		reply, err := c.once(ctx, method, body)
		if err == nil {
			if reply.Code == nil {
				return reply, nil
			}
			err = &Error{Code: *reply.Code}
			if !reply.Code.Retryable() {
				return nil, err
			}
		} else if !transient(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), err)
		case <-time.After(delay):
		}
		delay = min(2*delay, time.Second)
	}
}

func (c *Client) once(ctx context.Context, method string, body []byte) (*Response, error) {
	if c.Attempt > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.Attempt)
		defer cancel()
	}
	var reply frame
	if err := c.conn.Invoke(ctx, method, &frame{data: body}, &reply, grpc.ForceCodec(raw{})); err != nil {
		return nil, err
	}
	return DecodeResponse(reply.data)
}

// transient reports whether a gRPC failure may have lost the request or its
// answer: the outcome is unknown and the same bytes are sent again.
func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Unknown:
		return true
	}
	return false
}
