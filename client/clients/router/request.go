// Copyright 2024 TiKV Project Authors.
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

package router

import (
	"bytes"
	"context"
	stderrors "errors"
	"runtime/trace"
	"sync"
	"time"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
)

// Request is a region info request.
type Request struct {
	requestCtx context.Context
	clientCtx  context.Context

	// The query kind is encoded without a separate discriminator. GetRegion and
	// GetPrevRegion always set a non-nil (possibly empty) key field; otherwise,
	// id is used by GetRegionByID, including Region ID 0.
	// key is non-nil for GetRegion requests.
	key []byte
	// prevKey is non-nil for GetPrevRegion requests.
	prevKey []byte
	// id is the requested Region ID when both key and prevKey are nil.
	id uint64

	options opt.GetRegionOp

	done chan error
	// region will be set after the request is done.
	region *Region

	// Runtime fields.
	start time.Time
	pool  *sync.Pool
}

func (req *Request) tryDone(err error) {
	select {
	case req.done <- err:
	default:
	}
}

func (req *Request) wait() (*Region, error) {
	start := time.Now()
	metrics.CmdDurationQueryRegionAsyncWait.Observe(start.Sub(req.start).Seconds())
	select {
	case err := <-req.done:
		defer req.pool.Put(req)
		defer trace.StartRegion(req.requestCtx, "pdclient.regionReqDone").End()
		now := time.Now()
		if err != nil {
			if req.clientCtx.Err() != nil && req.requestCtx.Err() == nil {
				return nil, errs.ErrClientRouterClosed
			}
			if errs.IsUnimplemented(err) || stderrors.Is(err, errs.ErrClientRouterClosed) {
				return nil, err
			}
			metrics.CmdFailedDurationQueryRegionWait.Observe(now.Sub(start).Seconds())
			metrics.CmdFailedDurationQueryRegion.Observe(now.Sub(req.start).Seconds())
			return nil, errors.WithStack(err)
		}
		metrics.CmdDurationQueryRegionWait.Observe(now.Sub(start).Seconds())
		metrics.CmdDurationQueryRegion.Observe(now.Sub(req.start).Seconds())
		return req.region, nil
	case <-req.requestCtx.Done():
		return nil, errors.WithStack(req.requestCtx.Err())
	case <-req.clientCtx.Done():
		if req.requestCtx.Err() != nil {
			return nil, errors.WithStack(req.requestCtx.Err())
		}
		return nil, errs.ErrClientRouterClosed
	}
}

func cloneKey(key []byte) []byte {
	if len(key) == 0 {
		return []byte{}
	}
	return bytes.Clone(key)
}

func (c *Cli) checkEnqueueCtx(ctx context.Context) error {
	if c.ctx.Err() != nil {
		return errs.ErrClientRouterClosed
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (c *Cli) enqueueAndWait(ctx context.Context, req *Request) (*Region, error) {
	select {
	case c.requestCh <- req:
		return req.wait()
	case <-c.ctx.Done():
		c.reqPool.Put(req)
		if err := ctx.Err(); err != nil {
			return nil, errors.WithStack(err)
		}
		return nil, errs.ErrClientRouterClosed
	case <-ctx.Done():
		c.reqPool.Put(req)
		return nil, errors.WithStack(ctx.Err())
	}
}

// GetRegion implements the Client interface.
func (c *Cli) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*Region, error) {
	var op opt.GetRegionOp
	op.Apply(opts...)
	return c.GetRegionWithOp(ctx, key, op)
}

// GetRegionWithOp gets a region using pre-resolved options.
func (c *Cli) GetRegionWithOp(ctx context.Context, key []byte, op opt.GetRegionOp) (*Region, error) {
	if !c.canRoute(op) {
		return nil, errQueryRegionUnimplemented
	}
	if err := c.checkEnqueueCtx(ctx); err != nil {
		return nil, err
	}
	req := c.newRequest(ctx, op)
	req.key = cloneKey(key)
	return c.enqueueAndWait(ctx, req)
}

// GetPrevRegion implements the Client interface.
func (c *Cli) GetPrevRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*Region, error) {
	var op opt.GetRegionOp
	op.Apply(opts...)
	return c.GetPrevRegionWithOp(ctx, key, op)
}

// GetPrevRegionWithOp gets the previous region using pre-resolved options.
func (c *Cli) GetPrevRegionWithOp(ctx context.Context, key []byte, op opt.GetRegionOp) (*Region, error) {
	if !c.canRoute(op) {
		return nil, errQueryRegionUnimplemented
	}
	if err := c.checkEnqueueCtx(ctx); err != nil {
		return nil, err
	}
	req := c.newRequest(ctx, op)
	req.prevKey = cloneKey(key)
	return c.enqueueAndWait(ctx, req)
}

// GetRegionByID implements the Client interface.
func (c *Cli) GetRegionByID(ctx context.Context, regionID uint64, opts ...opt.GetRegionOption) (*Region, error) {
	var op opt.GetRegionOp
	op.Apply(opts...)
	return c.GetRegionByIDWithOp(ctx, regionID, op)
}

// GetRegionByIDWithOp gets a region by ID using pre-resolved options.
func (c *Cli) GetRegionByIDWithOp(ctx context.Context, regionID uint64, op opt.GetRegionOp) (*Region, error) {
	if !c.canRoute(op) {
		return nil, errQueryRegionUnimplemented
	}
	if err := c.checkEnqueueCtx(ctx); err != nil {
		return nil, err
	}
	req := c.newRequest(ctx, op)
	req.id = regionID
	return c.enqueueAndWait(ctx, req)
}
