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

package connectionctx

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
)

// ConnectionCtx wraps the stream connection with its context info.
type ConnectionCtx[T any] struct {
	Ctx    context.Context
	Cancel context.CancelFunc
	// Current URL of the stream connection.
	StreamURL string
	// Current stream to send the gRPC requests.
	Stream T
}

// Manager is used to manage the connection contexts.
type Manager[T any] struct {
	sync.RWMutex
	connectionCtxs map[string]*ConnectionCtx[T]
	// snapshot holds an immutable slice copy of connectionCtxs values so RandomlyPick
	// is lock-free and O(1) on the TSO hot path.
	snapshot atomic.Pointer[[]*ConnectionCtx[T]]
	// onEvict is called with the stream of a connection context right before the context is
	// canceled because GC, CleanAllAndStore or an overwriting Store evicts it.
	onEvict func(T)
}

// NewManager is used to create a new connection context manager.
func NewManager[T any]() *Manager[T] {
	return NewManagerWithEvictHook[T](nil)
}

// NewManagerWithEvictHook creates a connection context manager that calls onEvict with the
// stream of a connection context before canceling it for being evicted, so that the stream
// can tell its pending requests to retry with another connection.
func NewManagerWithEvictHook[T any](onEvict func(T)) *Manager[T] {
	return &Manager[T]{
		connectionCtxs: make(map[string]*ConnectionCtx[T], 3),
		onEvict:        onEvict,
	}
}

// Exist is used to check if the connection context exists by the given URL.
func (c *Manager[T]) Exist(url string) bool {
	c.RLock()
	defer c.RUnlock()
	_, ok := c.connectionCtxs[url]
	return ok
}

// Store is used to store the connection context, `overwrite` is used to force the store operation
// no matter whether the connection context exists before, which is false by default.
// Overwriting evicts the existing connection context of the url.
// It returns whether the manager took ownership of ctx/cancel/stream. If false, the caller
// must cancel ctx to avoid leaking the stream and its associated resources.
func (c *Manager[T]) Store(ctx context.Context, cancel context.CancelFunc, url string, stream T, overwrite ...bool) bool {
	c.Lock()
	defer c.Unlock()
	overwriteFlag := false
	if len(overwrite) > 0 {
		overwriteFlag = overwrite[0]
	}
	_, ok := c.connectionCtxs[url]
	if !overwriteFlag && ok {
		return false
	}
	c.storeLocked(ctx, cancel, url, stream)
	return true
}

func (c *Manager[T]) refreshSnapshotLocked() {
	if len(c.connectionCtxs) == 0 {
		c.snapshot.Store(nil)
		return
	}
	snap := make([]*ConnectionCtx[T], 0, len(c.connectionCtxs))
	for _, cc := range c.connectionCtxs {
		snap = append(snap, cc)
	}
	c.snapshot.Store(&snap)
}

func (c *Manager[T]) storeLocked(ctx context.Context, cancel context.CancelFunc, url string, stream T) {
	c.evictLocked(url)
	c.connectionCtxs[url] = &ConnectionCtx[T]{ctx, cancel, url, stream}
	c.refreshSnapshotLocked()
}

// CleanAllAndStore is used to store the connection context exclusively. It will evict
// all other connection contexts.
// It returns whether the manager took ownership of ctx/cancel/stream. If a connection is
// already registered with the url it returns false, and the caller must cancel ctx to avoid
// leaking the stream and its associated resources. Otherwise it returns true, meaning the
// manager now owns ctx/cancel/stream and will cancel them when the entry is released.
func (c *Manager[T]) CleanAllAndStore(ctx context.Context, cancel context.CancelFunc, url string, stream T) bool {
	c.Lock()
	defer c.Unlock()
	// Remove all other `connectionCtx`s.
	c.gcLocked(func(curURL string) bool {
		return curURL != url
	})
	if _, ok := c.connectionCtxs[url]; ok {
		return false
	}
	c.storeLocked(ctx, cancel, url, stream)
	return true
}

// GC is used to evict all connection contexts that match the given condition.
func (c *Manager[T]) GC(condition func(url string) bool) {
	c.Lock()
	defer c.Unlock()
	c.gcLocked(condition)
}

func (c *Manager[T]) gcLocked(condition func(url string) bool) {
	for url := range c.connectionCtxs {
		if condition(url) {
			c.evictLocked(url)
		}
	}
}

// evictLocked removes a connection context that the manager decides to stop using while its
// stream may still serve requests. It calls onEvict before canceling the context, so that
// the stream can fail its pending requests with a retryable error.
func (c *Manager[T]) evictLocked(url string) {
	cc, ok := c.connectionCtxs[url]
	if !ok {
		return
	}
	if c.onEvict != nil {
		c.onEvict(cc.Stream)
	}
	c.releaseLocked(url)
}

// ReleaseAll is used to release all connection contexts. It does not evict them, so onEvict
// is not called.
func (c *Manager[T]) ReleaseAll() {
	c.Lock()
	defer c.Unlock()
	for url := range c.connectionCtxs {
		c.releaseLocked(url)
	}
}

// Release is used to delete a connection context from the connection context map and release the resources.
// It does not evict the connection context, so onEvict is not called.
func (c *Manager[T]) Release(url string) {
	c.Lock()
	defer c.Unlock()
	c.releaseLocked(url)
}

// releaseLocked cancels and deletes a connection context without calling onEvict.
func (c *Manager[T]) releaseLocked(url string) {
	cc, ok := c.connectionCtxs[url]
	if !ok {
		return
	}
	cc.Cancel()
	delete(c.connectionCtxs, url)
	c.refreshSnapshotLocked()
}

// RandomlyPick picks a connection context from the connection context map randomly.
// It uses a lock-free immutable snapshot for O(1) selection on the hot path.
func (c *Manager[T]) RandomlyPick() *ConnectionCtx[T] {
	snapPtr := c.snapshot.Load()
	if snapPtr == nil {
		return nil
	}
	snap := *snapPtr
	n := len(snap)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return snap[0]
	}
	return snap[rand.IntN(n)]
}

// GetConnectionCtx is used to get a connection context from the connection context map by the given URL.
func (c *Manager[T]) GetConnectionCtx(url string) *ConnectionCtx[T] {
	c.RLock()
	defer c.RUnlock()
	cc, ok := c.connectionCtxs[url]
	if !ok {
		return nil
	}
	return cc
}

// Size is used to get the size of the connection context map.
func (c *Manager[T]) Size() int {
	c.RLock()
	defer c.RUnlock()
	return len(c.connectionCtxs)
}
