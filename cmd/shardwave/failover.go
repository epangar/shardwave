package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/rrambul/shardwave/internal/executor"
)

// failover runs a stage on one of several nodes that serve it. A session stays
// on the node where it began, because its cache is there. A new session begins
// where the last request succeeded, or on the next node if it failed. That is
// enough for a recovery, which retries in a new session.
type failover struct {
	nodes []executor.Executor
	log   *slog.Logger

	mu    sync.Mutex
	next  int                        // where a new session begins
	asked map[executor.Session][]int // nodes by open session, which runs on the last
}

func newFailover(nodes []executor.Executor, first int, log *slog.Logger) *failover {
	return &failover{nodes: nodes, log: log, next: first, asked: make(map[executor.Session][]int)}
}

// Execute implements executor.Executor. A node that does not serve the stage
// is passed over at once if the session has not begun.
func (f *failover) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	f.mu.Lock()
	asked := f.asked[req.Session]
	f.mu.Unlock()
	if len(asked) > 0 {
		resp, err := f.run(ctx, asked[len(asked)-1], req)
		if errors.Is(err, executor.ErrUnknownStage) {
			// It served the session until now. Another node may still serve the
			// stage, but only in a new session, which takes a retry.
			err = fmt.Errorf("%w: %w", executor.ErrStageDown, err)
		}
		return resp, err
	}
	var refused error
	for range f.nodes {
		resp, err := f.run(ctx, f.begin(req.Session), req)
		if err == nil {
			if refused != nil {
				f.log.Warn("passed over a node that does not serve the stage", "stage", req.Stage, "err", refused)
			}
			return resp, nil
		}
		unknown := errors.Is(err, executor.ErrUnknownStage)
		if refused != nil {
			err = fmt.Errorf("%w; %w", refused, err)
		}
		if !unknown {
			return executor.Response{}, err
		}
		refused = err
	}
	return executor.Response{}, refused
}

// begin puts session on the next node.
func (f *failover) begin(session executor.Session) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked[session] = append(f.asked[session], f.next)
	return f.next
}

func (f *failover) run(ctx context.Context, at int, req executor.Request) (executor.Response, error) {
	resp, err := f.nodes[at].Execute(ctx, req)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next = at
	if err != nil {
		f.next = (at + 1) % len(f.nodes)
	}
	return resp, err
}

// Release implements executor.Executor.
func (f *failover) Release(ctx context.Context, session executor.Session) error {
	f.mu.Lock()
	asked := f.asked[session]
	delete(f.asked, session)
	f.mu.Unlock()
	var err error
	for _, at := range asked { // a node that refused a request holds the session too
		err = errors.Join(err, f.nodes[at].Release(ctx, session))
	}
	return err
}
