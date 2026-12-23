// Package mock is an in-process executor for the "matmul" model. It computes
// the same function as the Python worker, so nodes are testable without Python.
package mock

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/protocol"
)

const maxDim = 1024

// Executor serves a fixed set of matmul stages.
type Executor struct {
	stages map[executor.StageID]bool

	mu     sync.Mutex
	cached map[executor.Session]map[executor.StageID]int // rows seen
}

// New returns an Executor that serves stages, each named "matmul/i:i+1".
func New(stages ...executor.StageID) *Executor {
	e := &Executor{
		stages: make(map[executor.StageID]bool, len(stages)),
		cached: make(map[executor.Session]map[executor.StageID]int),
	}
	for _, s := range stages {
		e.stages[s] = true
	}
	return e
}

// Execute multiplies the [n,d] input by the stage's d by d matrix.
func (e *Executor) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	layer, ok := parseStage(req.Stage)
	if !ok || !e.stages[req.Stage] {
		return executor.Response{}, fmt.Errorf("%w: %s", executor.ErrUnknownStage, req.Stage)
	}
	x, err := req.Input.Float32s()
	if err != nil {
		return executor.Response{}, fmt.Errorf("mock: input: %w", err)
	}
	shape := req.Input.Shape
	if len(shape) != 2 || shape[1] < 1 || shape[1] > maxDim {
		return executor.Response{}, fmt.Errorf("mock: input shape is %v, want [n d] with d from 1 to %d", shape, maxDim)
	}
	if err := e.checkPos(req); err != nil {
		return executor.Response{}, err
	}

	start := time.Now()
	y, err := multiply(ctx, x, shape[1], layer)
	if err != nil {
		return executor.Response{}, err
	}
	compute := time.Since(start)

	e.advance(req, shape[0])
	return executor.Response{Output: protocol.NewF32(y, shape[0], shape[1]), Compute: compute}, nil
}

// Release forgets the positions of a session.
func (e *Executor) Release(_ context.Context, s executor.Session) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.cached, s)
	return nil
}

func (e *Executor) checkPos(req executor.Request) error {
	if req.Pos == 0 {
		return nil
	}
	if !req.UseCache {
		return fmt.Errorf("mock: position is %d without a cache, want 0", req.Pos)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if have := e.cached[req.Session][req.Stage]; req.Pos != have {
		return fmt.Errorf("%w: position is %d, cache holds %d", executor.ErrCacheMiss, req.Pos, have)
	}
	return nil
}

func (e *Executor) advance(req executor.Request, rows int) {
	if !req.UseCache {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cached[req.Session] == nil {
		e.cached[req.Session] = make(map[executor.StageID]int)
	}
	e.cached[req.Session][req.Stage] = req.Pos + rows
}

func parseStage(s executor.StageID) (layer int, ok bool) {
	var end int
	if _, err := fmt.Sscanf(string(s), "matmul/%d:%d", &layer, &end); err != nil {
		return 0, false
	}
	// Formatting it again rejects what Sscanf tolerates, such as "+1" or a suffix.
	return layer, layer >= 0 && string(s) == fmt.Sprintf("matmul/%d:%d", layer, layer+1)
}

func multiply(ctx context.Context, x []float32, d, layer int) ([]float32, error) {
	w := make([]float32, d*d)
	for i := range w {
		w[i] = float32((i+layer%7)%7-3) / 4
	}
	y := make([]float32, len(x))
	for start := 0; start < len(x); start += d {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		in, out := x[start:start+d], y[start:start+d]
		for r, v := range in {
			for c, weight := range w[r*d : (r+1)*d] {
				out[c] += v * weight
			}
		}
	}
	return y, nil
}
