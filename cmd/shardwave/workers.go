package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/python"
)

// worker is a *python.Supervisor, except in tests.
type worker interface {
	executor.Executor
	io.Closer
}

// workers is the executor for the stages of this process, one supervised
// Python worker each.
type workers struct {
	byStage map[executor.StageID]worker
}

// startWorkers loads all stages at the same time, each with cfg completed by
// its model and layers. On error none is left running.
func startWorkers(ctx context.Context, stages []executor.StageID, cfg python.Config, log *slog.Logger) (*workers, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	w := &workers{byStage: make(map[executor.StageID]worker)}
	for _, id := range slices.Compact(slices.Sorted(slices.Values(stages))) {
		wg.Go(func() {
			started, err := startWorker(ctx, id, cfg, log)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil { // the others fail because of the cancel
					firstErr = fmt.Errorf("stage %q: %w", id, err)
				}
				cancel()
				return
			}
			w.byStage[id] = started
		})
	}
	wg.Wait()
	if firstErr != nil {
		return nil, errors.Join(firstErr, w.Close())
	}
	return w, nil
}

func startWorker(ctx context.Context, id executor.StageID, cfg python.Config, log *slog.Logger) (*python.Supervisor, error) {
	var ok bool
	if cfg.Model, cfg.Layers, ok = cutStage(id); !ok {
		return nil, errors.New(`does not look like "model/0:6"`)
	}
	return python.Supervise(ctx, cfg, log.With("stage", id))
}

func cutStage(id executor.StageID) (model, name string, ok bool) {
	i := strings.LastIndex(string(id), "/")
	if i <= 0 {
		return "", "", false
	}
	return string(id[:i]), string(id[i+1:]), true
}

// Execute runs req in the worker that serves its stage.
func (w *workers) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	found := w.find(req.Stage)
	if found == nil {
		return executor.Response{}, fmt.Errorf("%w: %s", executor.ErrUnknownStage, req.Stage)
	}
	return found.Execute(ctx, req)
}

// find also accepts the stages that come with a range of layers, such as
// "gpt2/0:6/encode".
func (w *workers) find(id executor.StageID) worker {
	if found, ok := w.byStage[id]; ok {
		return found
	}
	i := strings.LastIndex(string(id), "/")
	return w.byStage[id[:max(i, 0)]]
}

// Release frees the session in every worker. A stuck one does not keep the
// others waiting.
func (w *workers) Release(ctx context.Context, s executor.Session) error {
	errs := make(chan error, len(w.byStage))
	for _, each := range w.byStage {
		go func() { errs <- each.Release(ctx, s) }()
	}
	var err error
	for range w.byStage {
		err = errors.Join(err, <-errs)
	}
	return err
}

// Close stops every worker.
func (w *workers) Close() error {
	errs := make([]error, 0, len(w.byStage))
	for _, each := range w.byStage {
		errs = append(errs, each.Close())
	}
	return errors.Join(errs...)
}
