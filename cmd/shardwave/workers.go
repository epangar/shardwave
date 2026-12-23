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

// workers is the executor for the stages of this process, one Python worker each.
type workers struct {
	byStage map[executor.StageID]*python.Worker
}

// startWorkers loads all stages at the same time. On error none is left running.
func startWorkers(ctx context.Context, stages []executor.StageID, device string, stderr io.Writer) (*workers, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	w := &workers{byStage: make(map[executor.StageID]*python.Worker)}
	for _, id := range slices.Compact(slices.Sorted(slices.Values(stages))) {
		wg.Go(func() {
			worker, err := startWorker(ctx, id, device, stderr)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil { // the others fail because of the cancel
					firstErr = fmt.Errorf("stage %q: %w", id, err)
				}
				cancel()
				return
			}
			w.byStage[id] = worker
		})
	}
	wg.Wait()
	if firstErr != nil {
		return nil, errors.Join(firstErr, w.Close())
	}
	return w, nil
}

func startWorker(ctx context.Context, id executor.StageID, device string, stderr io.Writer) (*python.Worker, error) {
	model, layers, ok := cutStage(id)
	if !ok {
		return nil, errors.New(`does not look like "model/0:6"`)
	}
	return python.Start(ctx, python.Config{Model: model, Layers: layers, Device: device, Stderr: stderr})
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
	worker := w.find(req.Stage)
	if worker == nil {
		return executor.Response{}, fmt.Errorf("%w: %s", executor.ErrUnknownStage, req.Stage)
	}
	return worker.Execute(ctx, req)
}

// find also accepts the stages that come with a range of layers, such as
// "gpt2/0:6/encode".
func (w *workers) find(id executor.StageID) *python.Worker {
	if worker, ok := w.byStage[id]; ok {
		return worker
	}
	i := strings.LastIndex(string(id), "/")
	return w.byStage[id[:max(i, 0)]]
}

// watch logs each worker that dies, because the node keeps running without it.
// Call stop before Close.
func (w *workers) watch(ctx context.Context, log *slog.Logger) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for id, worker := range w.byStage {
		wg.Go(func() {
			if err := worker.Wait(ctx); ctx.Err() == nil {
				log.Error("stage is down until the node is restarted", "stage", id, "err", err)
			}
		})
	}
	return func() {
		cancel()
		wg.Wait()
	}
}

// Release frees the session in every worker. A stuck one does not keep the
// others waiting.
func (w *workers) Release(ctx context.Context, s executor.Session) error {
	errs := make(chan error, len(w.byStage))
	for _, worker := range w.byStage {
		go func() { errs <- worker.Release(ctx, s) }()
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
	for _, worker := range w.byStage {
		errs = append(errs, worker.Close())
	}
	return errors.Join(errs...)
}
