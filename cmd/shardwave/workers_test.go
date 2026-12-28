package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/python"
)

// on calls f with everything written to it so far once that contains text.
func on(text string, log *logBuffer, f func()) io.Writer {
	return writerFunc(func(p []byte) (int, error) {
		n, err := log.Write(p)
		if strings.Contains(log.String(), text) {
			f()
		}
		return n, err
	})
}

func TestNodeReportsKilledWorker(t *testing.T) {
	fakeUV(t, fakeHang)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var log logBuffer
	args := []string{"node", "--listen", "127.0.0.1:0", "--serve", "m/0:1"}
	run(ctx, args, io.Discard, on("listening", &log, cancel))
	if got := log.String(); !strings.Contains(got, "was killed") {
		t.Errorf("the node logged nothing about the worker it had to kill:\n%s", got)
	}
}

// stuckWorker takes no message, as one whose connection is full.
type stuckWorker struct{ worker }

func (stuckWorker) Release(ctx context.Context, _ executor.Session) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestStuckWorkerDoesNotDelayRelease(t *testing.T) {
	fakeUV(t, fakeServe)
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	var log logBuffer
	w, err := startWorkers(ctx, []executor.StageID{"m/0:1"}, python.Config{Stderr: on("released", &log, cancel)}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	healthy := w.byStage["m/0:1"]
	t.Cleanup(func() {
		if err := healthy.Close(); err != nil {
			t.Error(err)
		}
	})
	for i := range 8 {
		w.byStage[executor.StageID(fmt.Sprintf("stuck/%d:%d", i, i+1))] = stuckWorker{}
	}
	if err := w.Release(ctx, executor.NewSession()); !errors.Is(err, context.Canceled) {
		t.Errorf("Release() = %v, want Canceled as soon as the healthy worker released", err)
	}
}

func TestFindWorker(t *testing.T) {
	half, whole := new(python.Supervisor), new(python.Supervisor)
	w := &workers{byStage: map[executor.StageID]worker{"org/m/0:6": half, "org/m/0:12": whole}}
	for id, want := range map[executor.StageID]worker{
		"org/m/0:6": half, "org/m/0:6/encode": half, "org/m/0:6/device": half,
		"org/m/0:12": whole, "org/m/0:12/decode": whole,
		"org/m/6:12": nil, "org/m/encode": nil, "m": nil, "": nil,
	} {
		if got := w.find(id); got != want {
			t.Errorf("find(%q) = %v, want %v", id, got, want)
		}
	}
	if _, err := w.Execute(t.Context(), executor.Request{Stage: "org/m/6:12"}); !errors.Is(err, executor.ErrUnknownStage) {
		t.Errorf("Execute() of a stage that is not served = %v, want ErrUnknownStage", err)
	}
}
