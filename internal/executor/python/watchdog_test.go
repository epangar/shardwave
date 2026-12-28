package python

import (
	"context"
	"errors"
	"net"
	"os/exec"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/protocol"
)

const stageHang = "test/hang" // never answered, nor is anything after it

// pipeWorker returns a Worker without a process, for tests on the fake clock.
// It takes compute for each request, one at a time, as the Python worker does.
func pipeWorker(t *testing.T, timeout, compute time.Duration) *Worker {
	t.Helper()
	near, far := net.Pipe()
	exited := make(chan struct{})
	exit := sync.OnceFunc(func() { close(exited) })
	go func() {
		for {
			f, err := protocol.ReadFrame(far)
			if err != nil {
				exit()
				return
			}
			var m protocol.Execute
			if err := m.UnmarshalBinary(f.Payload); err != nil {
				panic(err)
			}
			if m.Stage == stageHang {
				return
			}
			time.Sleep(compute) // on the fake clock
			write(far, protocol.MsgResult, &protocol.Result{ID: m.ID, Output: m.Input})
		}
	}()
	w := newWorker(near, &process{cmd: &exec.Cmd{}, kill: exit, exited: exited},
		Config{RequestTimeout: timeout}.withDefaults())
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func TestQueueIsNotAHang(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := pipeWorker(t, time.Minute, 50*time.Second)
		began := time.Now()
		var queue [10]<-chan outcome
		for i := range queue {
			queue[i] = executeAsync(t.Context(), w, request(matmul, 1))
		}
		for i, ch := range queue {
			if got := <-ch; got.err != nil {
				t.Fatalf("call %d error = %v", i, got.err)
			}
		}
		if got, want := time.Since(began), 500*time.Second; got != want {
			t.Errorf("the queue took %v, want %v", got, want)
		}

		// Neither idle time nor a request that was never sent counts.
		bad := request(matmul, 1)
		bad.Pos = -1
		if _, err := w.Execute(t.Context(), bad); err == nil || errors.Is(err, ErrWorkerExited) {
			t.Errorf("Execute(bad request) error = %v, want it to be refused", err)
		}
		time.Sleep(time.Hour + 30*time.Second)
		if _, err := w.Execute(t.Context(), request(matmul, 1)); err != nil {
			t.Errorf("Execute() after an idle hour error = %v", err)
		}
	})
}

func TestHangIsNoticedInTime(t *testing.T) {
	// The default timeout is a minute, and one answer takes 50 s.
	tests := []struct {
		name string
		run  func(t *testing.T, w *Worker) error
		want time.Duration
	}{
		{"idle before", func(t *testing.T, w *Worker) error {
			t.Helper()
			time.Sleep(45 * time.Second)
			_, err := w.Execute(t.Context(), request(stageHang, 1))
			return err
		}, 105 * time.Second},
		{"after an answer", func(t *testing.T, w *Worker) error {
			t.Helper()
			first := executeAsync(t.Context(), w, request(matmul, 1))
			synctest.Wait()
			_, err := w.Execute(t.Context(), request(stageHang, 1))
			if got := <-first; got.err != nil {
				t.Errorf("first call error = %v", got.err)
			}
			return err
		}, 110 * time.Second},
		// Else a caller with a shorter limit than ours would hide the hang for ever.
		{"behind a cancelled call", func(t *testing.T, w *Worker) error {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			defer cancel()
			if _, err := w.Execute(ctx, request(stageHang, 1)); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("cancelled call error = %v, want context.DeadlineExceeded", err)
			}
			_, err := w.Execute(t.Context(), request(matmul, 1))
			return err
		}, 60 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := pipeWorker(t, 0, 50*time.Second)
				began := time.Now()
				if err := tc.run(t, w); !errors.Is(err, ErrWorkerExited) {
					t.Errorf("Execute() error = %v, want ErrWorkerExited", err)
				}
				if got := time.Since(began); got != tc.want {
					t.Errorf("the hang was noticed after %v, want %v", got, tc.want)
				}
				<-w.proc.exited // killed without Close
			})
		})
	}
}

// startShort starts a fake worker that counts as hung after a moment. closeGrace
// is long, so only the watchdog can be what kills it.
func startShort(t *testing.T, mode string) (*Worker, *fakeProcess) {
	t.Helper()
	wit := newWitness(t)
	cfg := fakeConfig(t, mode)
	cfg.RequestTimeout = 200 * time.Millisecond
	cfg.closeGrace = patience
	w, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w, wit.next(t)
}

func TestHungProcessIsKilled(t *testing.T) {
	big := request(stageStall)
	big.Input = protocol.NewU8(make([]byte, protocol.MaxPayloadSize-1024))
	for name, tc := range map[string]struct {
		mode string
		reqs []executor.Request
	}{
		"no answer":            {modeHang, []executor.Request{request(stageHold, 1)}},
		"no answer from child": {modeParentHang, []executor.Request{request(stageHold, 1)}},
		// The second frame does not fit in the socket buffers.
		"stopped reading": {modeHang, []executor.Request{request(stageStall, 1), big}},
	} {
		t.Run(name, func(t *testing.T) {
			w, p := startShort(t, tc.mode)
			calls := make([]<-chan outcome, 0, len(tc.reqs))
			for _, req := range tc.reqs {
				calls = append(calls, executeAsync(t.Context(), w, req))
			}
			for _, ch := range calls {
				if got := <-ch; !errors.Is(got.err, ErrWorkerExited) {
					t.Errorf("Execute() error = %v, want ErrWorkerExited", got.err)
				}
			}
			p.waitGone(t)
			if err := w.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			checkNoGoroutines(t)
		})
	}
}
