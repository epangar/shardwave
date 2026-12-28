//go:build unix

package python

import (
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
)

// Windows has no equivalent: taskkill cannot find the children of a dead parent.
func TestStartKillsOrphans(t *testing.T) {
	wit := newWitness(t)
	cfg := fakeConfig(t, modeOrphan)
	failed := make(chan error, 1)
	go func() {
		_, err := Start(t.Context(), cfg)
		failed <- err
	}()
	a, b := wit.next(t), wit.next(t)
	a.resume(t) // parent and child come up in either order; only the parent reads
	b.resume(t)
	if err := <-failed; !errors.Is(err, ErrWorkerExited) {
		t.Errorf("Start() error = %v, want ErrWorkerExited", err)
	}
	a.waitGone(t)
	b.waitGone(t)
	checkNoGoroutines(t)
}

// suspend stops p and its children, which leaves its connection open. Windows
// has no such signal.
func suspend(t *testing.T, p *process) {
	t.Helper()
	if err := syscall.Kill(-p.cmd.Process.Pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
}

func TestSuspendedWorkerIsReplaced(t *testing.T) {
	for _, mode := range []string{modeServe, modeParent} {
		t.Run(mode, func(t *testing.T) {
			wit := newWitness(t)
			cfg := fakeConfig(t, mode)
			cfg.RequestTimeout = 300 * time.Millisecond
			cfg.restartDelay = time.Millisecond
			cfg.closeGrace = patience
			s, log := superviseFake(t, cfg)
			p := wit.next(t)
			suspend(t, s.worker.Load().proc)

			if _, err := s.Execute(t.Context(), request(matmul, 1)); !errors.Is(err, executor.ErrStageDown) {
				t.Errorf("Execute() error = %v, want ErrStageDown", err)
			}
			p.waitGone(t)
			executeUntilUp(t, s, log)
			if err := s.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
			checkNoGoroutines(t)
		})
	}
}

func TestCloseKillsSuspendedWorker(t *testing.T) {
	wit := newWitness(t)
	cfg := fakeConfig(t, modeServe)
	cfg.closeGrace = 100 * time.Millisecond
	s, _ := superviseFake(t, cfg)
	p := wit.next(t)
	suspend(t, s.worker.Load().proc)
	if err := s.Close(); err == nil || !strings.Contains(err.Error(), "killed") {
		t.Errorf("Close() error = %v, want it to report the kill", err)
	}
	p.waitGone(t)
	checkNoGoroutines(t)
}
