//go:build unix

package python

import (
	"errors"
	"testing"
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
