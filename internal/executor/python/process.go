package python

import (
	"context"
	"encoding/hex"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"
)

const (
	tokenEnv = "SHARDWAVE_WORKER_TOKEN"
	tailSize = 2 << 10

	// How long a child that survived its parent may hold stderr open.
	orphanGrace = time.Second
)

// process is the worker command and everything it spawned: "uv run" is only
// the parent of the real Python process.
type process struct {
	cmd    *exec.Cmd
	kill   context.CancelFunc
	exited chan struct{}
	tail   tail // safe to read once exited is closed
}

func startProcess(ctx context.Context, cfg Config, addr string, token [32]byte) (*process, error) {
	// The worker outlives the start, so only kill ends this context.
	ctx, kill := context.WithCancel(context.WithoutCancel(ctx))
	args := slices.Concat(cfg.Command[1:], []string{
		"--connect", addr, "--model", cfg.Model, "--layers", cfg.Layers, "--device", cfg.Device, "--dtype", cfg.DType,
	})

	p := &process{kill: kill, exited: make(chan struct{})}
	p.cmd = exec.CommandContext(ctx, cfg.Command[0], args...) //nolint:gosec // running the configured command is the point
	p.cmd.Env = append(os.Environ(), tokenEnv+"="+hex.EncodeToString(token[:]))
	p.cmd.Stderr = io.MultiWriter(&p.tail, cfg.Stderr)
	p.cmd.SysProcAttr = ownGroup()
	p.cmd.Cancel = func() error { return killTree(p.cmd.Process) }
	p.cmd.WaitDelay = orphanGrace
	if err := p.cmd.Start(); err != nil {
		kill()
		return nil, err
	}

	go func() {
		defer close(p.exited)
		_ = p.cmd.Wait() // the outcome is in ProcessState
		killOrphans(p.cmd.Process)
	}()
	return p, nil
}

// stop waits up to grace for the process to exit, then kills it. It reports
// whether the process exited by itself.
func (p *process) stop(grace time.Duration) bool {
	defer p.kill()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-p.exited:
		return true
	case <-timer.C:
		p.kill()
		<-p.exited
		return false
	}
}

// status describes how the process ended. Call it only once exited is closed.
func (p *process) status() string { return p.cmd.ProcessState.String() }

// tail keeps the last tailSize bytes written to it.
type tail struct{ buf []byte }

func (t *tail) Write(b []byte) (int, error) {
	t.buf = append(t.buf, b...)
	if extra := len(t.buf) - tailSize; extra > 0 {
		t.buf = append(t.buf[:0], t.buf[extra:]...)
	}
	return len(b), nil
}

func (t *tail) String() string {
	if s := strings.TrimSpace(string(t.buf)); s != "" {
		return s
	}
	return "no output on stderr"
}
