//go:build unix

package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// interrupt is Ctrl-C.
func interrupt(t *testing.T, c *command) {
	t.Helper()
	if err := c.cmd.Process.Signal(syscall.SIGINT); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatal(err)
	}
}

// trackDescendants gives cmd a pipe that every process it starts inherits.
// awaitAllGone fails the test unless all of them exit.
func trackDescendants(t *testing.T, cmd *exec.Cmd) (awaitAllGone func()) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.ExtraFiles = []*os.File{w}
	return func() {
		t.Helper()
		defer func() { _ = r.Close() }() // nothing to lose: it was only read
		_ = w.Close()                    // ours; the others end with their processes
		if err := r.SetReadDeadline(time.Now().Add(patience)); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(r); err != nil {
			t.Errorf("a process that shardwave started is still running: %v", err)
		}
	}
}

type process struct {
	pid, parent int
	command     string
}

func processes(t *testing.T) []process {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "ps", "-axww", "-o", "pid=,ppid=,command=").Output()
	if err != nil {
		t.Fatal(err)
	}
	var ps []process
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		pid, err1 := strconv.Atoi(fields[0])
		parent, err2 := strconv.Atoi(fields[1])
		if err := errors.Join(err1, err2); err != nil {
			t.Fatal(err)
		}
		ps = append(ps, process{pid, parent, strings.Join(fields[2:], " ")})
	}
	return ps
}

// worker returns the pid of the Python process of c, whose parent is uv.
func (c *command) worker(t *testing.T) int {
	t.Helper()
	all := processes(t)
	for _, uv := range all {
		if uv.parent != c.cmd.Process.Pid {
			continue
		}
		i := slices.IndexFunc(all, func(p process) bool {
			return p.parent == uv.pid && strings.Contains(p.command, "shardwave_worker")
		})
		if i >= 0 {
			return all[i].pid
		}
	}
	t.Fatalf("shardwave (pid %d) has no worker", c.cmd.Process.Pid)
	return 0
}

func sendSignal(t *testing.T, pid int, sig syscall.Signal) {
	t.Helper()
	if err := syscall.Kill(pid, sig); err != nil {
		t.Fatalf("send %v to %d: %v", sig, pid, err)
	}
}

// suspend stops a process, which leaves its connections open, until the test
// ends or something continues or kills it.
func suspend(t *testing.T, pid int) {
	t.Helper()
	sendSignal(t, pid, syscall.SIGSTOP)
	t.Cleanup(func() {
		_ = syscall.Kill(pid, syscall.SIGCONT) // it is gone unless the test failed
	})
}

func TestGenerationSurvives(t *testing.T) {
	requireWorker(t)
	short := []string{"--stage-timeout", "2s"}
	tests := []struct {
		name  string
		s     split
		hit   func(*testing.T, *split)
		logs  string // by the generation
		nodes string // by the last node
	}{
		{
			name: "dead worker of the node",
			hit: func(t *testing.T, s *split) {
				t.Helper()
				sendSignal(t, s.node.worker(t), syscall.SIGKILL)
			},
			logs: "stage is down", nodes: "worker restarted",
		},
		{
			name: "dead worker of its own",
			s:    split{model: "smollm2"},
			hit: func(t *testing.T, s *split) {
				t.Helper()
				sendSignal(t, s.gen.worker(t), syscall.SIGKILL)
			},
			logs: "worker restarted",
		},
		{
			name: "hung worker of the node",
			s:    split{nodeArgs: short},
			hit: func(t *testing.T, s *split) {
				t.Helper()
				suspend(t, s.node.worker(t))
			},
			logs: "stage is down: python: worker exited: no answer within 2s", nodes: "worker restarted",
		},
		{
			name: "hung worker of its own",
			s:    split{genArgs: short},
			hit: func(t *testing.T, s *split) {
				t.Helper()
				suspend(t, s.gen.worker(t))
			},
			logs: "no answer within 2s",
		},
		{
			name: "slow worker of a patient node",
			s:    split{genArgs: []string{"--stage-timeout", "1s"}},
			hit: func(t *testing.T, s *split) {
				t.Helper()
				pid := s.node.worker(t)
				suspend(t, pid)
				s.gen.awaitLog(t, "retrying")
				sendSignal(t, pid, syscall.SIGCONT)
			},
			logs: "stage did not answer in time: limit 2s",
		},
		{
			name: "silent node that is replaced",
			hit: func(t *testing.T, s *split) {
				t.Helper()
				suspend(t, s.node.cmd.Process.Pid)
				s.gen.awaitLog(t, "retrying")
				s.node.kill(t)
				s.startNode(t)
			},
			logs: "peer silent", nodes: "peer connected",
		},
		{
			name: "silent node that comes back",
			hit: func(t *testing.T, s *split) {
				t.Helper()
				pid := s.node.cmd.Process.Pid
				suspend(t, pid)
				s.gen.awaitLog(t, "retrying")
				sendSignal(t, pid, syscall.SIGCONT)
			},
			logs: "peer silent", nodes: "peer connected",
		},
		{
			name: "everything lost at once",
			s:    split{model: "smollm2", textArgs: []string{"--temperature", "1", "--seed", "1"}},
			hit: func(t *testing.T, s *split) {
				t.Helper()
				sendSignal(t, s.gen.worker(t), syscall.SIGKILL)
				s.node.kill(t)
				s.startNode(t)
			},
			logs: "worker restarted", nodes: "peer connected",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := &tt.s
			s.run(t)
			tt.hit(t, s)
			s.checkRecovered(t)
			if got := s.gen.stderr.String(); !strings.Contains(got, tt.logs) {
				t.Errorf("generate logged nothing about %q", tt.logs)
			}
			s.node.awaitLog(t, tt.nodes)
		})
	}
}

func TestInterruptDuringRecovery(t *testing.T) {
	requireWorker(t)
	t.Parallel()
	s := &split{}
	s.run(t)
	s.node.kill(t)
	s.gen.awaitLog(t, "retrying")
	interrupted := time.Now()
	interrupt(t, s.gen)
	if got := s.gen.awaitExit(t); got != 0 {
		t.Errorf("generate exited with %d after Ctrl-C, want 0", got)
	}
	if took := time.Since(interrupted); took > 5*time.Second {
		t.Errorf("generate took %v to stop", took)
	}
	s.checkPartial(t)
}
