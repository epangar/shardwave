package node_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/mock"
	"github.com/rrambul/shardwave/internal/executor/python"
	"github.com/rrambul/shardwave/internal/node"
	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/protocol"
	"github.com/rrambul/shardwave/internal/transport"
	"github.com/rrambul/shardwave/internal/transport/tcp"
)

const patience = 30 * time.Second

// member is a running node on loopback TCP.
type member struct {
	*node.Node
	id   peer.ID
	addr string
	stop func()
}

func join(t *testing.T, local executor.Executor) member {
	t.Helper()
	return joinAt(t, "127.0.0.1:0", local)
}

func joinAt(t *testing.T, addr string, local executor.Executor) member {
	t.Helper()
	identity, err := peer.Generate()
	if err != nil {
		t.Fatal(err)
	}
	tr := tcp.New(identity, tcp.Options{})
	// Before Run, so that the address is known and peers can connect at once.
	if err := tr.Listen(t.Context(), addr); err != nil {
		t.Fatal(err)
	}
	n := node.New(node.Config{ID: identity.ID(), Transport: tr, Local: local})
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	result := make(chan error, 1)
	go func() { result <- n.Run(ctx) }()

	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		if err := <-result; err != nil {
			t.Errorf("Run() = %v", err)
		}
	}
	t.Cleanup(stop)
	return member{Node: n, id: identity.ID(), addr: tr.Addr().String(), stop: stop}
}

func startPython(t *testing.T, layers string) executor.Executor {
	t.Helper()
	project := filepath.Join("..", "..", "python")
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv is not installed")
	}
	if _, err := os.Stat(filepath.Join(project, ".venv")); err != nil {
		t.Skip("python/.venv is missing: run uv sync in python/")
	}
	w, err := python.Start(t.Context(), python.Config{
		// --no-sync: a test must not change the environment.
		Command: []string{"uv", "run", "--no-sync", "--project", project, "python", "-m", "shardwave_worker"},
		Model:   "matmul",
		Layers:  layers,
		Device:  "cpu",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Errorf("Close() = %v", err)
		}
	})
	return w
}

// TestTwoNodes computes y = W1(W0 x) with W0 on one node and W1 on another.
func TestTwoNodes(t *testing.T) {
	executors := map[string]func(t *testing.T, layers string) executor.Executor{
		"mock": func(_ *testing.T, layers string) executor.Executor {
			return mock.New(executor.StageID("matmul/" + layers))
		},
		"python": startPython,
	}
	for name, start := range executors {
		t.Run(name, func(t *testing.T) {
			first := start(t, "0:1")
			a, b := join(t, nil), join(t, start(t, "1:2"))
			ctx, cancel := context.WithTimeout(t.Context(), patience)
			defer cancel()

			id, err := a.Connect(ctx, b.addr)
			if err != nil {
				t.Fatal(err)
			}
			if id != b.id {
				t.Fatalf("Connect() = %s, want %s", id.Short(), b.id.Short())
			}
			second := a.Remote(id)

			session := executor.NewSession()
			hidden, err := first.Execute(ctx, executor.Request{
				Session: session, Stage: "matmul/0:1", Input: protocol.NewF32([]float32{1, 2, 3, 4}, 2, 2),
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := second.Execute(ctx, executor.Request{Session: session, Stage: "matmul/1:2", Input: hidden.Output})
			if err != nil {
				t.Fatal(err)
			}
			// W0 = [-3 -2; -1 0]/4 and W1 = [-2 -1; 0 1]/4.
			want := []float32{10. / 16, 3. / 16, 26. / 16, 7. / 16}
			if y, err := got.Output.Float32s(); err != nil || !slices.Equal(y, want) {
				t.Errorf("y = %v, %v, want %v", y, err, want)
			}
			if err := second.Release(ctx, session); err != nil {
				t.Errorf("Release() = %v", err)
			}

			_, err = second.Execute(ctx, executor.Request{Session: session, Stage: "matmul/7:8", Input: hidden.Output})
			if !errors.Is(err, executor.ErrUnknownStage) || !strings.Contains(err.Error(), b.id.Short()) {
				t.Errorf("unknown stage: error = %v, want ErrUnknownStage from %s", err, b.id.Short())
			}

			b.stop()
			_, err = second.Execute(ctx, executor.Request{Session: session, Stage: "matmul/1:2", Input: hidden.Output})
			if !errors.Is(err, transport.ErrNotConnected) {
				t.Errorf("stopped peer: error = %v, want ErrNotConnected", err)
			}
		})
	}
}

// A node that was started again without a key file has a new identity.
func TestNodeRestarts(t *testing.T) {
	a, b := join(t, nil), join(t, mock.New("matmul/0:1"))
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	stage := a.At(b.addr)
	req := executor.Request{Stage: "matmul/0:1", Input: protocol.NewF32([]float32{1, 2, 3, 4}, 2, 2)}
	if _, err := stage.Execute(ctx, req); err != nil {
		t.Fatal(err)
	}

	b.stop()
	if _, err := stage.Execute(ctx, req); !errors.Is(err, transport.ErrNotConnected) {
		t.Errorf("Execute() on a stopped node = %v, want ErrNotConnected", err)
	}

	joinAt(t, b.addr, mock.New("matmul/0:1"))
	_, err := stage.Execute(ctx, req)
	for errors.Is(err, transport.ErrNotConnected) && ctx.Err() == nil {
		_, err = stage.Execute(ctx, req) // a may not have noticed the loss yet
	}
	if err != nil {
		t.Errorf("Execute() after the restart = %v", err)
	}
}
