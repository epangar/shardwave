package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/node"
	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/pipeline"
	"github.com/rrambul/shardwave/internal/transport"
	"github.com/rrambul/shardwave/internal/transport/tcp"
)

const patience = 60 * time.Second

// logBuffer collects what several goroutines write.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func listen(t *testing.T) (*tcp.Transport, peer.ID) {
	t.Helper()
	id, err := peer.Generate()
	if err != nil {
		t.Fatal(err)
	}
	tr := tcp.New(id, tcp.Options{})
	t.Cleanup(func() { _ = tr.Close() }) // Close never fails
	if err := tr.Listen(t.Context(), "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	return tr, id.ID()
}

func TestUsage(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want int
		says string
	}{
		{"no command", nil, 2, "usage: shardwave"},
		{"unknown command", []string{"dance"}, 2, "usage: shardwave"},
		{"help", []string{"node", "-h"}, 0, "-listen"},
		{"unknown flag", []string{"node", "--nope"}, 2, "-nope"},
		{"stray argument", []string{"node", "extra"}, 2, `"extra"`},
		{"no prompt", []string{"generate", "--stages", "m/0:1@local"}, 2, "--prompt"},
		{"no stages", []string{"generate", "--prompt", "x"}, 2, "--stages"},
		{"no tokens", []string{"generate", "--prompt", "x", "--max-tokens", "0"}, 2, "--max-tokens"},
		{"stage without place", []string{"generate", "--prompt", "x", "--stages", "m/0:1"}, 2, "m/0:1"},
		{"gap", []string{"generate", "--prompt", "x", "--stages", "m/0:4@local,m/6:12@local"}, 2, "want 4"},
		{"bad temperature", []string{"generate", "--prompt", "x", "--stages", "m/0:1@local", "--temperature", "-1"}, 2, "temperature -1"},
		{"bad address", []string{"node", "--listen", "not an address"}, 1, "not an address"},
		{"bad baseline", []string{"bench", "--prompt", "x", "--stages", "m/0:1@local", "--baseline", "m"}, 2, `"m"`},
		{"one token bench", []string{"bench", "--prompt", "x", "--stages", "m/0:1@local", "--max-tokens", "1"}, 2, "--max-tokens"},
		{"bad stage", []string{"node", "--serve", "nonsense"}, 1, "nonsense"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr logBuffer
			if got := run(t.Context(), tt.args, io.Discard, &stderr); got != tt.want {
				t.Errorf("run(%q) = %d, want %d", tt.args, got, tt.want)
			}
			if !strings.Contains(stderr.String(), tt.says) {
				t.Errorf("run(%q) printed %q, want it to mention %q", tt.args, stderr.String(), tt.says)
			}
		})
	}
}

func TestParsePlacements(t *testing.T) {
	got, err := parsePlacements("gpt2/0:6@local, gpt2/6:12@[::1]:7001")
	want := []placement{{"gpt2/0:6", "local"}, {"gpt2/6:12", "[::1]:7001"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("parsePlacements() = %v, %v, want %v", got, err, want)
	}
}

func TestLoadIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys", "a.key")
	first, err := loadIdentity(path)
	if err != nil {
		t.Fatal(err)
	}
	again, err := loadIdentity(path)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID() != again.ID() {
		t.Error("loadIdentity() made a new key although one was saved")
	}
	info, err := os.Stat(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); runtime.GOOS != "windows" && got != 0o700 {
		t.Errorf("key directory has mode %v, want 0700", got)
	}
}

func TestNodeCommand(t *testing.T) {
	tr, id := listen(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stderr logBuffer
	key := filepath.Join(t.TempDir(), "node.key")
	status := make(chan int, 1)
	go func() {
		status <- run(ctx, []string{
			"node", "--listen", "127.0.0.1:0", "--peers", tr.Addr().String(), "--key", key,
		}, io.Discard, &stderr)
	}()

	next := func() transport.PeerEvent {
		t.Helper()
		select {
		case ev := <-tr.Events():
			return ev
		case <-time.After(patience):
			t.Fatalf("no event; the node logged:\n%s", stderr.String())
			panic("unreachable")
		}
	}
	joined := next()
	saved, err := peer.Load(key)
	if err != nil {
		t.Fatal(err)
	}
	if joined.Type != transport.Connected || joined.Peer != saved.ID() || joined.Peer == id {
		t.Errorf("event = %+v, want Connected from the node with the saved key", joined)
	}
	cancel()
	if left := next(); left.Type != transport.Disconnected {
		t.Errorf("event = %+v, want Disconnected", left)
	}
	if got := <-status; got != 0 {
		t.Errorf("run() = %d after a cancel, want 0; it logged:\n%s", got, stderr.String())
	}
}

func TestDeadWorkerIsLogged(t *testing.T) {
	requireWorker(t)
	const stage = executor.StageID("matmul/0:1")
	var stderr logBuffer
	w, err := startWorkers(t.Context(), []executor.StageID{stage}, "cpu", &stderr)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(&stderr, nil))
	stopped, stop := context.WithCancel(t.Context())
	stop()
	w.watch(stopped, log)()
	if strings.Contains(stderr.String(), "is down") {
		t.Errorf("a shutdown was logged as a dead worker:\n%s", stderr.String())
	}

	died := make(chan struct{})
	unwatch := w.watch(t.Context(), slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		defer close(died)
		return stderr.Write(p)
	}), nil)))
	defer unwatch()
	if err := w.Close(); err != nil { // to the watcher, like any other exit
		t.Error(err)
	}
	select {
	case <-died:
	case <-time.After(patience):
		t.Fatal("nothing was logged")
	}
	if got := stderr.String(); !strings.Contains(got, "is down") || !strings.Contains(got, string(stage)) {
		t.Errorf("logged %q, want the stage that is down", got)
	}
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestUnreachablePeer(t *testing.T) {
	tr, _ := listen(t)
	addr := tr.Addr().String()
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	var stderr logBuffer
	args := []string{"generate", "--prompt", "x", "--stages", "gpt2/0:6@local,gpt2/6:12@" + addr}
	if got := run(t.Context(), args, io.Discard, &stderr); got != 1 {
		t.Errorf("run() = %d, want 1", got)
	}
	if !strings.Contains(stderr.String(), addr) {
		t.Errorf("run() logged %q, want it to name %s", stderr.String(), addr)
	}
}

func TestSummarize(t *testing.T) {
	step := func(wall, compute time.Duration, in int) pipeline.Step {
		return pipeline.Step{
			Wall: wall,
			Stages: []pipeline.StageStats{
				{Stage: "m/0:1", Wall: compute + 2*time.Millisecond, Compute: compute, BytesIn: in, BytesOut: 2 * in},
			},
			Decode: pipeline.StageStats{Wall: 2 * time.Millisecond, Compute: time.Millisecond},
		}
	}
	got := summarize([]pipeline.Result{{Steps: []pipeline.Step{
		step(70*time.Millisecond, 60*time.Millisecond, 100),
		step(10*time.Millisecond, 5*time.Millisecond, 8),
		step(20*time.Millisecond, 15*time.Millisecond, 16),
	}}})
	want := summary{
		TokensPerSecond: 30,
		PrefillMs:       quantiles{70, 70},
		TokenMs:         quantiles{10, 20},
		TextMs:          quantiles{3, 3},
		TextOverheadMs:  quantiles{1, 1},
		OverheadShare:   6. / 30,
		Stages: []stageSummary{{
			Stage: "m/0:1", ComputeMs: quantiles{5, 15}, OverheadMs: quantiles{2, 2},
			BytesIn: byteCounts{100, 12, 16}, BytesOut: byteCounts{200, 24, 32},
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("summarize() = %+v, want %+v", got, want)
	}
}

func TestCompare(t *testing.T) {
	result := func(tokens []int64, logits ...[]float32) pipeline.Result {
		r := pipeline.Result{Tokens: tokens}
		for _, l := range logits {
			r.Steps = append(r.Steps, pipeline.Step{Logits: l})
		}
		return r
	}
	ref := result([]int64{1, 0}, []float32{0, 1}, []float32{5, 2})
	tests := []struct {
		name string
		got  pipeline.Result
		want comparison
	}{
		{"identical", ref, comparison{SameTokens: true, Steps: 2, Identical: true}},
		{"close", result([]int64{1, 0}, []float32{0, 1}, []float32{5, 2.5}), comparison{SameTokens: true, Steps: 2, MaxAbsDiff: 0.5}},
		{"diverged", result([]int64{0, 0}, []float32{1, 0.5}, []float32{99, 0}), comparison{Steps: 1, MaxAbsDiff: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := compare(tt.got, ref)
			if err != nil || got != tt.want {
				t.Errorf("compare() = %+v, %v, want %+v", got, err, tt.want)
			}
		})
	}
	if _, err := compare(result([]int64{1}, []float32{0}), ref); err == nil {
		t.Error("compare() of different vocabularies: no error")
	}
}

// cancelOnWrite stops a command once it has printed something.
type cancelOnWrite struct{ cancel context.CancelFunc }

func (c cancelOnWrite) Write(p []byte) (int, error) {
	c.cancel()
	return len(p), nil
}

// TestSplitModel runs SmolLM2 with its second half on another node.
func TestSplitModel(t *testing.T) {
	requireModel(t, "models--HuggingFaceTB--SmolLM2-135M")
	var stderr logBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("log:\n%s", stderr.String())
		}
	})

	w, err := startWorkers(t.Context(), []executor.StageID{"smollm2/15:30"}, "cpu", &stderr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	}()
	tr, id := listen(t)
	n := node.New(node.Config{ID: id, Transport: tr, Local: w})
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	flags := []string{
		"--device", "cpu", "--prompt", "The capital of France is",
		"--stages", "smollm2/0:15@local,smollm2/15:30@" + tr.Addr().String(),
	}
	t.Run("bench", func(t *testing.T) {
		var stdout bytes.Buffer
		args := append([]string{"bench", "--baseline", "smollm2/0:30@local", "--max-tokens", "4", "--repeat", "1"}, flags...)
		if got := run(t.Context(), args, &stdout, &stderr); got != 0 {
			t.Fatalf("run() = %d, want 0", got)
		}
		var r report
		if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if len(r.Measurements) != 4 {
			t.Fatalf("got %d measurements, want 4", len(r.Measurements))
		}
		for _, m := range r.Measurements[:2] {
			if c := m.VsBaseline; c == nil || !c.SameTokens || c.Steps != 4 || c.MaxAbsDiff > 1e-2 {
				t.Errorf("cache %v: compared with the baseline: %+v", m.Cache, c)
			}
			if want := []string{"cpu", "cpu"}; !slices.Equal(m.Devices, want) {
				t.Errorf("cache %v: devices = %q, want %q", m.Cache, m.Devices, want)
			}
			hidden := 576 * 4
			if want := map[bool]int{true: hidden, false: 8 * hidden}[m.Cache]; m.Stages[1].BytesIn.Last != want {
				t.Errorf("cache %v: last step sent %d bytes to stage 1, want %d", m.Cache, m.Stages[1].BytesIn.Last, want)
			}
		}
	})
	t.Run("interrupted", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		args := append([]string{"generate", "--max-tokens", "5000"}, flags...)
		if got := run(ctx, args, cancelOnWrite{cancel}, &stderr); got != 0 {
			t.Errorf("run() = %d, want 0", got)
		}
	})
}

func requireWorker(t *testing.T) {
	t.Helper()
	t.Chdir(filepath.Join("..", "..")) // where the python project is found
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv is not installed")
	}
	if _, err := os.Stat(filepath.Join("python", ".venv")); err != nil {
		t.Skip("python/.venv is missing: run make sync-python")
	}
	t.Setenv("UV_NO_SYNC", "1") // a test must not change the environment
}

func requireModel(t *testing.T, repo string) {
	t.Helper()
	requireWorker(t)
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip(err)
	}
	if _, err := os.Stat(filepath.Join(home, ".cache", "huggingface", "hub", repo)); err != nil {
		t.Skip("the weights are not downloaded: generate with smollm2 once")
	}
	t.Setenv("HF_HUB_OFFLINE", "1") // nor download anything
	// Three workers with a thread per core each would crowd out one another.
	t.Setenv("OMP_NUM_THREADS", "1")
}
