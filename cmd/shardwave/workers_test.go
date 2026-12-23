package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/python"
	"github.com/rrambul/shardwave/internal/protocol"
)

// The test binary stands in for uv, and so for the worker, when fakeEnv is set.
const (
	fakeEnv   = "SHARDWAVE_FAKE_UV"
	fakeServe = "serve" // logs each Release
	fakeHang  = "hang"  // survives the end of the connection
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(fakeEnv); mode != "" {
		if err := fakeWorker(mode); err != nil {
			fmt.Fprintln(os.Stderr, "fake worker:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func fakeWorker(mode string) error {
	addr := os.Args[slices.Index(os.Args, "--connect")+1]
	var ready protocol.Ready
	if _, err := hex.Decode(ready.Token[:], []byte(os.Getenv("SHARDWAVE_WORKER_TOKEN"))); err != nil {
		return err
	}
	payload, err := ready.MarshalBinary()
	if err != nil {
		return err
	}
	var d net.Dialer
	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		return err
	}
	if err := protocol.WriteFrame(conn, protocol.Frame{Type: protocol.MsgReady, Payload: payload}); err != nil {
		return err
	}
	for {
		f, err := protocol.ReadFrame(conn)
		if mode == fakeHang && err != nil {
			time.Sleep(time.Minute) // the node kills us long before
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if f.Type == protocol.MsgRelease {
			fmt.Fprintln(os.Stderr, "released")
		}
	}
}

// fakeUV puts the test binary on PATH under the name uv.
func fakeUV(t *testing.T, mode string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	dir, name := t.TempDir(), "uv"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	if err := os.WriteFile(filepath.Join(dir, name), binary, 0o700); err != nil { //nolint:gosec // it has to be executable
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(fakeEnv, mode)
}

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

func TestStuckWorkerDoesNotDelayRelease(t *testing.T) {
	fakeUV(t, fakeServe)
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	var log logBuffer
	w, err := startWorkers(ctx, []executor.StageID{"m/0:1"}, "cpu", on("released", &log, cancel))
	if err != nil {
		t.Fatal(err)
	}
	healthy := w.byStage["m/0:1"]
	t.Cleanup(func() {
		if err := healthy.Close(); err != nil {
			t.Error(err)
		}
	})
	for i := range 8 { // the zero Worker never takes a message
		w.byStage[executor.StageID(fmt.Sprintf("stuck/%d:%d", i, i+1))] = new(python.Worker)
	}
	if err := w.Release(ctx, executor.NewSession()); !errors.Is(err, context.Canceled) {
		t.Errorf("Release() = %v, want Canceled as soon as the healthy worker released", err)
	}
}

func TestFindWorker(t *testing.T) {
	half, whole := new(python.Worker), new(python.Worker)
	w := &workers{byStage: map[executor.StageID]*python.Worker{"org/m/0:6": half, "org/m/0:12": whole}}
	for id, want := range map[executor.StageID]*python.Worker{
		"org/m/0:6": half, "org/m/0:6/encode": half, "org/m/0:6/device": half,
		"org/m/0:12": whole, "org/m/0:12/decode": whole,
		"org/m/6:12": nil, "org/m/encode": nil, "m": nil, "": nil,
	} {
		if got := w.find(id); got != want {
			t.Errorf("find(%q) = %p, want %p", id, got, want)
		}
	}
	if _, err := w.Execute(t.Context(), executor.Request{Stage: "org/m/6:12"}); !errors.Is(err, executor.ErrUnknownStage) {
		t.Errorf("Execute() of a stage that is not served = %v, want ErrUnknownStage", err)
	}
}
