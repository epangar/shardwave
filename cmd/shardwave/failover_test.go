package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/transport"
)

// stubNode notes what it is asked in calls, and fails with err.
type stubNode struct {
	name  string
	err   error
	calls *[]string
}

func (n *stubNode) Execute(_ context.Context, req executor.Request) (executor.Response, error) {
	*n.calls = append(*n.calls, n.name+" runs "+string(req.Session[:1]))
	return executor.Response{}, n.err
}

func (n *stubNode) Release(_ context.Context, s executor.Session) error {
	*n.calls = append(*n.calls, n.name+" releases "+string(s[:1]))
	return nil
}

func TestFailover(t *testing.T) {
	var calls []string
	var log bytes.Buffer
	x, y, z := &stubNode{name: "x", calls: &calls}, &stubNode{name: "y", calls: &calls}, &stubNode{name: "z", calls: &calls}
	f := newFailover([]executor.Executor{x, y, z}, 1, slog.New(slog.NewTextHandler(&log, nil)))
	run := func(session byte) error {
		_, err := f.Execute(t.Context(), executor.Request{Session: executor.Session{session}, Stage: "m/2:4"})
		return err
	}
	release := func(session byte) {
		t.Helper()
		if err := f.Release(t.Context(), executor.Session{session}); err != nil {
			t.Errorf("Release(%c) = %v", session, err)
		}
	}
	check := func(when string, err, want error, wantCalls ...string) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Errorf("%s: Execute() = %v, want %v", when, err, want)
		}
		if !slices.Equal(calls, wantCalls) {
			t.Errorf("%s: calls = %q, want %q", when, calls, wantCalls)
		}
		calls = nil
	}

	check("at the start", run('a'), nil, "y runs a")
	y.err = transport.ErrNotConnected
	check("lost node", run('a'), transport.ErrNotConnected, "y runs a")
	y.err = nil
	check("same session", run('a'), nil, "y runs a")
	y.err = executor.ErrStageDown
	check("node without its worker", run('a'), executor.ErrStageDown, "y runs a")
	check("new session", run('b'), nil, "z runs b")
	y.err = nil
	release('a')
	check("release of the old session", nil, nil, "y releases a")
	check("no return", errors.Join(run('b'), run('c')), nil, "z runs b", "z runs c")
	z.err = transport.ErrNotConnected
	check("last node lost", run('c'), transport.ErrNotConnected, "z runs c")
	check("round", run('d'), nil, "x runs d")
	if log.Len() > 0 {
		t.Errorf("logged %q, want nothing", &log)
	}

	x.err = executor.ErrUnknownStage
	check("stage gone in mid-session", run('d'), executor.ErrStageDown, "x runs d")
	y.err, z.err = executor.ErrUnknownStage, nil
	check("one node without the stage", run('e'), nil, "y runs e", "z runs e")
	if got := log.String(); strings.Count(got, "passed over") != 1 || !strings.Contains(got, "m/2:4") {
		t.Errorf("logged %q, want a warning that names the stage", got)
	}
	check("same session after that", run('e'), nil, "z runs e")
	release('e')
	check("release after that", nil, nil, "y releases e", "z releases e")
	z.err = transport.ErrNotConnected
	_ = run('f') // makes x the next
	calls = nil
	x.err, y.err = executor.ErrUnknownStage, transport.ErrNotConnected
	err := run('g')
	check("one without the stage, one lost", err, transport.ErrNotConnected, "x runs g", "y runs g")
	if !errors.Is(err, executor.ErrUnknownStage) {
		t.Errorf("Execute() = %v, want it to mention the refusal too", err)
	}
	y.err, z.err = executor.ErrUnknownStage, executor.ErrUnknownStage
	err = run('h')
	check("nobody has the stage", err, executor.ErrUnknownStage, "z runs h", "x runs h", "y runs h")
	if errors.Is(err, transport.ErrNotConnected) {
		t.Errorf("Execute() = %v, want nothing that is retried", err)
	}
}

// deadAddr returns an address where nobody answers.
func deadAddr(t *testing.T) string {
	t.Helper()
	tr, _ := listen(t)
	addr := tr.Addr().String()
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func TestGenerateWithSeveralAddresses(t *testing.T) {
	fakeUV(t, fakeServe)
	var nodeLog logBuffer
	logOnFailure(t, &nodeLog)
	serving := startNode(t, &nodeLog, "--serve", "m/2:4")
	var otherLog, emptyLog logBuffer
	other, empty := startNode(t, &otherLog, "--serve", "m/0:2"), startNode(t, &emptyLog)
	dead, alsoDead := deadAddr(t), deadAddr(t)

	generate := func(where string) (status int, stdout, log string) {
		t.Helper()
		var out bytes.Buffer
		var errs logBuffer
		status = run(t.Context(), []string{
			"generate", "--prompt", "hello", "--max-tokens", "40", "--stages", "m/0:2@local,m/2:4@" + where,
		}, &out, &errs)
		return status, out.String(), errs.String()
	}
	_, want, _ := generate("local")
	const down, refuses = "starting without it", "does not serve the stage"
	tests := []struct {
		name, where string
		status      int
		says        []string
		not         string
	}{
		{"second is down", serving + "+" + dead, 0, []string{down, dead}, refuses},
		{"first is down", dead + "+" + serving, 0, []string{down, dead}, refuses},
		{"all are down", dead + "+" + alsoDead, 1, []string{"command failed", dead, alsoDead}, down},
		{"first serves another stage", other + "+" + serving, 0, []string{refuses, other, "m/2:4"}, down},
		{"none serves the stage", other + "+" + empty, 1, []string{"command failed", other, empty, "m/2:4"}, down},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, got, log := generate(tt.where)
			if status != tt.status {
				t.Errorf("run() = %d, want %d", status, tt.status)
			}
			if status == 0 && got != want {
				t.Errorf("printed %q, want %q", got, want)
			}
			for _, part := range tt.says {
				if !strings.Contains(log, part) {
					t.Errorf("nothing about %q in the log:\n%s", part, log)
				}
			}
			if strings.Contains(log, tt.not) || strings.Contains(log, "retrying") {
				t.Errorf("logged %q or a retry:\n%s", tt.not, log)
			}
		})
	}
}
