package mock_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/mock"
	"github.com/rrambul/shardwave/internal/protocol"
)

func TestExecute(t *testing.T) {
	// W_0 for d=2 is [[-0.75 -0.5] [-0.25 0]]; W_5 is [[0.5 0.75] [-0.75 -0.5]].
	tests := []struct {
		name  string
		stage executor.StageID
		in    []float32
		shape []int
		want  []float32
	}{
		{"layer 0", "matmul/0:1", []float32{4, 8}, []int{1, 2}, []float32{-5, -2}},
		{"layer 5", "matmul/5:6", []float32{4, 8}, []int{1, 2}, []float32{-4, -1}},
		{"two rows", "matmul/0:1", []float32{4, 8, 0, 4}, []int{2, 2}, []float32{-5, -2, -1, 0}},
		{"no rows", "matmul/0:1", nil, []int{0, 2}, nil},
	}
	e := mock.New("matmul/0:1", "matmul/5:6")
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := e.Execute(t.Context(), executor.Request{Stage: tc.stage, Input: protocol.NewF32(tc.in, tc.shape...)})
			if err != nil {
				t.Fatalf("Execute() error = %v", err)
			}
			got, err := resp.Output.Float32s()
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.want) || !slices.Equal(resp.Output.Shape, tc.shape) {
				t.Errorf("Execute() = %v %v, want %v %v", resp.Output.Shape, got, tc.shape, tc.want)
			}
		})
	}
}

func TestExecuteUnknownStage(t *testing.T) {
	e := mock.New("matmul/0:1", "matmul/0:2", "matmul/-1:0", "matmul/1:2x", "gpt2/0:1")
	for _, stage := range []executor.StageID{"", "matmul/3:4", "matmul/0:2", "matmul/-1:0", "matmul/1:2x", "gpt2/0:1"} {
		_, err := e.Execute(t.Context(), executor.Request{Stage: stage, Input: protocol.NewF32([]float32{1}, 1, 1)})
		if !errors.Is(err, executor.ErrUnknownStage) {
			t.Errorf("Execute(stage %q) error = %v, want ErrUnknownStage", stage, err)
		}
	}
}

func TestExecuteRejectsInput(t *testing.T) {
	e := mock.New("matmul/0:1")
	for name, in := range map[string]protocol.Tensor{
		"dtype":    protocol.NewI64([]int64{1}, 1, 1),
		"one dim":  protocol.NewF32([]float32{1}, 1),
		"no width": protocol.NewF32(nil, 1, 0),
		"too wide": protocol.NewF32(make([]float32, 1025), 1, 1025),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := e.Execute(t.Context(), executor.Request{Stage: "matmul/0:1", Input: in}); err == nil {
				t.Error("Execute() error = nil, want an error")
			}
		})
	}
}

func TestExecuteCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := mock.New("matmul/0:1").Execute(ctx, executor.Request{Stage: "matmul/0:1", Input: protocol.NewF32([]float32{1}, 1, 1)})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Execute() error = %v, want context.Canceled", err)
	}
}

func TestCachePosition(t *testing.T) {
	e := mock.New("matmul/0:1", "matmul/1:2")
	s := executor.NewSession()
	run := func(stage executor.StageID, useCache bool, pos, rows int) error {
		_, err := e.Execute(t.Context(), executor.Request{
			Session: s, Stage: stage, UseCache: useCache, Pos: pos,
			Input: protocol.NewF32(make([]float32, rows), rows, 1),
		})
		return err
	}
	steps := []struct {
		name      string
		stage     executor.StageID
		useCache  bool
		pos, rows int
		want      error
	}{
		{"prefill", "matmul/0:1", true, 0, 3, nil},
		{"next", "matmul/0:1", true, 3, 1, nil},
		{"repeated", "matmul/0:1", true, 3, 1, executor.ErrCacheMiss},
		{"other stage", "matmul/1:2", true, 4, 1, executor.ErrCacheMiss},
		{"uncached call leaves the session alone", "matmul/0:1", false, 0, 9, nil},
		{"continues", "matmul/0:1", true, 4, 1, nil},
		{"restart", "matmul/0:1", true, 0, 2, nil},
		{"after restart", "matmul/0:1", true, 2, 1, nil},
	}
	for _, tc := range steps {
		if err := run(tc.stage, tc.useCache, tc.pos, tc.rows); !errors.Is(err, tc.want) {
			t.Fatalf("%s: Execute() error = %v, want %v", tc.name, err, tc.want)
		}
	}
	if err := run("matmul/0:1", false, 3, 1); err == nil || errors.Is(err, executor.ErrCacheMiss) {
		t.Errorf("position without cache: Execute() error = %v, want one that is not ErrCacheMiss", err)
	}
	if err := e.Release(t.Context(), s); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	if err := run("matmul/0:1", true, 3, 1); !errors.Is(err, executor.ErrCacheMiss) {
		t.Errorf("after Release: Execute() error = %v, want ErrCacheMiss", err)
	}
}
