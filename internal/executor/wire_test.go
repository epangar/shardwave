package executor_test

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/protocol"
)

func TestRequestRoundTrip(t *testing.T) {
	want := executor.Request{
		Session: executor.NewSession(), Stage: "gpt2/0:6", UseCache: true, Pos: 4,
		Input: protocol.NewI64([]int64{1}, 1, 1),
	}
	m, err := want.Message(9)
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != 9 {
		t.Errorf("Message(9).ID = %d", m.ID)
	}
	if got := executor.RequestFrom(m); !reflect.DeepEqual(got, want) {
		t.Errorf("RequestFrom() = %+v, want %+v", got, want)
	}
}

func TestRequestRejectsPosition(t *testing.T) {
	for _, pos := range []int{-1, math.MaxUint32 + 1} {
		if _, err := (executor.Request{Pos: pos}).Message(1); err == nil {
			t.Errorf("Message() with Pos %d succeeded", pos)
		}
	}
}

func TestResponseRoundTrip(t *testing.T) {
	want := executor.Response{Output: protocol.NewU8([]byte("x")), Compute: time.Millisecond}
	if got := executor.ResponseFrom(want.Message(1)); !reflect.DeepEqual(got, want) {
		t.Errorf("ResponseFrom() = %+v, want %+v", got, want)
	}
}

func TestErrorKeepsIdentity(t *testing.T) {
	for _, want := range []error{executor.ErrUnknownStage, executor.ErrCacheMiss, executor.ErrStageDown} {
		wrapped := fmt.Errorf("%w: detail", want)
		got := executor.ErrorFrom(executor.ErrorMessage(3, wrapped))
		if !errors.Is(got, want) || got.Error() != wrapped.Error() {
			t.Errorf("ErrorFrom() = %v, want %v", got, wrapped)
		}
	}
	got := executor.ErrorFrom(executor.ErrorMessage(3, errors.New("boom")))
	if errors.Is(got, executor.ErrUnknownStage) || errors.Is(got, executor.ErrCacheMiss) || errors.Is(got, executor.ErrStageDown) {
		t.Errorf("ErrorFrom(internal) = %v matches a sentinel", got)
	}
}
