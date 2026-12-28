package executor

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/rrambul/shardwave/internal/protocol"
)

// Message returns the wire form of r, correlated by id.
func (r Request) Message(id uint64) (*protocol.Execute, error) {
	if r.Pos < 0 || r.Pos > math.MaxUint32 {
		return nil, fmt.Errorf("executor: position %d is out of range", r.Pos)
	}
	return &protocol.Execute{
		ID:       id,
		Session:  r.Session,
		UseCache: r.UseCache,
		Pos:      uint32(r.Pos),
		Stage:    string(r.Stage),
		Input:    r.Input,
	}, nil
}

// RequestFrom is the inverse of Request.Message.
func RequestFrom(m *protocol.Execute) Request {
	return Request{
		Session:  m.Session,
		Stage:    StageID(m.Stage),
		UseCache: m.UseCache,
		Pos:      int(m.Pos),
		Input:    m.Input,
	}
}

// Message returns the wire form of r, correlated by id.
func (r Response) Message(id uint64) *protocol.Result {
	return &protocol.Result{ID: id, ComputeNanos: uint64(max(r.Compute, 0)), Output: r.Output}
}

// ResponseFrom is the inverse of Response.Message.
func ResponseFrom(m *protocol.Result) Response {
	return Response{Output: m.Output, Compute: time.Duration(min(m.ComputeNanos, math.MaxInt64))}
}

// ErrorMessage returns the wire form of err, correlated by id.
func ErrorMessage(id uint64, err error) *protocol.Error {
	m := &protocol.Error{ID: id, Code: protocol.CodeInternal, Message: err.Error()}
	switch {
	case errors.Is(err, ErrUnknownStage):
		m.Code = protocol.CodeUnknownStage
	case errors.Is(err, ErrCacheMiss):
		m.Code = protocol.CodeCacheMiss
	case errors.Is(err, ErrStageDown):
		m.Code = protocol.CodeStageDown
	}
	return m
}

// ErrorFrom is the inverse of ErrorMessage. The result matches the sentinel
// its code stands for.
func ErrorFrom(m *protocol.Error) error {
	var sentinel error
	switch m.Code {
	case protocol.CodeUnknownStage:
		sentinel = ErrUnknownStage
	case protocol.CodeCacheMiss:
		sentinel = ErrCacheMiss
	case protocol.CodeStageDown:
		sentinel = ErrStageDown
	default:
		return fmt.Errorf("executor: %s", m.Message)
	}
	return fmt.Errorf("%w: %s", sentinel, strings.TrimPrefix(m.Message, sentinel.Error()+": "))
}
