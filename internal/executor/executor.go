// Package executor defines the port that runs a model stage, wherever the
// stage lives. Adapters live in subpackages.
package executor

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/rrambul/shardwave/internal/protocol"
)

// Errors that keep their identity across the wire.
var (
	ErrUnknownStage = errors.New("executor: stage is not served here")
	ErrCacheMiss    = errors.New("executor: session cache does not match position")
	ErrStageDown    = errors.New("executor: stage is down")
)

// StageID names a unit of work, such as "gpt2/0:6" for a range of layers.
type StageID string

// Session identifies one generation, and the KV cache it owns on each stage.
type Session [16]byte

// NewSession returns a random session.
func NewSession() Session {
	var s Session
	_, _ = rand.Read(s[:]) // never fails: crypto/rand aborts the program instead
	return s
}

// Request is one forward pass. Pos counts the tokens already cached when
// UseCache is set.
type Request struct {
	Session  Session
	Stage    StageID
	UseCache bool
	Pos      int
	Input    protocol.Tensor
}

// Response is a stage's output and the time spent computing it.
type Response struct {
	Output  protocol.Tensor
	Compute time.Duration
}

// Executor runs stages. Release frees a session's cache; releasing an unknown
// session is not an error.
type Executor interface {
	Execute(ctx context.Context, req Request) (Response, error)
	Release(ctx context.Context, s Session) error
}
