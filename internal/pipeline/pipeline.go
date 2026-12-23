// Package pipeline generates text with a model whose layers are split into
// stages, each run by an executor that may be on another machine.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/protocol"
)

const (
	releaseTimeout = 5 * time.Second

	// maxPassTokens splits a long prefill, so that its activations fit in a
	// frame for hidden sizes below 4096. Only a cache makes that possible.
	maxPassTokens = 1024
)

// Stage is a range of layers, such as "gpt2/0:6", and where it runs.
type Stage struct {
	ID       executor.StageID
	Executor executor.Executor
}

// Pipeline is a model split into stages.
type Pipeline struct {
	stages []Stage
}

// Options controls one generation.
type Options struct {
	MaxTokens   int
	UseCache    bool    // send only the new token after the first step
	Temperature float64 // 0 always picks the most likely token
	Seed        uint64
	KeepLogits  bool // fill Step.Logits
}

// Validate reports whether Generate accepts o.
func (o Options) Validate() error {
	if o.MaxTokens <= 0 {
		return fmt.Errorf("pipeline: MaxTokens is %d, want at least 1", o.MaxTokens)
	}
	if !(o.Temperature >= 0) || math.IsInf(o.Temperature, 1) { // the negation also catches NaN
		return fmt.Errorf("pipeline: temperature %v is not a finite number from 0", o.Temperature)
	}
	return nil
}

// Result is what a generation produced and what it cost. Neither Text nor
// Tokens includes the prompt or the end-of-sequence token.
type Result struct {
	Text         string
	Tokens       []int64
	PromptTokens int
	Steps        []Step
}

// Step is what it takes to get one token. A long prefill passes through the
// stages in several parts, which Stages adds up.
type Step struct {
	Tokens int           // length of the input
	Wall   time.Duration // until the new token was decoded
	Stages []StageStats
	Decode StageStats // turning tokens into text; zero if the token ended the text
	Logits []float32  // nil unless Options.KeepLogits is set
}

// StageStats is the cost of one stage in one step. Bytes count tensor data
// without headers.
type StageStats struct {
	Stage    executor.StageID
	Wall     time.Duration
	Compute  time.Duration
	BytesIn  int
	BytesOut int
}

// Overhead returns the time spent on anything but computing.
func (s StageStats) Overhead() time.Duration { return s.Wall - s.Compute }

func (s StageStats) plus(o StageStats) StageStats {
	return StageStats{
		Stage: o.Stage, Wall: s.Wall + o.Wall, Compute: s.Compute + o.Compute,
		BytesIn: s.BytesIn + o.BytesIn, BytesOut: s.BytesOut + o.BytesOut,
	}
}

// New returns a pipeline over stages, whose IDs must pass Check.
func New(stages []Stage) (*Pipeline, error) {
	ids := make([]executor.StageID, len(stages))
	for i, s := range stages {
		if s.Executor == nil {
			return nil, fmt.Errorf("pipeline: stage %q has no executor", s.ID)
		}
		ids[i] = s.ID
	}
	if err := Check(ids); err != nil {
		return nil, err
	}
	return &Pipeline{stages: slices.Clone(stages)}, nil
}

// Check reports whether stages cover one model from layer 0 without gaps. How
// many layers the model has is known only to its executors.
func Check(stages []executor.StageID) error {
	if len(stages) == 0 {
		return errors.New("pipeline: no stages")
	}
	var model string
	next := 0
	for i, id := range stages {
		m, first, end, err := parseStage(id)
		if err != nil {
			return err
		}
		if i == 0 {
			model = m
		}
		switch {
		case m != model:
			return fmt.Errorf("pipeline: stage %q is not part of model %q", id, model)
		case first != next:
			return fmt.Errorf("pipeline: stage %q starts at layer %d, want %d", id, first, next)
		}
		next = end
	}
	return nil
}

func parseStage(id executor.StageID) (model string, first, end int, err error) {
	bad := fmt.Errorf(`pipeline: stage %q does not look like "model/0:6"`, id)
	i := strings.LastIndex(string(id), "/") // the model name may contain slashes
	if i <= 0 {
		return "", 0, 0, bad
	}
	from, to, ok := strings.Cut(string(id[i+1:]), ":")
	if !ok {
		return "", 0, 0, bad
	}
	first, err1 := strconv.Atoi(from)
	end, err2 := strconv.Atoi(to)
	if err1 != nil || err2 != nil || first < 0 || end <= first {
		return "", 0, 0, bad
	}
	return string(id[:i]), first, end, nil
}

// Generate continues prompt until the model ends the text or MaxTokens is
// reached. It calls onText, unless nil, with each piece of Result.Text as it
// becomes available. On error the Result holds what was generated before it.
func (p *Pipeline) Generate(ctx context.Context, prompt string, opts Options, onText func(string)) (res Result, err error) {
	if err := opts.Validate(); err != nil {
		return Result{}, err
	}
	sample := newSampler(opts.Temperature, opts.Seed)
	session := executor.NewSession()
	defer func() { err = errors.Join(err, p.release(ctx, session)) }()

	eos, err := p.tokens(ctx, session, "eos", nil)
	if err != nil {
		return Result{}, err
	}
	input, err := p.tokens(ctx, session, "encode", []byte(prompt))
	if err != nil {
		return Result{}, err
	}
	if len(input) == 0 {
		return Result{}, errors.New("pipeline: prompt has no tokens")
	}

	res.PromptTokens = len(input)
	out := textStream{onText: onText}
	defer func() {
		out.flush()
		res.Text = out.text.String()
	}()

	pos := 0
	for len(res.Tokens) < opts.MaxTokens {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		start := time.Now()
		logits, stats, err := p.forward(ctx, session, opts.UseCache, pos, input)
		if err != nil {
			return res, err
		}
		step := Step{Tokens: len(input), Stages: stats}
		if opts.KeepLogits {
			step.Logits = logits
		}
		token, err := sample.next(logits)
		if err != nil {
			return res, err
		}
		if slices.Contains(eos, token) {
			step.Wall = time.Since(start)
			res.Steps = append(res.Steps, step)
			return res, nil
		}
		// The whole text each time: a character can span tokens.
		res.Tokens = append(res.Tokens, token)
		text, decode, err := p.decode(ctx, session, res.Tokens)
		if err != nil {
			res.Tokens = res.Tokens[:len(res.Tokens)-1] // keep Tokens in step with Text
			return res, err
		}
		step.Decode = decode
		step.Wall = time.Since(start)
		res.Steps = append(res.Steps, step)
		if err := out.update(text); err != nil {
			return res, err
		}

		if opts.UseCache {
			pos += len(input)
			input = []int64{token}
		} else {
			input = append(input, token)
		}
	}
	return res, nil
}

// forward runs every stage and returns the logits of the last position.
func (p *Pipeline) forward(ctx context.Context, session executor.Session, useCache bool, pos int, input []int64) ([]float32, []StageStats, error) {
	stats := make([]StageStats, len(p.stages))
	for useCache && len(input) > maxPassTokens {
		if _, err := p.pass(ctx, session, true, pos, input[:maxPassTokens], stats); err != nil {
			return nil, nil, err
		}
		pos += maxPassTokens
		input = input[maxPassTokens:]
	}
	x, err := p.pass(ctx, session, useCache, pos, input, stats)
	if err != nil {
		return nil, nil, err
	}

	last := p.stages[len(p.stages)-1].ID
	if x.DType != protocol.F32 || len(x.Shape) != 2 || x.Shape[0] != 1 || x.Shape[1] == 0 {
		return nil, nil, fmt.Errorf("pipeline: final stage %q does not end the model: it returned dtype %d of shape %v, want F32 logits [1 vocab]", last, x.DType, x.Shape)
	}
	logits, err := x.Float32s()
	if err != nil {
		return nil, nil, stageError(last, err)
	}
	return logits, stats, nil
}

// pass sends input through every stage once and adds the cost to stats.
func (p *Pipeline) pass(ctx context.Context, session executor.Session, useCache bool, pos int, input []int64, stats []StageStats) (protocol.Tensor, error) {
	x := protocol.NewI64(input, 1, len(input))
	for i, s := range p.stages {
		out, cost, err := execute(ctx, s.Executor, executor.Request{
			Session: session, Stage: s.ID, UseCache: useCache, Pos: pos, Input: x,
		})
		if err != nil {
			return protocol.Tensor{}, err
		}
		stats[i] = stats[i].plus(cost)
		x = out
		if i < len(p.stages)-1 {
			if x.DType != protocol.F32 || len(x.Shape) != 3 || x.Shape[0] != 1 || x.Shape[1] != len(input) {
				return protocol.Tensor{}, fmt.Errorf("pipeline: stage %q returned dtype %d of shape %v, want F32 [1 %d hidden]", s.ID, x.DType, x.Shape, len(input))
			}
		}
	}
	return x, nil
}

func execute(ctx context.Context, e executor.Executor, req executor.Request) (protocol.Tensor, StageStats, error) {
	start := time.Now()
	resp, err := e.Execute(ctx, req)
	if err != nil {
		return protocol.Tensor{}, StageStats{}, stageError(req.Stage, err)
	}
	return resp.Output, StageStats{
		Stage: req.Stage, Wall: time.Since(start), Compute: resp.Compute,
		BytesIn: len(req.Input.Data), BytesOut: len(resp.Output.Data),
	}, nil
}

// Devices returns where each stage computes, such as "mps" or "cuda".
func (p *Pipeline) Devices(ctx context.Context) (devices []string, err error) {
	session := executor.NewSession()
	defer func() { err = errors.Join(err, p.release(ctx, session)) }()
	for _, s := range p.stages {
		out, _, err := execute(ctx, s.Executor, executor.Request{
			Session: session, Stage: s.ID + "/device", Input: protocol.NewU8(nil),
		})
		if err != nil {
			return nil, err
		}
		devices = append(devices, string(out.Data))
	}
	return devices, nil
}

// textStage names one of the model's text stages, which come with layer 0.
func (p *Pipeline) textStage(name string) executor.StageID {
	return p.stages[0].ID + executor.StageID("/"+name)
}

func (p *Pipeline) text(ctx context.Context, session executor.Session, name string, input protocol.Tensor) (protocol.Tensor, StageStats, error) {
	return execute(ctx, p.stages[0].Executor, executor.Request{Session: session, Stage: p.textStage(name), Input: input})
}

func (p *Pipeline) tokens(ctx context.Context, session executor.Session, name string, input []byte) ([]int64, error) {
	out, _, err := p.text(ctx, session, name, protocol.NewU8(input))
	if err != nil {
		return nil, err
	}
	ids, err := out.Int64s()
	if err != nil {
		return nil, stageError(p.textStage(name), err)
	}
	return ids, nil
}

func (p *Pipeline) decode(ctx context.Context, session executor.Session, tokens []int64) ([]byte, StageStats, error) {
	out, cost, err := p.text(ctx, session, "decode", protocol.NewI64(tokens, 1, len(tokens)))
	if err != nil {
		return nil, StageStats{}, err
	}
	if out.DType != protocol.U8 {
		return nil, StageStats{}, fmt.Errorf("pipeline: stage %q returned dtype %d, want U8", p.textStage("decode"), out.DType)
	}
	return out.Data, cost, nil
}

// release frees the session on every stage, even if ctx is cancelled.
func (p *Pipeline) release(ctx context.Context, session executor.Session) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	errs := make([]error, len(p.stages))
	var wg sync.WaitGroup
	for i, s := range p.stages {
		wg.Go(func() {
			if err := s.Executor.Release(ctx, session); err != nil {
				errs[i] = stageError(s.ID, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func stageError(id executor.StageID, err error) error {
	return fmt.Errorf("pipeline: stage %q: %w", id, err)
}
