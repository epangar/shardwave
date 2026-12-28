package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/python"
	"github.com/rrambul/shardwave/internal/pipeline"
)

// report is the JSON that bench writes.
type report struct {
	Time         time.Time      `json:"time"`
	Coordinator  string         `json:"coordinator"`
	Prompt       string         `json:"prompt"`
	PromptTokens int            `json:"prompt_tokens"`
	MaxTokens    int            `json:"max_tokens"`
	Repetitions  int            `json:"repetitions"`
	DType        string         `json:"dtype"` // of the local stages; a node has its own
	Measurements []*measurement `json:"measurements"`
}

// measurement is one set of stages, with or without a KV cache.
type measurement struct {
	Placement  string   `json:"placement"`
	Devices    []string `json:"devices"` // one per stage
	Baseline   bool     `json:"baseline"`
	Cache      bool     `json:"cache"`
	Tokens     int      `json:"tokens"` // generated per repetition
	summary    `json:"summary"`
	VsBaseline *comparison `json:"vs_baseline,omitempty"`

	pipeline *pipeline.Pipeline
	warmUp   pipeline.Result
	results  []pipeline.Result
}

// summary describes the steps of one or more generations. The first step of
// each is the prefill; everything but PrefillMs and TokensPerSecond is about
// the steps after it. Steps that a recovery touched are left out.
type summary struct {
	TokensPerSecond float64        `json:"tokens_per_second"` // median, prefill included
	PrefillMs       quantiles      `json:"prefill_ms"`
	TokenMs         quantiles      `json:"token_ms"`
	TextMs          quantiles      `json:"text_ms"`          // detokenizing
	TextOverheadMs  quantiles      `json:"text_overhead_ms"` // part of TextMs: reaching the first stage to detokenize
	OverheadShare   float64        `json:"overhead_share"`   // of the time per token, all stages and the text
	Stages          []stageSummary `json:"stages"`
}

// stageSummary is the part of one stage. Overhead is all its time that is not
// computing: loopback to the worker and, for a remote stage, the network.
type stageSummary struct {
	Stage      executor.StageID `json:"stage"`
	ComputeMs  quantiles        `json:"compute_ms"`
	OverheadMs quantiles        `json:"overhead_ms"`
	BytesIn    byteCounts       `json:"bytes_in"`
	BytesOut   byteCounts       `json:"bytes_out"`
}

// byteCounts is the size of a stage's tensor in single steps, which grows with
// the text when there is no cache.
type byteCounts struct {
	Prefill int     `json:"prefill"`
	Mean    float64 `json:"mean_per_token"`
	Last    int     `json:"last"`
}

type quantiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
}

// comparison says how far the logits are from the baseline's. It stops at the
// first token that differs, after which the inputs are not the same.
type comparison struct {
	SameTokens bool    `json:"same_tokens"`
	Steps      int     `json:"steps_compared"`
	Identical  bool    `json:"logits_identical"`
	MaxAbsDiff float64 `json:"logits_max_abs_diff"`
}

func runBench(ctx context.Context, args []string, stdout, stderr io.Writer, log *slog.Logger) (err error) {
	fs := newFlags("bench", stderr)
	model := addModelFlags(fs)
	baseline := fs.String("baseline", "", "reference --stages to measure too and compare logits with")
	repeat := fs.Int("repeat", 5, "repetitions after the warm-up")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	plan, err := model.parse()
	if err != nil {
		return usageError(fs, err)
	}
	if *model.maxTokens < 2 || *repeat < 1 {
		return usageError(fs, errors.New("bench needs --max-tokens of at least 2 and --repeat of at least 1"))
	}
	plans, specs := [][]placement{plan}, []string{*model.stages}
	if *baseline != "" {
		if len(splitList(*baseline)) == 0 {
			return usageError(fs, errors.New("--baseline has no stages"))
		}
		ref, err := parsePlacements(*baseline)
		if err != nil {
			return usageError(fs, fmt.Errorf("--baseline: %w", err))
		}
		plans, specs = append(plans, ref), append(specs, *baseline)
	}

	for _, p := range slices.Concat(plans...) {
		if len(p.addrs()) > 1 {
			return usageError(fs, fmt.Errorf("stage %q has several addresses, but bench never moves a stage and takes one", p.stage))
		}
	}

	c, err := openCluster(ctx, *model.key, log)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.close()) }()
	ps, err := c.pipelines(ctx, python.Config{Device: *model.device, DType: *model.dtype, Stderr: stderr}, plans...)
	if err != nil {
		return err
	}

	var runs []*measurement
	for i, p := range ps {
		devices, err := p.Devices(ctx)
		if err != nil {
			return err
		}
		for _, cache := range []bool{false, true} {
			runs = append(runs, &measurement{Placement: specs[i], Devices: devices, Baseline: i > 0, Cache: cache, pipeline: p})
		}
	}
	if err := measure(ctx, log, runs, *model.prompt, *model.maxTokens, *repeat); err != nil {
		return err
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(report{
		Time:         time.Now().UTC(),
		Coordinator:  runtime.GOOS + "/" + runtime.GOARCH,
		Prompt:       *model.prompt,
		PromptTokens: runs[0].warmUp.PromptTokens,
		MaxTokens:    *model.maxTokens,
		Repetitions:  *repeat,
		DType:        *model.dtype,
		Measurements: runs,
	})
}

// measure fills runs. The repetitions are interleaved, so that a machine that
// slows down affects every measurement alike.
func measure(ctx context.Context, log *slog.Logger, runs []*measurement, prompt string, maxTokens, repeat int) error {
	for rep := range repeat + 1 {
		log.Info("measuring", "repetition", rep, "of", repeat) // 0 is the warm-up
		for _, m := range runs {
			// Workers that sat idle while others were measured are slow at
			// first, which would otherwise count as prefill.
			if _, err := m.pipeline.Generate(ctx, prompt, pipeline.Options{MaxTokens: 1, UseCache: m.Cache}, nil); err != nil {
				return err
			}
			res, err := m.pipeline.Generate(ctx, prompt, pipeline.Options{
				MaxTokens: maxTokens, UseCache: m.Cache, KeepLogits: rep == 0,
			}, nil)
			if err != nil {
				return err
			}
			if len(res.Steps) < 2 {
				return errors.New("the model ended the text at once, so there is nothing to measure")
			}
			if rep == 0 {
				m.warmUp = res
			} else {
				m.results = append(m.results, res)
			}
		}
	}
	for _, m := range runs {
		m.Tokens = len(m.warmUp.Tokens)
		m.summary = summarize(m.results)
		for _, ref := range runs {
			if !m.Baseline && ref.Baseline && ref.Cache == m.Cache {
				cmp, err := compare(m.warmUp, ref.warmUp)
				if err != nil {
					return err
				}
				m.VsBaseline = &cmp
			}
		}
	}
	return nil
}

// summarize needs at least one result, each with at least one step.
func summarize(results []pipeline.Result) summary {
	rates := make([]float64, 0, len(results))
	var prefill, token, text, textOverhead []float64
	var wall, overhead time.Duration
	stages := make([]stageSummary, len(results[0].Steps[0].Stages))
	computes, overheads := make([][]float64, len(stages)), make([][]float64, len(stages))

	for _, res := range results {
		var total time.Duration
		counted := 0
		for i, step := range res.Steps {
			if step.Recovered {
				continue
			}
			counted++
			total += step.Wall
			if i == 0 {
				prefill = append(prefill, ms(step.Wall))
				continue
			}
			token = append(token, ms(step.Wall))
			wall += step.Wall
			rest := step.Wall
			for j, st := range step.Stages {
				rest -= st.Wall
				overhead += st.Overhead()
				computes[j] = append(computes[j], ms(st.Compute))
				overheads[j] = append(overheads[j], ms(st.Overhead()))
			}
			text = append(text, ms(rest))
			overhead += step.Decode.Overhead()
			textOverhead = append(textOverhead, ms(step.Decode.Overhead()))
		}
		if total > 0 { // the clock of Windows can miss a very short run
			rates = append(rates, float64(counted)/total.Seconds())
		}
	}

	steps := results[0].Steps // sizes are the same in every repetition
	for j := range stages {
		stages[j] = stageSummary{
			Stage:      steps[0].Stages[j].Stage,
			ComputeMs:  quantilesOf(computes[j]),
			OverheadMs: quantilesOf(overheads[j]),
			BytesIn:    countBytes(steps, func(s pipeline.Step) int { return s.Stages[j].BytesIn }),
			BytesOut:   countBytes(steps, func(s pipeline.Step) int { return s.Stages[j].BytesOut }),
		}
	}
	s := summary{
		TokensPerSecond: quantilesOf(rates).P50,
		PrefillMs:       quantilesOf(prefill),
		TokenMs:         quantilesOf(token),
		TextMs:          quantilesOf(text),
		TextOverheadMs:  quantilesOf(textOverhead),
		Stages:          stages,
	}
	if wall > 0 {
		s.OverheadShare = float64(overhead) / float64(wall)
	}
	return s
}

func countBytes(steps []pipeline.Step, size func(pipeline.Step) int) byteCounts {
	var c byteCounts
	total, counted := 0, 0
	for i, s := range steps {
		if s.Recovered {
			continue
		}
		c.Last = size(s)
		if i == 0 {
			c.Prefill = c.Last
			continue
		}
		total += c.Last
		counted++
	}
	if counted > 0 {
		c.Mean = float64(total) / float64(counted)
	}
	return c
}

// quantilesOf uses the nearest rank. It is zero without values.
func quantilesOf(v []float64) quantiles {
	if len(v) == 0 {
		return quantiles{}
	}
	sorted := slices.Sorted(slices.Values(v))
	at := func(q float64) float64 { return sorted[int(math.Ceil(q*float64(len(sorted))))-1] }
	return quantiles{P50: at(0.50), P95: at(0.95)}
}

func compare(got, want pipeline.Result) (comparison, error) {
	c := comparison{SameTokens: slices.Equal(got.Tokens, want.Tokens)}
	for i := range min(len(got.Steps), len(want.Steps)) {
		a, b := got.Steps[i].Logits, want.Steps[i].Logits
		if len(a) == 0 { // or a run without them would count as identical
			return comparison{}, errors.New("no logits to compare")
		}
		if len(a) != len(b) {
			return comparison{}, fmt.Errorf("baseline has %d logits, want %d", len(b), len(a))
		}
		for j := range a {
			c.MaxAbsDiff = max(c.MaxAbsDiff, math.Abs(float64(a[j])-float64(b[j])))
		}
		c.Steps++
		if i >= len(got.Tokens) || i >= len(want.Tokens) || got.Tokens[i] != want.Tokens[i] {
			break
		}
	}
	c.Identical = c.MaxAbsDiff == 0
	return c, nil
}
