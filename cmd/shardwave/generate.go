package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/rrambul/shardwave/internal/pipeline"
)

// modelFlags are the flags that generate and bench share.
type modelFlags struct {
	stages, prompt, device, key *string
	maxTokens                   *int
}

func addModelFlags(fs *flag.FlagSet) modelFlags {
	return modelFlags{
		stages:    fs.String("stages", "", stagesUsage),
		prompt:    fs.String("prompt", "", "text to continue"),
		maxTokens: fs.Int("max-tokens", 32, "most tokens to generate"),
		device:    fs.String("device", "auto", deviceUsage),
		key:       fs.String("key", "", keyUsage),
	}
}

// parse checks what can be checked before any model is loaded. Whether the
// stages reach the model's last layer is not known until then.
func (m modelFlags) parse() ([]placement, error) {
	if *m.prompt == "" {
		return nil, errors.New("--prompt is required")
	}
	if *m.maxTokens < 1 {
		return nil, errors.New("--max-tokens must be at least 1")
	}
	return parsePlacements(*m.stages)
}

func runGenerate(ctx context.Context, args []string, stdout, stderr io.Writer, log *slog.Logger) (err error) {
	fs := newFlags("generate", stderr)
	model := addModelFlags(fs)
	noCache := fs.Bool("no-cache", false, "send the whole sequence at every step")
	temperature := fs.Float64("temperature", 0, "randomness; 0 always picks the likeliest token")
	seed := fs.Uint64("seed", 0, "seed for a temperature above 0")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	plan, err := model.parse()
	if err != nil {
		return usageError(fs, err)
	}
	opts := pipeline.Options{
		MaxTokens:   *model.maxTokens,
		UseCache:    !*noCache,
		Temperature: *temperature,
		Seed:        *seed,
	}
	if err := opts.Validate(); err != nil {
		return usageError(fs, err)
	}

	c, err := openCluster(ctx, *model.key, log)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.close()) }()
	ps, err := c.pipelines(ctx, *model.device, stderr, plan)
	if err != nil {
		return err
	}

	res, err := ps[0].Generate(ctx, *model.prompt, opts, func(text string) { fmt.Fprint(stdout, text) })
	fmt.Fprintln(stdout)
	writeSummary(stderr, res)
	return err
}

func writeSummary(w io.Writer, res pipeline.Result) {
	if len(res.Steps) == 0 {
		return
	}
	s := summarize([]pipeline.Result{res})
	fmt.Fprintf(w, "\n%d prompt tokens, %d generated, %.1f tokens/s, prefill %.1f ms\n",
		res.PromptTokens, len(res.Tokens), s.TokensPerSecond, s.PrefillMs.P50)
	if len(res.Steps) == 1 {
		return
	}
	fmt.Fprintf(w, "after the prefill, p50 per token: %.1f ms\n", s.TokenMs.P50)
	for _, st := range s.Stages {
		fmt.Fprintf(w, "%-16s compute %.1f ms, overhead %.1f ms, last step %d bytes in, %d out\n",
			st.Stage, st.ComputeMs.P50, st.OverheadMs.P50, st.BytesIn.Last, st.BytesOut.Last)
	}
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
