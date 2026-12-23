package pipeline

import (
	"errors"
	"math"
	"math/rand/v2"
)

// sampler picks tokens from logits.
type sampler struct {
	temperature float64
	rng         *rand.Rand
}

func newSampler(temperature float64, seed uint64) *sampler {
	return &sampler{
		temperature: temperature,
		rng:         rand.New(rand.NewPCG(seed, 0)), //nolint:gosec // reproducible by seed is the point
	}
}

func (s *sampler) next(logits []float32) (int64, error) {
	best := 0
	for i, l := range logits {
		if math.IsNaN(float64(l)) {
			return 0, errors.New("pipeline: logits contain NaN")
		}
		if l > logits[best] {
			best = i
		}
	}
	top := float64(logits[best])
	if math.IsInf(top, 0) {
		return 0, errors.New("pipeline: the largest logit is infinite")
	}
	if s.temperature == 0 {
		return int64(best), nil
	}

	// Relative to the largest logit, so that exp cannot overflow.
	weights := make([]float64, len(logits))
	var sum float64
	for i, l := range logits {
		weights[i] = math.Exp((float64(l) - top) / s.temperature)
		sum += weights[i]
	}
	r := s.rng.Float64() * sum
	for i, w := range weights {
		if r < w {
			return int64(i), nil
		}
		r -= w
	}
	return int64(best), nil // rounding left r at the very end
}
