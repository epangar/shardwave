# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

delegated: a static site in `site/` (plain HTML, CSS and a little JavaScript, no framework, no
dependencies), built by a Node script and published with GitHub Pages, the same way as Arcula
(https://rrambul.github.io/arcula/).

## Users

- **Primary: curious developers** who like Go, distributed systems or local AI. They want to
  understand how one model can run split across machines, then read the code or run the demo.
- **Secondary (inferred):** people with a spare machine or two who follow local AI. They must not
  leave believing it already runs large models.

## Product Purpose

An open-source peer-to-peer system that runs one AI model split across several machines. A model is
cut by layers into stages, each stage runs on a different node, and activations travel from one to
the next until a token comes out. The goal is to run models too large for any one of the machines.
Success for the page: a developer understands the mechanism in seconds and opens the repository or
runs `make demo`.

## Positioning

- The networking is hand-rolled in Go and readable: identity, handshake, framing, liveness and
  recovery, on the standard library, with no libp2p.
- The split is exact: the logits of a split GPT-2 are identical to those of the unsplit one.
- A generation survives a lost stage: it replays its tokens and goes on with the same text.
- Every claim is an experiment in the repository, with a hypothesis written first.

## Operating Context

- Built from source: Go 1.27 and uv; `make sync-python`, then `make demo` (GPT-2 in two halves; the
  first run downloads the weights).
- Go is the node; Python with PyTorch is a worker behind it.
- The page is read by someone deciding in a minute whether the repository deserves an hour.

## Capabilities and Constraints

- Works today: GPT-2 124M and SmolLM2-135M split over nodes, KV cache per stage, `node`, `generate`
  and `bench`, time limits, worker restart, reconnection, resuming.
- Hub and spoke: every hop passes through the node that generates (the coordinator).
- **Not done:** a run across two real machines, Windows with CUDA, a model that does not fit on one
  machine, encryption, choosing another node for a lost stage, surviving the loss of the coordinator.
- Traffic is neither encrypted nor authenticated after the handshake: trusted networks only.
- Resumed text can differ in the rare case that two tokens nearly tie.
- Terms: node, stage (`gpt2/0:6`, a half-open range of layers), coordinator, worker, activation.
- License: MIT. Repository: https://github.com/rrambul/shardwave.

## Brand Commitments

- Name: Shardwave, one word.
- Status label: an early, experimental open-source project (chosen by the owner for the page).
- Languages of the page: English by default, Brazilian Portuguese as the second.
- Voice: plain, exact, honest about what has not been tested.

## Evidence on Hand

- `docs/experiments/001` to `003`: measured on one Apple M4 Mac over loopback, so not a network.
  GPT-2 with cache: 132 to 134 tokens/s with one worker, 107 to 115 with two nodes; overhead 7.4 to
  9.2% of the time per token. An activation is 3072 bytes per token, the logits 201028.
- `docs/adr/0001` to `0003`, `docs/NORTH_STAR.md`.
- Process-level tests that kill and suspend real processes; at least 90% coverage per package.
- Absent, never invent: users, stars, testimonials, network benchmarks, large-model results, logos
  of adopters, a hosted demo.

## Product Principles

1. Show the mechanism, not a promise about it.
2. Every number has its experiment and its conditions next to it.
3. What is untested is said as plainly as what works.
4. Small enough to read: fewer parts over more features.

## Accessibility & Inclusion

- Text at 4.5:1 or better, full keyboard use, reduced motion respected, works at 375 px, English
  and Portuguese.
