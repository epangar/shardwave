# 003 — SmolLM2-135M: does a modern model change the picture?

## Setup

- **Machine:** one Mac (Apple M4, 24 GB, macOS 27.0). Coordinator and serving
  node are two processes on it, connected over loopback. **There is no real
  network in these numbers.**
- **Code:** base commit `9fed70f` plus an uncommitted working tree.
- **Model:** SmolLM2-135M, F32, on MPS, greedy. 30 layers of width 576, with
  RoPE and grouped-query attention: 9 query heads share 3 key/value heads.
- **Split:** `smollm2/0:15` on the coordinator, `smollm2/15:30` on the other
  node. The baseline is `smollm2/0:30` in one worker of the coordinator.

## Hypothesis

Written before the benchmark ran, after [001](001-gpt2-cache-and-split.md) had
its numbers. Known from an earlier smoke run: split and unsplit gave the same
text.

1. **Correctness.** Bit-identical logits, as for GPT-2.
2. **Speed.** Slower per token than GPT-2 although the model is about the same
   size: 30 thin layers mean 2.5 times as many GPU operations, and with one
   token per step the operations cost more than the arithmetic in them. About
   twice the compute time with the cache.
3. **Overhead.** The same milliseconds as GPT-2, because the messages are about
   the same size (2304 and 196608 bytes per token). Over twice the compute, that
   is about half the share: 6% to 9% with the cache.
4. **KV cache.** 46080 bytes per token for all 30 layers, against 73728 for
   GPT-2's 12, because of the shared key/value heads.

## Results

Run on 2026-12-23 with `shardwave bench`: 256 tokens after a 5-token prompt, two
runs of five repetitions each. Like 001, this is the second set of
numbers, after a fix in `bench` and on a quieter machine. Raw
data is in `003-smollm2-split/raw/`, not in the repository.

**Correctness:** same tokens, largest logit difference 0 over 256 steps, with
and without the cache.

| | Tokens/s | ms per token | p95 | Compute, ms | Overhead share |
|---|---|---|---|---|---|
| One worker, no cache | 40.3–40.6 | 24.3–24.6 | 35.6–35.7 | 23.9–24.1 | 1.6% |
| One worker, cache | 80.1–84.4 | 11.7–12.0 | 13.7–14.8 | 11.3–11.6 | 3.0% |
| Two nodes, no cache | 36.1–36.3 | 26.5–26.9 | 38.3–38.5 | 25.2–25.6 | 4.7–5.0% |
| Two nodes, cache | 63.4–64.2 | 15.8–16.1 | 20.2–20.6 | 14.8–15.2 | 5.0–5.2% |

Times are the median per token after the prefill; *overhead* is defined in
[001](001-gpt2-cache-and-split.md).

| Hop between the nodes, bytes per token | Cache | No cache, last token |
|---|---|---|
| Coordinator → stage 1 | 2304 | 599040 |
| Stage 1 → coordinator, logits | 196608 | 196608 |

## What we learned

| Hypothesis | Verdict |
|---|---|
| 1. Bit-identical logits | Held |
| 2. About twice the compute of GPT-2 with the cache | **Too high:** about 1.6 times (11.5 against 7.1 ms in one worker) |
| 3. The same overhead in ms | Nearly: 0.74–0.75 ms of medians, GPT-2 0.60–0.66 ms |
| 3. A share of 6 to 9% | **Too high:** 5.0–5.2% |
| 4. A smaller KV cache | By calculation only; no run measured it |

- **The architecture made no difference to the system.** RoPE and grouped-query
  attention stay inside the worker; the protocol, the relay and the pipeline did
  not change.
- **Overhead is a cost per message, not per model.** It stayed almost the
  same in milliseconds, so its share shrinks as the stages get slower. The models that
  Shardwave is for should make the relay matter less.
- **Splitting cost more here:** 3.7 to 4.3 ms per token against 0.9 to 2.2 ms for
  GPT-2. Most of it is again longer compute, not overhead.

**Still to do:** the same run between the Mac and the PC.
