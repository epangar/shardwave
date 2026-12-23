# Shardwave

Open-source, decentralized P2P system for running AI models too large for a
single GPU across multiple independent machines, via distributed model
inference.

**This is a learning project.** It is not a product and does not intend to
become one. Decisions optimize for understanding distributed systems and
distributed inference, not for shipping. Read
[`docs/NORTH_STAR.md`](docs/NORTH_STAR.md) first.

**Status:** GPT-2 124M and SmolLM2-135M run split across nodes, with and
without a KV cache, and produce the same greedy text as the unsplit model. This
has been run and [measured](#documents) between processes on one Mac. Still to be
done: the run [across two machines](#across-two-machines), and with it the
numbers for a real network and a pulled cable.

## Quick start

Needs Go 1.27 and [uv](https://docs.astral.sh/uv/). Run everything from the
root of the repository, where the node finds `python/`.

```sh
make sync-python   # PyTorch and the rest of the worker's environment
make demo          # GPT-2 in two halves; the first run downloads the weights
```

Two nodes that find each other, one per terminal. Stop one and watch the other:

```sh
make run-a
make run-b
```

A model whose second half is on another node:

```sh
bin/shardwave node --listen 127.0.0.1:7001 --serve gpt2/6:12
bin/shardwave generate --stages gpt2/0:6@local,gpt2/6:12@127.0.0.1:7001 \
  --prompt "The capital of France is"
```

## Commands

- `shardwave node` joins the mesh and serves the stages in `--serve`, if any.
- `shardwave generate` streams text to stdout and prints timings to stderr.
- `shardwave bench` takes the same `--stages`, measures with and without the KV
  cache, and writes JSON to stdout. `--baseline gpt2/0:12@local` measures a
  second placement and compares the logits with it.

`shardwave <command> -h` lists the flags. A stage is `model/first:end`, a
half-open range of layers. Models: `gpt2` (12 layers), `smollm2` (30), and
`matmul` (test function, any one layer such as `matmul/0:1`; only for `node`).

Without a KV cache (`--no-cache`, and half of `bench`) a split model sends the
whole sequence at once, and a message holds at most 16 MiB. For `smollm2` that is
7281 tokens, less than its context of 8192.

Peers prove who they are when they connect, and nothing after that is protected:
traffic is **neither encrypted nor authenticated**, and whoever sits between two
nodes can read and change it. A node also runs its stages for any peer that can
reach it. Use it on a network you trust.

## Across two machines

Not run yet: this is step 8 of
[Sprint 001](docs/sprints/001-p2p-foundation.md). `MAC` and `PC` stand for the
two LAN addresses.

On the Mac, run `make windows`. Copy `dist/shardwave.exe` and the `python`
directory without its `.venv` into one folder on the PC, such as
`C:\shardwave`. Then, in PowerShell on the PC:

```powershell
# Once, in an administrator window. The network must be set to Private.
New-NetFirewallRule -DisplayName shardwave -Direction Inbound -Action Allow -Protocol TCP -LocalPort 7001 -Profile Private

cd C:\shardwave
.\shardwave.exe node --listen 0.0.0.0:7001 --key .shardwave\pc.key
```

On the Mac. Both sides should log `peer connected` with the other's ID:

```sh
make build
bin/shardwave node --listen 0.0.0.0:7000 --peers PC:7001 --key .shardwave/mac.key
```

Then stop both nodes and split a model. On the PC:

```powershell
winget install astral-sh.uv    # then open a new window
cd C:\shardwave
uv sync --project python
uv run --project python python -c "import torch; print(torch.cuda.get_device_name())"
.\shardwave.exe node --listen 0.0.0.0:7001 --key .shardwave\pc.key --serve gpt2/6:12 --device cuda
```

On the Mac, once the PC logs `listening`:

```sh
bin/shardwave generate --stages gpt2/0:6@local,gpt2/6:12@PC:7001 --prompt "The capital of France is"
bin/shardwave bench --stages gpt2/0:6@local,gpt2/6:12@PC:7001 --baseline gpt2/0:12@local \
  --prompt "The capital of France is" > bench.json
```

## Development

- `make check` — vet, lint, Go tests with `-race`, 90% coverage per package.
- `make check-python` — lint and tests of the worker. Downloads no weights.

Go tests that need the Python environment or downloaded weights skip without
them and say so.

## Shape

- **Go** — the node: identity, discovery, transport, peer table, orchestration.
- **Python + PyTorch** — the execution worker, behind a boundary the Go node
  controls.
- Two machines, two architectures, one LAN: an Apple M4 Mac and a Windows PC
  with an RTX 5070.

## Documents

- [North Star](docs/NORTH_STAR.md) — what we are building, why, the
  architecture, and the roadmap.
- [Architecture Decision Records](docs/adr/) — contested decisions and when to
  revisit them.
- [Experiments](docs/experiments/) — measured results, so far on one Mac over
  loopback:
  - [001](docs/experiments/001-gpt2-cache-and-split.md) — GPT-2: what the KV
    cache saves and what the split costs.
  - [002](docs/experiments/002-losing-a-stage.md) — a stage that dies or hangs in
    mid-generation: how it is noticed, what is lost, what resuming needs.
  - [003](docs/experiments/003-smollm2-split.md) — SmolLM2-135M, the same
    measurements.

## Roadmap at a glance

| Sprint | Outcome |
|---|---|
| 001 | Two Go nodes: authenticated handshake, liveness, graceful shutdown, across the LAN |
| 002 | The Go ↔ Python boundary: a matmul computed on one node continues on the other |
| 003 | GPT-2 split across two machines, layer-wise |
| 004 | KV cache, benchmarks, and what breaks when you pull the cable |
| 005 | Graduate to a modern small model |

## License

[MIT](LICENSE)
