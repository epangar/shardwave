# ADR-0003 — Go relays activations; no control/data-plane split yet

- **Status:** Accepted
- **Date:** 2026-11-08

## Context

Pipeline-parallel inference moves activation tensors between stages. The Go
node orchestrates; Python executes. Three ways to connect them:

1. **Go relays.** The Go node spawns its Python worker; they share the
   `protocol` framing over a local socket. Activations flow
   `Python A → Go A → network → Go B → Python B`.
2. **Control/data split.** Go negotiates only; Python workers open direct
   connections to each other for tensors. Go never sees an activation. This is
   what production systems converge on.
3. **gRPC between Go and Python.** Typed and streaming, but adds protobuf
   tooling and hides the framing we are learning to write.

## Decision

**Option 1.** Go relays activations through Sprint 004.

- `executor.Executor` is the port:
  `Execute(ctx, stage StageID, input Tensor) (Tensor, error)`.
- Adapter #0 is a Go mock (matmul) so the node is testable without Python.
- Adapter #1 spawns a Python subprocess and talks to it over **loopback TCP
  (`127.0.0.1:port`)** using the same `protocol` framing as node-to-node.
  Loopback TCP rather than Unix sockets because the Windows node runs natively
  and CPython's Unix-socket support on Windows is unreliable; the cost on
  loopback is not measurable.
- The Python worker has no networking beyond that loopback socket. It
  receives a tensor, runs `forward()` over its layers, returns a tensor.
- Tensor payload: small header (dtype, shape, stage id) followed by raw bytes,
  safetensors-style. **Never pickle** — Python-only and unsafe at Horizon B.
- The Windows node runs natively (`GOOS=windows`), not under WSL2, whose
  virtual NAT breaks inbound LAN connections and mDNS.

### Amendment, 2026-12-23

What was built differs from this text in four ways, the last two from its
consequences. The decision stands.

- The port is `Execute(ctx, Request) (Response, error)` plus
  `Release(ctx, Session) error`. The KV cache made a stage stateful, so a
  request also carries a session and a position, and a session has to be freed.
  The response adds the compute time, which the relay-overhead measurement needs.
- The path is not `Go A → network → Go B` from stage to stage. The coordinator
  calls each stage and gets its output back (hub and spoke), so an activation
  between two remote stages crosses the network twice. With two stages and the
  first one on the coordinator, which is the test bed, the activation itself
  crosses once and the logits come back (since 2026-12-28 only the token, at
  temperature 0).
- A copy costs more than "two extra" suggests. Between two nodes, one tensor is
  written to 7 tensor-sized buffers per one-way hop, workers not counted
  (allocations over 10 calls with 4 MiB tensors). Framing copies its payload,
  and a message is framed twice: once by the node, once by the transport. Rule
  this out before blaming the relay for a high overhead with large activations.
- Per token, a stage costs one loopback round trip, not two, plus a network
  round trip if it is remote. Turning the tokens into text adds one round trip
  to the first stage, which `bench` counts as overhead too.

### First number, 2026-12-23

[Experiment 001](../experiments/001-gpt2-cache-and-split.md), GPT-2 with the KV
cache, two nodes on **one Mac over loopback**: overhead is 7.4–9.2% of the time
per token over 256 tokens. One worker without a split is already at about 4%, and
the hop between nodes adds about 2.4 points. That is under the 15% line, but the
same machine under load gave 13.7–14.6%, so it neither fires the trigger nor
retires it. The run over a LAN decides.

That run needs care: `bench` counts network time as overhead, and option 2 would
not remove it. Subtract the time on the wire before comparing with the line. The
logits were 98% of the bytes between the nodes in that run, so sampling on the
last stage is a cheaper first step than a data plane. Since 2026-12-28 it is done
for temperature 0: 8 bytes come back instead of 201028.

## Reasons

- Consistent with "Go is the brain": the orchestrator sees every byte and can
  instrument, log, retry, and measure in one place.
- **One wire protocol.** The Sprint 001 frame is reused for local IPC. Nothing
  learned twice.
- Python stays dumb and portable.
- The cost is real and that is the point: Sprint 004 measures relay overhead as
  a fraction of per-token latency. The control/data split then becomes an ADR
  justified by a number, not by reading about it.

## Consequences

- Two extra memory copies per activation hop (Python → Go, Go → Python).
- Per-token latency includes two loopback round trips per stage.
- Option 2 would mean Python bypassing the transport port entirely; deferring
  it keeps the whole system behind the two ports during the learning phase.

## Revisit when

- Sprint 004 shows relay overhead is a significant fraction of per-token
  latency (a plausible line is >15%). The first number is above; the one from a
  LAN is missing.
- A Python worker needs to talk to more than one peer directly.
- Activation sizes make the double copy a memory problem rather than a latency
  one.
