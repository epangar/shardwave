"""The unmodified worker on the models of tiny_hub, which the Go tests rely on."""

import socket
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path

import numpy as np
import pytest
from tiny_hub import FIRST_SYLLABLE, LAYERS
from wire import Node, request, start_worker

from shardwave_worker import protocol
from shardwave_worker.load import MODELS
from shardwave_worker.protocol import MsgType

TOKEN = bytes(range(32))
PROMPT = "The capital of France is"
TOKENS = 1000


@pytest.fixture(scope="module")
def hub(tmp_path_factory):
    root = tmp_path_factory.mktemp("hub")
    subprocess.run([sys.executable, Path(__file__).with_name("tiny_hub.py"), root], check=True)
    return root


def stop(worker):
    """Waits for a worker whose connection is closed; pytest shows its log if the test failed."""
    try:
        print(worker.communicate(timeout=30)[1])
    finally:
        worker.kill()
        worker.wait()


@pytest.fixture(params=MODELS)
def stages(request, hub):
    """Two workers that each serve half of a model, by stage name."""
    env = {"HF_HUB_CACHE": str(hub), "HF_HUB_OFFLINE": "1"}
    halves = [f"0:{LAYERS // 2}", f"{LAYERS // 2}:{LAYERS}"]
    nodes = {}
    with ExitStack() as cleanup:
        listeners = []
        for layers in halves:
            listener = cleanup.enter_context(socket.create_server(("127.0.0.1", 0)))
            listener.settimeout(30)
            listeners.append(listener)
            args = ["--model", request.param, "--layers", layers, "--device", "cpu"]
            worker = start_worker(listener.getsockname()[1], *args, token=TOKEN.hex(), **env)
            cleanup.callback(stop, worker)
        for layers, listener in zip(halves, listeners, strict=True):
            conn = cleanup.enter_context(listener.accept()[0])
            conn.settimeout(30)
            assert protocol.read_frame(conn) == (MsgType.READY, TOKEN)
            nodes[f"{request.param}/{layers}"] = Node(conn)
        yield nodes


def generate(stages, ids, count, session):
    """Returns the greedy continuation of ids."""
    out, new, pos = [], ids, 0
    for _ in range(count):
        x = np.array([new])
        for name, node in stages.items():
            reply = node.call(request(name, x, session=session, pos=pos))
            assert reply.code is None, reply.message
            x = reply.output
        pos += len(new)
        new = [int(x[0].argmax())]
        out += new
    return out


def test_greedy_text_varies_and_can_be_resumed(stages):
    first, node = next(iter(stages.items()))

    def text_stage(name, value):
        reply = node.call(request(f"{first}/{name}", value))
        assert reply.code is None, reply.message
        return reply.output

    def encode(text):
        return text_stage("encode", np.frombuffer(text, np.uint8))[0].tolist()

    prompt = encode(PROMPT.encode())
    tokens = generate(stages, prompt, TOKENS, b"a" * 16)
    assert text_stage("eos", np.zeros(0, np.uint8)).tolist() == [0]
    assert min(tokens) >= FIRST_SYLLABLE
    windows = {tuple(tokens[i : i + 4]) for i in range(TOKENS - 3)}
    assert len(windows) > 0.95 * TOKENS

    # The text identifies the tokens, so a wrong token cannot go unnoticed.
    assert encode(text_stage("decode", np.array([tokens])).tobytes()) == tokens

    for done in (1, 10, 250, 500, 990):
        rest = generate(stages, prompt + tokens[:done], 10, bytes([done % 256]) * 16)
        assert rest == tokens[done : done + 10]
