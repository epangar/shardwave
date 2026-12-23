"""Both models on small random weights. Nothing is downloaded."""

import json
import re
from pathlib import Path

import numpy as np
import pytest
import torch
from safetensors.torch import save_file
from tokenizers import Tokenizer
from tokenizers.models import WordLevel
from tokenizers.pre_tokenizers import Whitespace
from wire import request

from shardwave_worker import gpt2, llama
from shardwave_worker.load import load, load_files
from shardwave_worker.protocol import ErrorCode, RequestError
from shardwave_worker.stages import MAX_SESSIONS, LayerStage, Matmul

CPU = torch.device("cpu")
LAYERS = 4
SPLIT = 2
PROMPT = np.array([[3, 1, 4, 1, 5, 9, 2, 6]])

CONFIGS = {
    gpt2.Model: {
        "vocab_size": 32,
        "n_positions": 16,
        "n_embd": 24,
        "n_layer": LAYERS,
        "n_head": 3,
        "layer_norm_epsilon": 1e-5,
        "eos_token_id": 31,
    },
    llama.Model: {
        "vocab_size": 32,
        "max_position_embeddings": 16,
        "hidden_size": 24,
        "num_hidden_layers": LAYERS,
        "num_attention_heads": 6,
        "num_key_value_heads": 2,
        "intermediate_size": 40,
        "rms_norm_eps": 1e-5,
        "rope_theta": 10000,
        "eos_token_id": 31,
    },
}


@pytest.fixture(scope="module", params=CONFIGS, ids=["gpt2", "llama"])
def arch(request):
    return request.param


@pytest.fixture(scope="module")
def full(arch):
    torch.manual_seed(0)
    model = arch(arch.Config.from_json(CONFIGS[arch]), 0, LAYERS)
    return model.eval().requires_grad_(False)


def part(full, first, last, **kwargs):
    """Returns a stage that holds the matching slice of the full model's weights."""
    model = type(full)(full.cfg, first, last)
    weights = full.state_dict()
    model.load_state_dict({name: weights[name] for name in model.state_dict()})
    return LayerStage(model.eval().requires_grad_(False), CPU, **kwargs)


def run(stages, tokens, **kwargs):
    x = tokens
    for stage in stages:
        x, nanos = stage(request("", x, **kwargs))
        assert nanos > 0
    return x


def test_two_stages_equal_one(full):
    halves = [part(full, 0, SPLIT), part(full, SPLIT, LAYERS)]
    assert halves[0](request("", PROMPT))[0].shape == (1, 8, 24)
    want = run([part(full, 0, LAYERS)], PROMPT)
    assert want.shape == (1, 32)
    np.testing.assert_array_equal(run(halves, PROMPT), want)


@pytest.mark.parametrize("steps", [[8], [5, 1, 1, 1], [3, 4, 1], [1] * 8])
def test_cached_equals_uncached(full, steps):
    stages = [part(full, 0, SPLIT), part(full, SPLIT, LAYERS)]
    pos = 0
    for n in steps:
        got = run(stages, PROMPT[:, pos : pos + n], pos=pos)
        pos += n
        want = run(stages, PROMPT[:, :pos])
        np.testing.assert_allclose(got, want, rtol=1e-5, atol=1e-5)


def test_order_of_tokens_matters(full):
    stage = part(full, 0, LAYERS)
    swapped = PROMPT[:, [1, 0, *range(2, 8)]]
    assert np.abs(run([stage], PROMPT) - run([stage], swapped)).max() > 1e-4


def test_cache_position_must_match(full):
    stage = part(full, 0, LAYERS)
    stage(request("", PROMPT, pos=0))
    for session, pos in [(b"s" * 16, 7), (b"s" * 16, 9), (b"t" * 16, 8)]:
        with pytest.raises(RequestError) as e:
            stage(request("", PROMPT[:, :1], session=session, pos=pos))
        assert e.value.code == ErrorCode.CACHE_MISS
    # The refusals left the session usable, and position 0 starts it over.
    stage(request("", PROMPT[:, :1], pos=8))
    stage(request("", PROMPT[:, :2], pos=0))
    stage(request("", PROMPT[:, :1], pos=2))


def test_failed_pass_keeps_the_session(full):
    stage = part(full, 0, LAYERS)
    stage(request("", PROMPT, pos=0))
    hook = stage.model.register_forward_hook(lambda *_: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        stage(request("", PROMPT[:, :1], pos=8))
    hook.remove()
    stage(request("", PROMPT[:, :1], pos=8))


def test_release_and_uncached_requests_keep_nothing(full):
    stage = part(full, 0, LAYERS)
    stage(request("", PROMPT))
    assert not stage.sessions
    stage(request("", PROMPT, pos=0))
    stage.release(b"unknown session!")
    assert len(stage.sessions) == 1
    stage.release(b"s" * 16)
    with pytest.raises(RequestError) as e:
        stage(request("", PROMPT[:, :1], pos=8))
    assert e.value.code == ErrorCode.CACHE_MISS


def test_nodes_admit_no_more_sessions_than_a_worker_keeps():
    serve = Path(__file__).parents[2] / "internal" / "node" / "serve.go"
    limit = re.search(r"maxSessions\s*= (\d+)", serve.read_text())
    assert limit and int(limit[1]) == MAX_SESSIONS


def test_least_recently_used_session_is_evicted(full):
    stage = part(full, 0, LAYERS, max_sessions=2)
    a, b, c = (bytes([i]) * 16 for i in range(3))
    stage(request("", PROMPT[:, :1], session=a, pos=0))
    stage(request("", PROMPT[:, :1], session=b, pos=0))
    stage(request("", PROMPT[:, :1], session=a, pos=1))
    stage(request("", PROMPT[:, :1], session=c, pos=0))
    assert set(stage.sessions) == {a, c}
    with pytest.raises(RequestError) as e:
        stage(request("", PROMPT[:, :1], session=b, pos=1))
    assert e.value.code == ErrorCode.CACHE_MISS


@pytest.mark.parametrize(
    ("value", "pos"),
    [
        ([[32]], None),  # outside the vocabulary
        ([[-1]], None),
        ([[1] * 17], None),  # longer than the context
        ([[1] * 9], 8),
        ([[]], None),
        ([1], None),
        ([[1], [2]], None),
        ([[1.0]], None),
    ],
)
def test_bad_tokens_are_refused(full, value, pos):
    stage = part(full, 0, LAYERS)
    stage(request("", PROMPT, pos=0))
    dtype = np.float32 if value == [[1.0]] else np.int64
    with pytest.raises(RequestError) as e:
        stage(request("", np.array(value, dtype), pos=pos))
    assert e.value.code == ErrorCode.INTERNAL


def test_bad_activations_are_refused(full):
    stage = part(full, SPLIT, LAYERS)
    for value in [PROMPT, np.zeros((1, 2, 23), np.float32), np.zeros((2, 2, 24), np.float32)]:
        with pytest.raises(RequestError):
            stage(request("", value))


def test_position_needs_a_cache(full):
    req = request("", PROMPT)
    with pytest.raises(RequestError):
        part(full, 0, LAYERS)(type(req)(1, req.session, False, 1, "", PROMPT))


@pytest.fixture
def repo(full, tmp_path):
    """Writes the full model as its published repository would."""
    arch = type(full)
    save_file(
        {
            arch.prefix + name: (t.T if name.endswith(arch.transposed) else t).contiguous().clone()
            for name, t in full.state_dict().items()
        },
        tmp_path / "model.safetensors",
    )
    (tmp_path / "config.json").write_text(json.dumps(CONFIGS[arch]))
    words = {f"w{i}": i for i in range(31)} | {"[end]": 31}
    tokenizer = Tokenizer(WordLevel(words, unk_token="[end]"))
    tokenizer.pre_tokenizer = Whitespace()
    tokenizer.save(str(tmp_path / "tokenizer.json"))
    return lambda file: tmp_path / file


def test_loaded_stages_equal_the_saved_model(full, repo):
    arch = type(full)
    first, _ = load_files("m", arch, repo, 0, SPLIT, CPU)
    second, _ = load_files("m", arch, repo, SPLIT, LAYERS, CPU)
    assert set(first) == {f"m/0:2{s}" for s in ("", "/device", "/encode", "/decode", "/eos")}
    assert set(second) == {"m/2:4", "m/2:4/device"}
    got = run([first["m/0:2"], second["m/2:4"]], PROMPT)
    np.testing.assert_array_equal(got, run([part(full, 0, LAYERS)], PROMPT))


def test_stage_holds_only_its_layers(full, repo):
    stages, _ = load_files("m", type(full), repo, 1, 2, CPU)
    names = list(stages["m/1:2"].model.state_dict())
    assert names
    assert all(".1." in name for name in names)


def test_layers_must_exist(full, repo):
    for first, last in [(0, LAYERS + 1), (2, 2), (-1, 2)]:
        with pytest.raises(ValueError, match="layers"):
            load_files("m", type(full), repo, first, last, CPU)


def test_text_stages(full, repo):
    stages, _ = load_files("m", type(full), repo, 0, 1, CPU)

    def text(s):
        return np.frombuffer(s, np.uint8)

    ids, _ = stages["m/0:1/encode"](request("", text(b"w3 w1 w4")))
    assert ids.dtype == np.int64
    assert ids.tolist() == [[3, 1, 4]]
    assert stages["m/0:1/encode"](request("", text(b"")))[0].shape == (1, 0)
    assert stages["m/0:1/decode"](request("", ids))[0].tobytes() == b"w3 w1 w4"
    assert stages["m/0:1/eos"](request("", text(b"")))[0].tolist() == [31]
    for name, value in [("encode", text(b"\xff")), ("encode", ids), ("decode", ids + 31)]:
        with pytest.raises(RequestError):
            stages[f"m/0:1/{name}"](request("", value))


def test_matmul_matches_its_definition():
    x = np.array([[1, -2, 3], [0, 5, -7]], np.float32)
    for layer in (0, 1, 9):
        w = [[((r * 3 + c + layer) % 7 - 3) / 4 for c in range(3)] for r in range(3)]
        got, _ = Matmul(layer, CPU)(request("", x))
        np.testing.assert_array_equal(got, (x.astype(np.float64) @ w).astype(np.float32))


def test_matmul_refuses_bad_input():
    for shape in [(2,), (1, 0), (1, 1025)]:
        with pytest.raises(RequestError):
            Matmul(0, CPU)(request("", np.zeros(shape, np.float32)))


def test_load_refuses_unknown_work():
    for name, first, last in [("matmul", 0, 2), ("gpt5", 0, 1)]:
        with pytest.raises(ValueError, match=r"exactly one|unknown model"):
            load(name, first, last, CPU)
