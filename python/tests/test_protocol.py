import json
import re
import socket
from pathlib import Path

import numpy as np
import pytest
from wire import execute_bytes

from shardwave_worker import protocol
from shardwave_worker.protocol import ErrorCode, MsgType, RequestError

GO = Path(__file__).parents[2] / "internal/protocol"
GOLDEN = GO / "testdata/golden.json"


@pytest.fixture(scope="module")
def golden():
    return {k: bytes.fromhex(v) for k, v in json.loads(GOLDEN.read_text()).items()}


def test_execute_matches_go(golden):
    req = protocol.parse_execute(bytearray(golden["execute"]))
    assert (req.id, req.session, req.use_cache, req.pos) == (7, b"\xab" * 16, True, 3)
    assert req.stage == "gpt2/0:6"
    assert req.input.dtype == np.int64
    assert req.input.tolist() == [[1, -2]]
    assert execute_bytes(req) == golden["execute"]


def test_answers_match_go(golden):
    output = np.array([[1.5], [-2]], np.float32)
    assert protocol.result_bytes(7, 1500, output) == golden["result"]
    assert protocol.error_bytes(7, ErrorCode.CACHE_MISS, "gone") == golden["error"]
    assert protocol.parse_release(bytearray(golden["release"])) == b"\xab" * 16
    assert protocol.frame(MsgType.READY, golden["ready"])[:5].hex() == "000000200a"


def go_constant(file, name):
    source = (GO / file).read_text(encoding="utf-8")
    pattern = rf"^(?:const |\t){name}\b[ \w]*= (\d+)(?: << (\d+))?(?: *//.*)?$"
    m = re.search(pattern, source, re.MULTILINE)
    assert m, f"{name} is not in {file}"
    return int(m[1]) << int(m[2] or 0)


def test_constants_match_go():
    assert go_constant("protocol.go", "MaxPayloadSize") == protocol.MAX_PAYLOAD
    assert go_constant("tensor.go", "maxDims") == protocol.MAX_DIMS
    for code in ErrorCode:
        name = "Code" + code.name.title().replace("_", "")
        assert go_constant("execute.go", name) == code


@pytest.mark.parametrize(
    "a",
    [
        np.array(3.5, np.float32),
        np.zeros((0, 4), np.float32),
        np.arange(6).reshape(1, 2, 3),
        np.frombuffer(b"text", np.uint8),
    ],
)
def test_tensor_round_trip(a):
    got = protocol.parse_tensor(memoryview(protocol.tensor_bytes(a)))
    assert got.dtype == a.dtype
    assert got.shape == a.shape
    assert (got == a).all()


def test_every_truncation_is_refused(golden):
    for size in range(len(golden["execute"])):
        with pytest.raises(RequestError):
            protocol.parse_execute(bytearray(golden["execute"][:size]))


@pytest.mark.parametrize(
    "data",
    [
        b"\x00\x00",  # unknown dtype
        b"\x04\x00",
        b"\x01\x09" + b"\x00\x00\x00\x01" * 9 + b"x",  # nine dimensions
        b"\x01\x01\x00\x00\x00\x02x",  # one byte short
        b"\x01\x01\x00\x00\x00\x01xx",  # one byte over
        b"\x03\x02" + b"\xff" * 8,  # a product that overflows 64 bits
        b"\x01\x02\x00\x00\x00\x00\xff\xff\xff\xff",  # an absurd empty shape
    ],
)
def test_bad_tensors_are_refused(data):
    with pytest.raises(RequestError):
        protocol.parse_tensor(memoryview(data))


def test_read_frame_ends_cleanly_or_reports_truncation():
    for sent, error in [
        (b"", None),
        (b"\x00\x00", ConnectionError),
        (b"\x00\x00\x00\x02\x06", ConnectionError),
        (b"\x00\x00\x00\x02\x06x", ConnectionError),
        (b"\xff\xff\xff\xff\x06", ValueError),
    ]:
        a, b = socket.socketpair()
        with a, b:
            a.sendall(sent)
            a.shutdown(socket.SHUT_WR)
            if error is None:
                assert protocol.read_frame(b) is None
            else:
                with pytest.raises(error):
                    protocol.read_frame(b)


def test_oversized_output_is_refused():
    with pytest.raises(RequestError):
        protocol.frame(MsgType.RESULT, bytes(protocol.MAX_PAYLOAD + 1))
