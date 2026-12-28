import os
import signal
import socket
import sys
import threading

import numpy as np
import pytest
from wire import Node, execute_bytes, request, start_worker

from shardwave_worker import protocol
from shardwave_worker.__main__ import TOKEN_VAR, take_token
from shardwave_worker.protocol import ErrorCode, MsgType
from shardwave_worker.server import serve

TOKEN = bytes(range(32))


@pytest.fixture
def released():
    return []


@pytest.fixture
def node(released):
    """A node connected to a worker that serves echo and boom from a thread."""

    def boom(req):
        raise RuntimeError("out of memory")

    stages = {"echo": lambda req: (req.input, 5), "boom": boom}
    ours, theirs = socket.socketpair()
    worker = threading.Thread(target=serve, args=(theirs, TOKEN, stages, released.append))
    worker.start()
    with theirs:
        with ours:
            assert protocol.read_frame(ours) == (MsgType.READY, TOKEN)
            yield Node(ours)
        worker.join(timeout=10)
        assert not worker.is_alive()


def test_requests_are_answered_in_order(node):
    for id in (1, 2, 3):
        node.send(MsgType.EXECUTE, execute_bytes(request("echo", np.array([id]), id=id)))
    for id in (1, 2, 3):
        reply = node.reply()
        assert (reply.id, reply.output.tolist(), reply.nanos) == (id, [id], 5)


def test_bad_requests_get_errors_and_the_worker_goes_on(node):
    x = np.zeros(1, np.uint8)
    good = execute_bytes(request("echo", x, id=9))
    for kind, payload, id, code in [
        (MsgType.EXECUTE, execute_bytes(request("nope", x, id=4)), 4, ErrorCode.UNKNOWN_STAGE),
        (MsgType.EXECUTE, execute_bytes(request("boom", x, id=5)), 5, ErrorCode.INTERNAL),
        (MsgType.EXECUTE, good.replace(b"echo", b"\xff\xfe\xfd\xfc"), 9, ErrorCode.UNKNOWN_STAGE),
        (MsgType.EXECUTE, good[:-1], 9, ErrorCode.INTERNAL),
        (MsgType.EXECUTE, good[:12], 9, ErrorCode.INTERNAL),
        (MsgType.EXECUTE, b"", 0, ErrorCode.INTERNAL),
        (3, b"ping", 0, ErrorCode.INTERNAL),
        (200, b"", 0, ErrorCode.INTERNAL),
    ]:
        node.send(kind, payload)
        reply = node.reply()
        assert (reply.id, reply.code) == (id, code)
        assert reply.message
    assert node.call(request("echo", x, id=6)).id == 6


def test_release_has_no_answer(node, released):
    node.send(MsgType.RELEASE, b"short")
    node.send(MsgType.RELEASE, b"r" * 16)
    assert node.call(request("echo", np.zeros(1, np.uint8), id=8)).id == 8
    assert released == [b"r" * 16]


def test_token_is_removed_from_the_environment(monkeypatch):
    monkeypatch.setenv(TOKEN_VAR, TOKEN.hex())
    assert take_token() == TOKEN
    assert TOKEN_VAR not in os.environ


def test_process_serves_matmul_until_the_socket_closes():
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(30)
        port = listener.getsockname()[1]
        worker = start_worker(
            port, "--model", "matmul", "--layers", "1:2", "--device", "cpu", token=TOKEN.hex()
        )
        try:
            conn, _ = listener.accept()
            with conn:
                assert protocol.read_frame(conn) == (MsgType.READY, TOKEN)
                if sys.platform != "win32":
                    worker.send_signal(signal.SIGINT)
                reply = Node(conn).call(request("matmul/1:2", np.ones((1, 2), np.float32)))
                assert reply.output.tolist() == [[-0.5, 0.0]]
                reply = Node(conn).call(request("matmul/1:2/device", np.zeros(0, np.uint8)))
                assert reply.output.tobytes() == b"cpu"
            out, err = worker.communicate(timeout=30)
        finally:
            worker.kill()
            worker.wait()
    assert worker.returncode == 0
    assert out == ""
    assert "serving matmul/1:2 on cpu in f32" in err
    assert TOKEN.hex() not in err


def test_process_ends_quietly_when_the_node_dies_inside_a_message():
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(30)
        port = listener.getsockname()[1]
        args = ["--model", "matmul", "--layers", "1:2", "--device", "cpu"]
        worker = start_worker(port, *args, token=TOKEN.hex())
        try:
            conn, _ = listener.accept()
            with conn:
                assert protocol.read_frame(conn) == (MsgType.READY, TOKEN)
                conn.sendall(protocol.FRAME.pack(100, MsgType.EXECUTE) + b"cut")
            _, err = worker.communicate(timeout=30)
        finally:
            worker.kill()
            worker.wait()
    assert worker.returncode == 0
    assert "connection lost" in err
    assert "Traceback" not in err


@pytest.mark.parametrize(
    ("args", "token", "message"),
    [
        (["--connect", "10.0.0.1:80"], TOKEN.hex(), "not 127.0.0.1:PORT"),
        (["--model", "matmul", "--layers", "1:2"], "secret", "32 bytes in hex"),
        (["--model", "matmul", "--layers", "2:2"], TOKEN.hex(), "range A:B"),
        (["--model", "gpt5", "--layers", "0:1"], TOKEN.hex(), "unknown model"),
        (["--model", "matmul", "--layers", "1:2", "--dtype", "bf16"], TOKEN.hex(), "only in f32"),
        # Nothing listens on port 1.
        (["--model", "matmul", "--layers", "0:1"], TOKEN.hex(), "ConnectionRefusedError"),
    ],
)
def test_process_fails_with_a_reason(args, token, message):
    worker = start_worker(1, *args, token=token)
    _, err = worker.communicate(timeout=30)
    assert worker.returncode != 0
    assert message in err
    assert "Traceback" not in err
    assert token not in err
