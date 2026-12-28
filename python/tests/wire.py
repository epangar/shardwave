"""The node's side of the protocol, for tests."""

import os
import socket
import struct
import subprocess
import sys
from typing import NamedTuple

import numpy as np

from shardwave_worker import protocol
from shardwave_worker.protocol import ErrorCode, Execute, MsgType

SESSION = b"s" * 16


def request(stage, value, *, session=SESSION, pos=None, id=1):
    """Returns an Execute that uses the cache if pos is given."""
    return Execute(id, session, pos is not None, pos or 0, stage, np.asarray(value))


def execute_bytes(req):
    stage = req.stage.encode()
    header = protocol.EXECUTE.pack(req.id, req.session, req.use_cache, req.pos, len(stage))
    return header + stage + protocol.tensor_bytes(req.input)


def start_worker(port, *args, token, **env):
    return subprocess.Popen(
        [sys.executable, "-m", "shardwave_worker", "--connect", f"127.0.0.1:{port}", *args],
        env=os.environ | {"SHARDWAVE_WORKER_TOKEN": token} | env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


class Reply(NamedTuple):
    id: int
    output: np.ndarray | None = None
    nanos: int = 0
    code: ErrorCode | None = None
    message: str = ""


def parse_reply(kind, payload):
    if kind == MsgType.RESULT:
        id, nanos = struct.unpack_from(">QQ", payload)
        return Reply(id, protocol.parse_tensor(memoryview(payload)[16:]), nanos)
    assert kind == MsgType.ERROR
    id, code = struct.unpack_from(">QB", payload)
    return Reply(id, code=ErrorCode(code), message=payload[9:].decode())


class Node:
    """A connection to a worker."""

    def __init__(self, conn: socket.socket):
        self.conn = conn

    def send(self, kind, payload):
        self.conn.sendall(protocol.FRAME.pack(len(payload), kind) + payload)

    def reply(self):
        return parse_reply(*protocol.read_frame(self.conn))

    def call(self, req):
        self.send(MsgType.EXECUTE, execute_bytes(req))
        return self.reply()
