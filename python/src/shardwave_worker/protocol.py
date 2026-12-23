"""The wire format of internal/protocol: the subset a worker reads and writes."""

import math
import socket
import struct
from dataclasses import dataclass
from enum import IntEnum

import numpy as np

MAX_PAYLOAD = 16 << 20
MAX_DIMS = 8
FLAG_USE_CACHE = 1

FRAME = struct.Struct(">IB")
EXECUTE = struct.Struct(">Q16sBIH")
RESULT = struct.Struct(">QQ")
ERROR = struct.Struct(">QB")

DTYPES = {1: np.dtype("u1"), 2: np.dtype("<i8"), 3: np.dtype("<f4")}
DTYPE_CODES = {dtype: code for code, dtype in DTYPES.items()}


class MsgType(IntEnum):
    """Frame types a worker handles."""

    EXECUTE = 6
    RESULT = 7
    ERROR = 8
    RELEASE = 9
    READY = 10


class ErrorCode(IntEnum):
    """Classifies an Error so that the node can react to it."""

    INTERNAL = 1
    UNKNOWN_STAGE = 2
    CACHE_MISS = 3


class RequestError(Exception):
    """A request the worker refuses. The connection stays usable."""

    def __init__(self, message: str, code: ErrorCode = ErrorCode.INTERNAL):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Execute:
    """One forward pass over a stage."""

    id: int
    session: bytes
    use_cache: bool
    pos: int
    stage: str
    input: np.ndarray


def read_frame(conn: socket.socket) -> tuple[int, bytearray] | None:
    """Reads one frame, or returns None if the stream ended between frames."""
    header = _read_exact(conn, FRAME.size)
    if not header:
        return None
    length, kind = FRAME.unpack(header)
    if length > MAX_PAYLOAD:
        # The stream cannot be resynchronised without reading all of it.
        raise ValueError(f"frame header announces {length} bytes")
    payload = _read_exact(conn, length)
    if len(payload) < length:
        raise ConnectionError("connection closed inside a frame")
    return kind, payload


def _read_exact(conn: socket.socket, size: int) -> bytearray:
    """Reads size bytes, or returns nothing if the stream ended before the first one."""
    buf = bytearray(size)
    view = memoryview(buf)
    got = 0
    while got < size:
        n = conn.recv_into(view[got:])
        if n == 0:
            if got == 0:
                return bytearray()
            raise ConnectionError("connection closed inside a frame")
        got += n
    return buf


def frame(kind: MsgType, payload: bytes) -> bytes:
    """Returns the frame that carries payload."""
    if len(payload) > MAX_PAYLOAD:
        raise RequestError(f"{kind.name} of {len(payload)} bytes exceeds the frame limit")
    return FRAME.pack(len(payload), kind) + payload


def request_id(payload: bytearray) -> int:
    """Returns the ID of an Execute that may be malformed, or 0 if it has none."""
    return int.from_bytes(payload[:8]) if len(payload) >= 8 else 0


def parse_execute(payload: bytearray) -> Execute:
    """Decodes an Execute payload."""
    if len(payload) < EXECUTE.size:
        raise RequestError("Execute header is truncated")
    id, session, flags, pos, stage_len = EXECUTE.unpack_from(payload)
    end = EXECUTE.size + stage_len
    if len(payload) < end:
        raise RequestError("Execute stage name is truncated")
    # An undecodable name is an unknown stage, not a malformed message.
    stage = payload[EXECUTE.size : end].decode(errors="replace")
    use_cache = bool(flags & FLAG_USE_CACHE)
    return Execute(id, session, use_cache, pos, stage, parse_tensor(memoryview(payload)[end:]))


def parse_tensor(b: memoryview) -> np.ndarray:
    """Decodes a tensor that fills all of b into an array that owns its memory."""
    if len(b) < 2:
        raise RequestError("tensor header is truncated")
    code, ndim = b[0], b[1]
    dtype = DTYPES.get(code)
    if dtype is None:
        raise RequestError(f"unknown tensor dtype {code}")
    if ndim > MAX_DIMS or len(b) < 2 + 4 * ndim:
        raise RequestError("tensor shape is truncated or too long")
    shape = struct.unpack_from(f">{ndim}I", b, 2)
    data = b[2 + 4 * ndim :]
    want = math.prod(shape) * dtype.itemsize
    if max(shape, default=0) > MAX_PAYLOAD or len(data) != want:
        raise RequestError(f"tensor of shape {list(shape)} has {len(data)} bytes, want {want}")
    # Copied because the data is not aligned inside the frame.
    return np.frombuffer(data, dtype).reshape(shape).copy()


def tensor_bytes(a: np.ndarray) -> bytes:
    """Encodes an array as [u8 dtype][u8 ndim][u32 dim]*ndim[data]."""
    return struct.pack(f">BB{a.ndim}I", DTYPE_CODES[a.dtype], a.ndim, *a.shape) + a.tobytes()


def result_bytes(id: int, compute_nanos: int, output: np.ndarray) -> bytes:
    """Encodes a Result payload."""
    return RESULT.pack(id, compute_nanos) + tensor_bytes(output)


def error_bytes(id: int, code: ErrorCode, message: str) -> bytes:
    """Encodes an Error payload."""
    return ERROR.pack(id, code) + message.encode(errors="replace")


def parse_release(payload: bytearray) -> bytes:
    """Decodes a Release payload into its session."""
    if len(payload) != 16:
        raise RequestError(f"Release is {len(payload)} bytes, want 16")
    return bytes(payload)
