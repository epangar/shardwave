"""Serves a node's requests, one at a time, until it closes the connection."""

import logging
import socket
from collections.abc import Callable, Mapping

from . import protocol
from .protocol import ErrorCode, MsgType, RequestError
from .stages import Stage

log = logging.getLogger(__name__)


def serve(
    conn: socket.socket,
    token: bytes,
    stages: Mapping[str, Stage],
    release: Callable[[bytes], None],
) -> None:
    """Announces the worker and answers requests until the node hangs up."""
    conn.sendall(protocol.frame(MsgType.READY, token))
    while (received := protocol.read_frame(conn)) is not None:
        kind, payload = received
        if kind == MsgType.RELEASE:
            try:
                release(protocol.parse_release(payload))
            except RequestError as e:
                log.warning("ignored a bad Release: %s", e)
        else:
            conn.sendall(answer(kind, payload, stages))


def answer(kind: int, payload: bytearray, stages: Mapping[str, Stage]) -> bytes:
    """Returns the Result or Error frame for one request. It never raises."""
    id = 0
    try:
        if kind != MsgType.EXECUTE:
            raise RequestError(f"worker does not handle message type {kind}")
        id = protocol.request_id(payload)
        req = protocol.parse_execute(payload)
        stage = stages.get(req.stage)
        if stage is None:
            raise RequestError(
                f"stage {req.stage[:100]!r} is not served here", ErrorCode.UNKNOWN_STAGE
            )
        output, nanos = stage(req)
        return protocol.frame(MsgType.RESULT, protocol.result_bytes(id, nanos, output))
    except RequestError as e:
        log.warning("refused request %d: %s", id, e)
        code, message = e.code, str(e)
    except Exception as e:
        log.exception("request %d failed", id)
        code, message = ErrorCode.INTERNAL, f"{type(e).__name__}: {str(e)[:500]}"
    return protocol.frame(MsgType.ERROR, protocol.error_bytes(id, code, message))
