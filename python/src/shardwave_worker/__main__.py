"""Entry point: python -m shardwave_worker."""

import argparse
import logging
import os
import signal
import socket
import sys

TOKEN_VAR = "SHARDWAVE_WORKER_TOKEN"

log = logging.getLogger("shardwave_worker")


def address(s: str) -> tuple[str, int]:
    """Parses 127.0.0.1:PORT. The worker never talks to another host."""
    host, _, port = s.rpartition(":")
    if host != "127.0.0.1" or not port.isdecimal() or not 0 < int(port) < 1 << 16:
        raise argparse.ArgumentTypeError(f"{s!r} is not 127.0.0.1:PORT")
    return host, int(port)


def layer_range(s: str) -> tuple[int, int]:
    """Parses the half-open range A:B."""
    first, _, last = s.partition(":")
    if not (first.isdecimal() and last.isdecimal() and int(first) < int(last)):
        raise argparse.ArgumentTypeError(f"{s!r} is not a range A:B with A < B")
    return int(first), int(last)


def take_token() -> bytes:
    """Reads the token and removes it from the environment, so nothing inherits it."""
    try:
        token = bytes.fromhex(os.environ.pop(TOKEN_VAR, ""))
    except ValueError:
        token = b""
    if len(token) != 32:
        sys.exit(f"{TOKEN_VAR} must hold 32 bytes in hex")
    return token


def main() -> int:
    """Loads the stage, connects to the node and serves it."""
    # Ctrl-C reaches the whole process group; the node decides when to stop.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    parser = argparse.ArgumentParser(prog="shardwave_worker")
    parser.add_argument("--connect", type=address, required=True, metavar="127.0.0.1:PORT")
    parser.add_argument("--model", required=True)
    parser.add_argument("--layers", type=layer_range, required=True, metavar="A:B")
    parser.add_argument("--device", choices=["auto", "cpu", "mps", "cuda"], default="auto")
    parser.add_argument("--dtype", choices=["f32", "bf16"], default="f32")
    args = parser.parse_args()
    token = take_token()
    logging.basicConfig(level=logging.INFO, format="worker: %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    # Imported here because PyTorch takes a second to load, and SIGINT and bad
    # arguments should not have to wait for it.
    from .load import DTYPES, load, pick_device
    from .server import serve

    first, last = args.layers
    try:
        device = pick_device(args.device)
        stages, release = load(args.model, first, last, device, DTYPES[args.dtype])
        log.info("serving %s/%d:%d on %s in %s", args.model, first, last, device, args.dtype)
        with socket.create_connection(args.connect) as conn:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            try:
                serve(conn, token, stages, release)
            except ConnectionError as e:
                # The node went away inside an exchange, which is how it stops a busy worker.
                log.info("connection lost: %s", e)
    except Exception as e:
        log.error("%s: %s", type(e).__name__, e)
        return 1
    return 0


if __name__ == "__main__":
    status = main()
    logging.shutdown()
    # Tearing down PyTorch takes seconds on a busy machine, longer than the node
    # waits before it kills the worker, and there is nothing left to save.
    os._exit(status)
