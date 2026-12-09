"""AIDAR Desktop Sidecar Entrypoint (`python -m aidars.ui_api.sidecar`)."""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import socket
import sys
from typing import Optional, Sequence

import uvicorn

from aidars.ui_api.router import UI_SESSION_TOKEN_ENV, UIServiceState, create_ui_api_app

_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


def _configure_stderr_logging(level_name: str = "INFO") -> None:
    """Route all application and Uvicorn logs strictly to stderr so stdout carries only JSON handshake."""
    level = getattr(logging, level_name.upper(), logging.INFO)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uv_logger = logging.getLogger(name)
        uv_logger.handlers.clear()
        uv_logger.addHandler(handler)
        uv_logger.propagate = False
        uv_logger.setLevel(level)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m aidars.ui_api.sidecar",
        description="Run the AIDAR Local UI API sidecar bridge for Tauri desktop / dev clients.",
    )
    parser.add_argument(
        "--ui-port",
        type=int,
        default=0,
        help="TCP port to bind (default: 0 for OS-assigned ephemeral port).",
    )
    parser.add_argument(
        "--ui-mode",
        choices=("desktop", "dev"),
        default="desktop",
        help="Execution mode ('desktop' enforces loopback + AIDAR_UI_SESSION_TOKEN).",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Bind address (default: 127.0.0.1; non-loopback is rejected in desktop mode).",
    )
    parser.add_argument(
        "--with-local-worker",
        action="store_true",
        default=False,
        help="Optionally start and register a local DistributedWorker inside the sidecar process.",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("AIDAR_LOG_LEVEL", "WARNING"),
        help="Logging level emitted to stderr (default: WARNING).",
    )
    return parser


def _bind_loopback_socket(host: str, port: int) -> tuple[socket.socket, int]:
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, int(port)))
    sock.listen(2048)
    sock.setblocking(False)
    actual_port = int(sock.getsockname()[1])
    return sock, actual_port


async def _serve_sidecar(args: argparse.Namespace, session_token: Optional[str]) -> int:
    sock, actual_port = _bind_loopback_socket(args.host, args.ui_port)
    state = UIServiceState(
        ui_mode=args.ui_mode,
        session_token=session_token,
        coordinator_port=actual_port,
    )
    app = create_ui_api_app(state=state, ui_mode=args.ui_mode, session_token=session_token, start_background_tasks=True)

    config = uvicorn.Config(
        app=app,
        host=args.host,
        port=actual_port,
        log_config=None,
        access_log=False,
        lifespan="on",
    )
    server = uvicorn.Server(config)

    def _request_exit() -> None:
        server.should_exit = True

    state.set_shutdown_callback(_request_exit)

    def _on_signal(signum: int, frame: object) -> None:
        server.should_exit = True

    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None
    try:
        signal.signal(signal.SIGINT, _on_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _on_signal)
    except Exception:
        pass

    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    local_worker_started = False
    try:
        while not server.started and not serve_task.done():
            await asyncio.sleep(0.02)

        if serve_task.done():
            exc = serve_task.exception()
            if exc is not None:
                raise exc
            return 1

        if args.with_local_worker:
            from aidars.distributed.cli import detect_local_capabilities
            from aidars.distributed.worker import DistributedWorker

            caps, tags = detect_local_capabilities()
            bootstrap = state.pairing._worker_bootstrap_secret
            local_worker = DistributedWorker(
                coordinator_url=f"http://{args.host}:{actual_port}",
                host=args.host,
                port=0,
                cas_adapter=state.cas,
                capabilities=caps,
                tags=tags,
                bootstrap_secret=bootstrap,
            )
            state.local_worker = local_worker
            await local_worker.start()
            local_worker_started = True

        handshake = {
            "ready": True,
            "host": args.host,
            "port": actual_port,
            "mode": args.ui_mode,
            "openapi_url": f"http://{args.host}:{actual_port}/openapi.json",
            "ws_url": f"ws://{args.host}:{actual_port}/api/v1/ui/events",
        }
        sys.stdout.write(json.dumps(handshake) + "\n")
        sys.stdout.flush()

        await serve_task
        return 0
    finally:
        if local_worker_started and state.local_worker is not None:
            try:
                await state.local_worker.stop()
            except Exception:
                pass
        try:
            sock.close()
        except Exception:
            pass
        try:
            signal.signal(signal.SIGINT, prev_int)
            if hasattr(signal, "SIGTERM") and prev_term is not None:
                signal.signal(signal.SIGTERM, prev_term)
        except Exception:
            pass


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    _configure_stderr_logging(args.log_level)

    host_norm = str(args.host).strip().lower()
    if args.ui_mode == "desktop" and host_norm not in _LOOPBACK_HOSTS:
        print(
            f"ERROR: --ui-mode desktop strictly requires a loopback --host (127.0.0.1/localhost/::1), got {args.host!r}",
            file=sys.stderr,
        )
        return 2

    raw_token = os.environ.get(UI_SESSION_TOKEN_ENV, "").strip()
    session_token: Optional[str] = raw_token or None
    if args.ui_mode == "desktop" and not session_token:
        print(
            f"ERROR: --ui-mode desktop requires non-empty {UI_SESSION_TOKEN_ENV} environment variable.",
            file=sys.stderr,
        )
        return 2

    try:
        return asyncio.run(_serve_sidecar(args, session_token))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
