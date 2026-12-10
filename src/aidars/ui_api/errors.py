"""Structured actionable error taxonomy and exception mapping for AIDAR Local UI API."""
from __future__ import annotations

import logging
import uuid
from typing import Any, Dict, Literal, Optional

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

ActionableErrorCode = Literal[
    "BLENDER_NOT_FOUND",
    "FFMPEG_NOT_FOUND",
    "NO_WORKERS_ONLINE",
    "INSUFFICIENT_RAM",
    "INVALID_INPUT_FILE",
    "JOB_NOT_FOUND",
    "PAIRING_CODE_INVALID",
    "PAIRING_CODE_EXPIRED",
    "HOST_UNREACHABLE",
    "WORKER_DISCONNECTED",
    "UNAUTHORIZED_SESSION",
    "INTERNAL_ENGINE_ERROR",
]

ActionType = Literal[
    "PICK_EXECUTABLE",
    "OPEN_ADD_DEVICE",
    "ADJUST_SETTINGS",
    "PICK_FILE",
    "RETRY_PAIRING",
    "VIEW_CLUSTER",
    "RESTART_APP",
    "EXPORT_DIAGNOSTICS",
    "NONE",
]


class ErrorAction(BaseModel):
    """UI remediation action attached to an ActionableError."""

    type: ActionType
    label: str
    payload: Dict[str, Any] = Field(default_factory=dict)


class ActionableError(BaseModel):
    """Structured error envelope presented directly to desktop UI users."""

    code: ActionableErrorCode
    title: str
    message: str
    recoverable: bool = True
    action: ErrorAction


class ActionableAPIError(Exception):
    """Exception raised inside UI API handlers to emit a typed ActionableError JSON response."""

    def __init__(self, error: ActionableError, status_code: int = status.HTTP_400_BAD_REQUEST) -> None:
        super().__init__(error.message)
        self.error = error
        self.status_code = int(status_code)


def blender_not_found_error(searched_summary: Optional[str] = None) -> ActionableAPIError:
    msg = "AIDAR couldn't find blender.exe on this PC."
    if searched_summary:
        msg = f"{msg} ({searched_summary})"
    return ActionableAPIError(
        ActionableError(
            code="BLENDER_NOT_FOUND",
            title="Blender not detected",
            message=msg,
            recoverable=True,
            action=ErrorAction(
                type="PICK_EXECUTABLE",
                label="Locate blender.exe",
                payload={"tool": "blender"},
            ),
        ),
        status_code=422,
    )


def ffmpeg_not_found_error(searched_summary: Optional[str] = None) -> ActionableAPIError:
    msg = "AIDAR couldn't find ffmpeg on this PC."
    if searched_summary:
        msg = f"{msg} ({searched_summary})"
    return ActionableAPIError(
        ActionableError(
            code="FFMPEG_NOT_FOUND",
            title="FFmpeg not detected",
            message=msg,
            recoverable=True,
            action=ErrorAction(
                type="PICK_EXECUTABLE",
                label="Locate ffmpeg executable",
                payload={"tool": "ffmpeg"},
            ),
        ),
        status_code=422,
    )


def no_workers_online_error() -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="NO_WORKERS_ONLINE",
            title="No worker devices connected",
            message="Connect or pair at least one worker PC before running a distributed job.",
            recoverable=True,
            action=ErrorAction(
                type="OPEN_ADD_DEVICE",
                label="Add a Device",
                payload={},
            ),
        ),
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    )


def insufficient_ram_error(required_mb: float, available_mb: float) -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="INSUFFICIENT_RAM",
            title="Available memory too low",
            message=(
                f"Estimated workload requirement ({required_mb:.0f} MB) exceeds "
                f"available cluster node memory ({available_mb:.0f} MB). "
                "Try lowering resolution scale, tile size, or batch size."
            ),
            recoverable=True,
            action=ErrorAction(
                type="ADJUST_SETTINGS",
                label="Lower memory settings",
                payload={
                    "required_mb": round(required_mb, 1),
                    "available_mb": round(available_mb, 1),
                    "suggestions": ["resolution_scale", "tile_size", "batch_size"],
                },
            ),
        ),
        status_code=422,
    )


def invalid_input_file_error(detail: str, field: str = "input_path") -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="INVALID_INPUT_FILE",
            title="Invalid input file or path",
            message=detail,
            recoverable=True,
            action=ErrorAction(
                type="PICK_FILE",
                label="Select valid file",
                payload={"field": field},
            ),
        ),
        status_code=status.HTTP_400_BAD_REQUEST,
    )


def job_not_found_error(job_id: str) -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="JOB_NOT_FOUND",
            title="Job not found",
            message=f"Job '{job_id}' does not exist or has expired from memory.",
            recoverable=False,
            action=ErrorAction(type="NONE", label="Dismiss", payload={"job_id": job_id}),
        ),
        status_code=status.HTTP_404_NOT_FOUND,
    )


def host_unreachable_error(host_url: Optional[str] = None) -> ActionableAPIError:
    payload: Dict[str, Any] = {"host_url": host_url} if host_url else {}
    return ActionableAPIError(
        ActionableError(
            code="HOST_UNREACHABLE",
            title="Couldn't reach host PC",
            message="Make sure AIDAR is open on the host PC and double-check the invite or code.",
            recoverable=True,
            action=ErrorAction(
                type="RETRY_PAIRING",
                label="Try Again",
                payload=payload,
            ),
        ),
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    )


def pairing_code_invalid_error(reason: str = "Invalid or already used 6-digit pairing code.") -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="PAIRING_CODE_INVALID",
            title="Invalid pairing code",
            message=reason,
            recoverable=True,
            action=ErrorAction(type="RETRY_PAIRING", label="Generate a new code", payload={}),
        ),
        status_code=status.HTTP_400_BAD_REQUEST,
    )


def pairing_code_expired_error() -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="PAIRING_CODE_EXPIRED",
            title="Pairing code expired",
            message="That 6-digit pairing code has expired. Generate a fresh code on the host PC.",
            recoverable=True,
            action=ErrorAction(type="RETRY_PAIRING", label="Generate new code", payload={}),
        ),
        status_code=status.HTTP_410_GONE,
    )


def worker_disconnected_error(worker_id: str) -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="WORKER_DISCONNECTED",
            title="Worker disconnected",
            message=f"Worker node '{worker_id}' went offline before completing its task.",
            recoverable=True,
            action=ErrorAction(type="VIEW_CLUSTER", label="View cluster status", payload={"worker_id": worker_id}),
        ),
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    )


def unauthorized_session_error() -> ActionableAPIError:
    return ActionableAPIError(
        ActionableError(
            code="UNAUTHORIZED_SESSION",
            title="Desktop session unauthorized",
            message="Missing or invalid desktop session bearer token.",
            recoverable=True,
            action=ErrorAction(type="RESTART_APP", label="Restart AIDAR Desktop", payload={}),
        ),
        status_code=status.HTTP_401_UNAUTHORIZED,
    )


def internal_engine_error(summary: str, exc: Optional[BaseException] = None) -> ActionableAPIError:
    diag_id = f"diag-{uuid.uuid4().hex[:10]}"
    if exc is not None:
        logger.exception("UI API internal engine error [%s]: %s", diag_id, summary, exc_info=exc)
    else:
        logger.error("UI API internal engine error [%s]: %s", diag_id, summary)
    return ActionableAPIError(
        ActionableError(
            code="INTERNAL_ENGINE_ERROR",
            title="Unexpected engine error",
            message="AIDAR hit an unexpected local engine issue. Please export diagnostics if it persists.",
            recoverable=False,
            action=ErrorAction(
                type="EXPORT_DIAGNOSTICS",
                label="Export diagnostics",
                payload={"log_ref": diag_id, "summary": str(summary)[:200]},
            ),
        ),
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
    )


def _is_ui_request(request: Request, ui_prefix: str) -> bool:
    return request.url.path.startswith(ui_prefix)


def register_ui_error_handlers(app: FastAPI, ui_prefix: str = "/api/v1/ui", standalone: bool = True) -> None:
    """Register ActionableError JSON handlers cleanly on the UI FastAPI application."""

    @app.exception_handler(ActionableAPIError)
    async def handle_actionable_api_error(request: Request, exc: ActionableAPIError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.error.model_dump(mode="json"),
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        if not standalone and not _is_ui_request(request, ui_prefix):
            return JSONResponse(status_code=422, content={"detail": exc.errors()})
        errs = exc.errors()
        first_loc = ".".join(str(x) for x in errs[0].get("loc", [])) if errs else "request"
        first_msg = str(errs[0].get("msg", "Invalid field value")) if errs else "Invalid request payload"
        err = ActionableError(
            code="INVALID_INPUT_FILE",
            title="Invalid request parameter",
            message=f"Validation failed for '{first_loc}': {first_msg}",
            recoverable=True,
            action=ErrorAction(type="PICK_FILE", label="Check input fields", payload={"field": first_loc}),
        )
        return JSONResponse(status_code=422, content=err.model_dump(mode="json"))

    @app.exception_handler(HTTPException)
    async def handle_http_exception(request: Request, exc: HTTPException) -> JSONResponse:
        if not standalone and not _is_ui_request(request, ui_prefix):
            return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
        if isinstance(exc.detail, dict) and "code" in exc.detail and "action" in exc.detail:
            return JSONResponse(status_code=exc.status_code, content=exc.detail)
        if exc.status_code == status.HTTP_401_UNAUTHORIZED:
            mapped = unauthorized_session_error()
            return JSONResponse(status_code=mapped.status_code, content=mapped.error.model_dump(mode="json"))
        if exc.status_code == status.HTTP_404_NOT_FOUND:
            mapped = job_not_found_error(str(exc.detail or "resource"))
            return JSONResponse(status_code=exc.status_code, content=mapped.error.model_dump(mode="json"))
        mapped = internal_engine_error(str(exc.detail or f"HTTP {exc.status_code}"))
        return JSONResponse(status_code=exc.status_code, content=mapped.error.model_dump(mode="json"))

    @app.exception_handler(Exception)
    async def handle_unexpected_exception(request: Request, exc: Exception) -> JSONResponse:
        if not standalone and not _is_ui_request(request, ui_prefix):
            raise exc
        mapped = internal_engine_error(f"{type(exc).__name__}", exc=exc)
        return JSONResponse(status_code=mapped.status_code, content=mapped.error.model_dump(mode="json"))
