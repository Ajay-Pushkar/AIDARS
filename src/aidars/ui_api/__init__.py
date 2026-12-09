"""AIDAR Phase 1 Local UI API Contract, Schema Catalog & Desktop Sidecar Bridge."""
from aidars.ui_api.catalog import FieldSchema, SelectOption, WorkloadCatalog, WorkloadSchema
from aidars.ui_api.detector import (
    DetectedToolInfo,
    HostHardwareSummary,
    ToolDetector,
    UIConfigStore,
    validate_executable_path,
)
from aidars.ui_api.errors import ActionableAPIError, ActionableError, ErrorAction
from aidars.ui_api.events import UIEvent, UIEventBus
from aidars.ui_api.pairing import PairingManager, PairingRedeemResult, PairingSession
from aidars.ui_api.router import UIServiceState, create_ui_api_app, create_ui_router

__all__ = [
    "ActionableAPIError",
    "ActionableError",
    "DetectedToolInfo",
    "ErrorAction",
    "FieldSchema",
    "HostHardwareSummary",
    "PairingManager",
    "PairingRedeemResult",
    "PairingSession",
    "SelectOption",
    "ToolDetector",
    "UIConfigStore",
    "UIEvent",
    "UIEventBus",
    "UIServiceState",
    "WorkloadCatalog",
    "WorkloadSchema",
    "create_ui_api_app",
    "create_ui_router",
    "validate_executable_path",
]
