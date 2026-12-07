"""Managed ``yggstack`` sidecar provisioning and supervision."""

from __future__ import annotations

from .errors import SidecarError, SidecarUnavailable
from .install import (
    ASSETS,
    RELEASE_BASE,
    YGGSTACK_VERSION,
    asset_for,
    ensure_binary,
    sha256_file,
)
from .manager import SidecarManager

__all__ = [
    "ASSETS",
    "RELEASE_BASE",
    "YGGSTACK_VERSION",
    "SidecarError",
    "SidecarManager",
    "SidecarUnavailable",
    "asset_for",
    "ensure_binary",
    "sha256_file",
]
