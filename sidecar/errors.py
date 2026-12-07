"""Sidecar error types shared by provisioning, identity, and supervision."""

from __future__ import annotations


class SidecarError(Exception):
    """The sidecar could not be provisioned or started."""


class SidecarUnavailable(SidecarError):
    """The sidecar is unavailable on this host or cannot be verified."""
