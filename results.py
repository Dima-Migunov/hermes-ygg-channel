"""Compact tool-result JSON; the shared implementation lives in the library."""

from __future__ import annotations

from hermes_channel_common.results import error, failure, ok

__all__ = ["error", "failure", "ok"]
