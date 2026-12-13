"""Compact ``{"ok": ...}`` tool-result JSON, so every call site agrees."""

from __future__ import annotations

import json
from typing import Any

_SEPARATORS = (",", ":")


def ok(**fields: Any) -> str:
    return json.dumps({"ok": True, **fields}, separators=_SEPARATORS)


def error(code: str) -> str:
    return json.dumps({"ok": False, "error": code}, separators=_SEPARATORS)


def failure(code: str) -> dict:
    """The same shape as :func:`error` for payloads that are not JSON strings."""
    return {"ok": False, "error": code}
