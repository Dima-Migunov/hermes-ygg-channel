"""Platform identifier and channel tool namespace (Hermes-free).

Every model-facing tool name this plugin registers carries the ``ygg_`` prefix
because Hermes keeps plugin tools in one global namespace; the wire protocol
keeps the unprefixed names. The shared naming rules live in the library.
"""

from __future__ import annotations

from hermes_channel_common.names import (
    OWNED_TOOL_NAMES,
    UI_TOOL_NAMES,
    base_tool_name as _base_tool_name,
    registered_tool_name as _registered_tool_name,
)

PLATFORM_NAME = "ygg"
TOOL_PREFIX = "ygg_"


def registered_tool_name(name: str) -> str:
    """Model-facing name; the wire contract keeps the unprefixed name."""
    return _registered_tool_name(name, TOOL_PREFIX)


def base_tool_name(name: str) -> str:
    """Map a prefixed registration name back to the wire/tool mode name."""
    return _base_tool_name(name, TOOL_PREFIX)


__all__ = [
    "OWNED_TOOL_NAMES",
    "PLATFORM_NAME",
    "TOOL_PREFIX",
    "UI_TOOL_NAMES",
    "base_tool_name",
    "registered_tool_name",
]
