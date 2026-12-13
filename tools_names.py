"""Platform identifier and channel tool namespace (Hermes-free).

Every model-facing tool name this plugin registers carries the ``ygg_`` prefix
because Hermes keeps plugin tools in one global namespace; the wire protocol
keeps the unprefixed names.
"""

from __future__ import annotations

PLATFORM_NAME = "ygg"
TOOL_PREFIX = "ygg_"
UI_TOOL_NAMES = ("present", "prompt_user", "render_spec")
OWNED_TOOL_NAMES = frozenset((*UI_TOOL_NAMES, "serve_files"))


def registered_tool_name(name: str) -> str:
    """Model-facing name; the wire contract keeps the unprefixed name."""
    return f"{TOOL_PREFIX}{name}" if name in OWNED_TOOL_NAMES else name


def base_tool_name(name: str) -> str:
    """Map a prefixed registration name back to the wire/tool mode name."""
    if isinstance(name, str) and name.startswith(TOOL_PREFIX):
        candidate = name[len(TOOL_PREFIX):]
        if candidate in OWNED_TOOL_NAMES:
            return candidate
    return name
