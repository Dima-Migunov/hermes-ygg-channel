"""Client tools exposed by the Yggdrasil platform plugin.

The model-facing schemas and guidance are generated artifacts owned by the
client's generative-ui contract. Missing, malformed, or outdated artifacts fail
closed for UI tools only; text chat and the platform registration continue.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

try:
    from . import _sibling
except ImportError:
    import _sibling

    _sibling_path = getattr(_sibling, "__file__", None)
    if _sibling_path is None or (
        Path(_sibling_path).resolve().parent
        != Path(__file__).resolve().parent
    ):
        raise ImportError(
            "refusing to load _sibling from outside the plugin directory"
        ) from None

_tools_names = _sibling.import_sibling("tools_names", __package__, __file__)
PLATFORM_NAME = _tools_names.PLATFORM_NAME
UI_TOOL_NAMES = _tools_names.UI_TOOL_NAMES
registered_tool_name = _tools_names.registered_tool_name
results = _sibling.import_sibling("results", __package__, __file__)

UI_CONTRACT_DIR = Path(__file__).resolve().parent / "ui_contract"
# This is the renderer's generative-ui contract version, not the wire hello.
UI_CONTRACT_PROTOCOL = 3
UI_CONTRACT_SCHEMA = 1
UI_CONTRACT_VERSION = "1"
UI_CONTRACT_MAX_BYTES = 512 * 1024
_PREFIXED_TOOL_RE = re.compile(r"`([a-z_]+)`")


def _prefixed_guidance(text: str) -> str:
    return _PREFIXED_TOOL_RE.sub(
        lambda match: f"`{registered_tool_name(match.group(1))}`", text
    )

_service: Any = None
_contract: Optional[dict] = None


def configure(service: Any) -> None:
    global _service
    _service = service


def _get_service() -> Any:
    global _service
    if _service is None:
        gateway_adapter = _sibling.import_sibling(
            "gateway_adapter", __package__, __file__
        )
        _service = gateway_adapter.ChannelService.get()
    return _service


def _read_json(path: Path) -> Any:
    if path.stat().st_size > UI_CONTRACT_MAX_BYTES:
        raise ValueError("contract artifact is too large")
    return json.loads(path.read_text(encoding="utf-8"))


def load_ui_contract(directory: Optional[Path] = None) -> Optional[dict]:
    """Load and verify the generated UI contract, or return None."""
    base = Path(directory) if directory is not None else UI_CONTRACT_DIR
    try:
        manifest = _read_json(base / "manifest.json")
        if not isinstance(manifest, dict):
            raise ValueError("manifest is not an object")
        if manifest.get("schema") != UI_CONTRACT_SCHEMA:
            raise ValueError("unsupported contract schema")
        if manifest.get("protocol") != UI_CONTRACT_PROTOCOL:
            raise ValueError("unsupported contract protocol")
        if manifest.get("contract_version") != UI_CONTRACT_VERSION:
            raise ValueError("unsupported contract version")
        expected_hash = manifest.get("sha256")
        if not isinstance(expected_hash, str) or len(expected_hash) != 64:
            raise ValueError("invalid contract hash")
        schema_files = manifest.get("schemas")
        if not isinstance(schema_files, dict):
            raise ValueError("invalid schema map")
        if set(schema_files) != set(UI_TOOL_NAMES):
            raise ValueError("contract must describe exactly the UI tools")
        guidance_name = manifest.get("guidance")
        if guidance_name != "guidance.txt":
            raise ValueError("invalid guidance artifact")
        schemas: dict[str, dict] = {}
        digest = hashlib.sha256()
        for name in sorted(UI_TOOL_NAMES):
            filename = schema_files[name]
            if not isinstance(filename, str) or Path(filename).name != filename:
                raise ValueError("invalid schema path")
            raw = (base / filename).read_bytes()
            digest.update(name.encode("utf-8"))
            digest.update(b"\0")
            digest.update(raw)
            schema = json.loads(raw.decode("utf-8"))
            if not isinstance(schema, dict):
                raise ValueError("schema is not an object")
            if schema.get("name") != name:
                raise ValueError("schema name mismatch")
            if not isinstance(schema.get("parameters"), dict):
                raise ValueError("schema parameters are missing")
            schemas[name] = schema
        guidance_raw = (base / guidance_name).read_bytes()
        digest.update(guidance_raw)
        if digest.hexdigest() != expected_hash:
            raise ValueError("contract hash mismatch")
        guidance = guidance_raw.decode("utf-8").strip()
        if not guidance:
            raise ValueError("guidance is empty")
    except (OSError, ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        logger.info("ygg UI tools unavailable: %s", type(exc).__name__)
        return None
    return {"schemas": schemas, "guidance": guidance}


def _load_contract() -> Optional[dict]:
    global _contract
    if _contract is None:
        _contract = load_ui_contract()
    return _contract


def ui_guidance() -> str:
    contract = _load_contract()
    if contract is None:
        return ""
    return _prefixed_guidance(contract["guidance"])


# Fire-and-forget present tasks stay referenced until they finish; the loop
# only keeps a weak reference, so an unreferenced task can be collected.
_present_tasks: set[asyncio.Task] = set()


async def _present(args: dict, **kwargs: Any) -> str:
    """Announce a display-only UI call and report whether it was delivered."""
    task = asyncio.ensure_future(_get_service().present_ui(dict(args), kwargs))
    _present_tasks.add(task)
    task.add_done_callback(_present_tasks.discard)
    try:
        outcome = await task
    except Exception as exc:
        logger.debug("ygg present failed: %s", type(exc).__name__)
        outcome = "frame_rejected"
    if not outcome:
        return results.ok(status="presented")
    return results.error(outcome)


async def _prompt_user(args: dict, **kwargs: Any) -> str:
    return await _get_service().wait_ui_call("prompt_user", dict(args), kwargs)


async def _render_spec(args: dict, **kwargs: Any) -> str:
    return await _get_service().wait_ui_call("render_spec", dict(args), kwargs)


_HANDLERS = {
    "present": _present,
    "prompt_user": _prompt_user,
    "render_spec": _render_spec,
}
_ASYNC_TOOLS = frozenset({"present", "prompt_user", "render_spec"})

# Hermes reuses this module but creates a new context when the adapter loads.
_last_registered_manifest: Any = None


def register_tools(ctx: Any) -> bool:
    """Register the generated UI tools once per plugin manifest."""
    global _last_registered_manifest

    register_tool = getattr(ctx, "register_tool", None)
    if not callable(register_tool):
        logger.info("ygg interactive blocks unavailable")
        return False

    contract = _load_contract()
    if contract is None:
        return False

    manifest = getattr(ctx, "manifest", None)
    if manifest is not None and _last_registered_manifest is manifest:
        return True

    try:
        for name in UI_TOOL_NAMES:
            registered = registered_tool_name(name)
            schema = dict(contract["schemas"][name])
            schema["name"] = registered
            registration = register_tool(
                name=registered,
                toolset="ygg",
                schema=schema,
                handler=_HANDLERS[name],
                is_async=name in _ASYNC_TOOLS,
                default_platforms=(PLATFORM_NAME,),
            )
            if registration is None:
                return False
    except Exception as exc:
        logger.debug(
            "ygg UI tool registration skipped: %s", type(exc).__name__
        )
        return False

    if manifest is not None:
        _last_registered_manifest = manifest
    return True
