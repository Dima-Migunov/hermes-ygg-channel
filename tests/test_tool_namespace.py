"""Channel tool namespace: prefixed registration, platform scope, wire names."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import gateway_adapter
import files
import tools


class Context:
    def __init__(self) -> None:
        self.tools: list[dict] = []
        self.manifest = SimpleNamespace(name="ygg-channel", version="0.3.1")

    def register_tool(self, **kwargs):
        self.tools.append(kwargs)
        return kwargs


def test_ui_tools_register_with_prefix_and_platform_scope():
    ctx = Context()
    assert tools.register_tools(ctx) is True
    registered = {entry["name"]: entry for entry in ctx.tools}
    assert set(registered) == {
        "ygg_present",
        "ygg_prompt_user",
        "ygg_render_spec",
    }
    for entry in registered.values():
        assert entry["toolset"] == "ygg"
        assert entry["default_platforms"] == ("ygg",)
        assert entry["schema"]["name"] == entry["name"]


def test_serve_files_registers_with_prefix_and_platform_scope(tmp_path):
    root = tmp_path / "files"
    root.mkdir()
    (root / "report.txt").write_text("hello")
    ctx = Context()
    service = SimpleNamespace()
    assert files.register_serve_files(ctx, service, root) is True
    entry = ctx.tools[0]
    assert entry["name"] == "ygg_serve_files"
    assert entry["schema"]["name"] == "ygg_serve_files"
    assert entry["default_platforms"] == ("ygg",)


def test_prefixed_names_normalize_to_wire_names():
    assert gateway_adapter._base_tool_name("ygg_present") == "present"
    assert gateway_adapter._base_tool_name("ygg_prompt_user") == "prompt_user"
    assert gateway_adapter._base_tool_name("ygg_render_spec") == "render_spec"
    assert gateway_adapter._base_tool_name("ygg_serve_files") == "serve_files"
    assert gateway_adapter._base_tool_name("read_file") == "read_file"


def test_history_records_emit_the_wire_name():
    call = SimpleNamespace(
        id="call-1",
        function=SimpleNamespace(name="ygg_present", arguments='{"content": "hi"}'),
    )
    record = gateway_adapter._tool_call_record(call)
    assert record is not None
    assert record["name"] == "present"


def test_guidance_names_prefixed_tools():
    guidance = tools.ui_guidance()
    assert "`ygg_present`" in guidance
    assert "`ygg_prompt_user`" in guidance
    assert "`ygg_render_spec`" in guidance
    for plain in ("`present`", "`prompt_user`", "`render_spec`"):
        assert plain not in guidance


def test_manifest_declares_every_registered_tool():
    manifest = Path("plugin.yaml").read_text()
    for name in ("ygg_present", "ygg_prompt_user", "ygg_render_spec", "ygg_serve_files"):
        assert name in manifest
    assert "pre_tool_call" in manifest
