"""Manifest, packaging, and post-install documentation checks."""

from __future__ import annotations

import tomllib
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "plugin.yaml"
PLUGIN_NAME = "ygg-channel"
PLATFORM_NAME = "ygg"


def manifest() -> dict:
    return yaml.safe_load(MANIFEST.read_text(encoding="utf-8"))


def declared_env_names() -> list[str]:
    return [entry["name"] for entry in manifest().get("optional_env") or []]


def test_manifest_declares_required_fields():
    data = manifest()

    assert data["name"] == PLUGIN_NAME
    assert data["kind"] == "platform"
    assert data["label"]
    assert data["version"]
    assert data["description"]
    assert data["author"]
    assert "platform" in data["tags"]


def test_manifest_declares_every_setting():
    names = declared_env_names()

    for name in (
        "HERMES_YGG_PORT",
        "HERMES_YGG_LOCAL_PORT",
        "HERMES_YGG_PEERS",
        "HERMES_YGG_ALLOWLIST",
        "HERMES_YGG_BIN",
        "HERMES_YGG_STATE_DIR",
        "HERMES_YGG_MAX_CONNECTIONS",
        "HERMES_YGG_MAX_PROMPTS_PER_CLIENT",
        "HERMES_YGG_MAX_PROMPTS_PER_MINUTE",
        "HERMES_YGG_MAX_RESPONSE_BYTES",
        "HERMES_YGG_TURN_TIMEOUT",
    ):
        assert name in names
        assert len([item for item in names if item == name]) == 1


def test_every_declared_variable_is_read_by_the_plugin():
    source = "".join(
        path.read_text(encoding="utf-8")
        for path in (ROOT / "transport.py", *sorted((ROOT / "transport_core").glob("*.py")))
    )

    for name in declared_env_names():
        assert name in source, f"{name} is declared but never read"


def test_every_declared_variable_is_documented():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")

    for name in declared_env_names():
        assert name in readme, f"{name} is declared but undocumented"


def test_pyproject_declares_runtime_and_test_dependencies():
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    assert "build-system" not in data
    dependencies = [dep.replace(" ", "") for dep in data["project"]["dependencies"]]
    assert any(dep.startswith("cryptography") for dep in dependencies)
    test_extra = [dep.replace(" ", "") for dep in data["project"]["optional-dependencies"]["test"]]
    assert any(dep.startswith("pytest") for dep in test_extra)
    assert any(dep.startswith("pytest-asyncio") for dep in test_extra)


def test_pyproject_declares_floating_common_dependency():
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies = [dep.replace(" ", "") for dep in data["project"]["dependencies"]]

    assert "hermes-channel-common>=0.5" in dependencies
    assert not any("git+" in dep or dep.startswith("hermes-channel-common@") for dep in dependencies)
    assert data["tool"]["uv"]["sources"]["hermes-channel-common"] == {
        "git": "https://github.com/Dima-Migunov/hermes-channel-common.git"
    }


def test_manifest_does_not_require_the_shared_plugin():
    data = manifest()

    assert "requires_plugins" not in data
    assert "hermes-channel-common" not in MANIFEST.read_text(encoding="utf-8")


def test_post_install_guide_has_no_agent_restart_instruction():
    text = (ROOT / "after-install.md").read_text(encoding="utf-8")

    assert "gateway_lifecycle_block" in text
    assert "operator" in text.lower() or "host" in text.lower()
    assert "hermes gateway restart" not in text
    for line in text.splitlines():
        stripped = line.strip()
        assert not stripped.startswith("hermes gateway"), stripped


def test_readme_documents_the_single_plugin_install_and_update_flow():
    text = (ROOT / "README.md").read_text(encoding="utf-8")

    assert "hermes plugins install Dima-Migunov/hermes-ygg-channel" in text
    assert "hermes plugins install ygg-channel" not in text
    assert "hermes plugins enable ygg-channel" in text
    assert "hermes config set gateway.platforms.ygg.enabled true" in text
    assert "hermes plugins update ygg-channel" in text
    assert "hermes-channel-common>=0.5" in text
    assert "[tool.uv.sources]" in text
    assert "no separate shared plugin" in text
    assert "no `rev`, `tag`, or `branch`" in text
    assert "requires_plugins" not in text
    assert "hermes-channel-common --ref" not in text
    assert "hermes plugins install Dima-Migunov/hermes-channel-common" not in text


def test_after_install_documents_the_single_plugin_dependency_flow():
    text = (ROOT / "after-install.md").read_text(encoding="utf-8")

    assert "hermes config set gateway.platforms.ygg.enabled true" in text
    assert "hermes-channel-common>=0.5" in text
    assert "[tool.uv.sources]" in text
    assert "no separate shared plugin" in text
    assert "no `rev`, `tag`, or `branch`" in text
    assert "requires_plugins" not in text
    assert "hermes-channel-common --ref" not in text
    assert "hermes plugins install Dima-Migunov/hermes-channel-common" not in text
