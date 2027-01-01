"""Sibling-import diagnostics and foreign-module refusal tests."""

from __future__ import annotations

import importlib
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def _run_python(script: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    return subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(
    "relative",
    [
        "gateway_adapter.py",
        "files.py",
        "tools.py",
        "transport.py",
        "sidecar/config.py",
        "sidecar/install.py",
        "transport_core/config.py",
        "transport_core/frames.py",
    ],
)
def test_missing_shared_dependency_reports_the_real_name_standalone(
    relative: str,
) -> None:
    module = Path(relative).stem
    path = ROOT / relative
    script = (
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('standalone_{module}', "
        f"{str(path)!r})\n"
        "module = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(module)\n"
    )

    result = _run_python(script)

    assert result.returncode != 0
    assert "hermes_channel_common" in result.stderr
    for name in (
        "gateway_adapter",
        "files",
        "tools",
        "transport",
        "sidecar",
        "config",
        "install",
        "frames",
    ):
        assert f"No module named '{name}'" not in result.stderr


def test_missing_shared_dependency_reports_the_real_name_in_package_mode() -> None:
    script = (
        "import importlib.util, sys\n"
        "package_name = '_ygg_missing_dependency_pkg'\n"
        f"spec = importlib.util.spec_from_file_location(package_name, "
        f"{str(ROOT / '__init__.py')!r}, submodule_search_locations=[{str(ROOT)!r}])\n"
        "package = importlib.util.module_from_spec(spec)\n"
        "sys.modules[package_name] = package\n"
        "spec.loader.exec_module(package)\n"
        "package.register(None)\n"
    )

    result = _run_python(script)

    assert result.returncode != 0
    assert "hermes_channel_common" in result.stderr
    assert "No module named 'gateway_adapter'" not in result.stderr
    assert "No module named 'transport'" not in result.stderr


def test_foreign_sibling_module_is_refused(monkeypatch, tmp_path):
    foreign_file = tmp_path / "tools_names.py"
    foreign_file.write_text("PLATFORM_NAME = 'foreign'\n", encoding="utf-8")
    spec = importlib.util.spec_from_file_location("tools_names", foreign_file)
    assert spec is not None and spec.loader is not None
    foreign = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(foreign)
    monkeypatch.setitem(sys.modules, "tools_names", foreign)
    frames_spec = importlib.util.spec_from_file_location(
        "_ygg_frames_foreign_test", ROOT / "transport_core" / "frames.py"
    )
    assert frames_spec is not None and frames_spec.loader is not None
    frames = importlib.util.module_from_spec(frames_spec)

    with pytest.raises(ImportError, match="refusing to load tools_names"):
        frames_spec.loader.exec_module(frames)


def test_foreign_sidecar_transport_is_refused(monkeypatch, tmp_path):
    foreign_file = tmp_path / "transport.py"
    foreign_file.write_text("SHADOW = True\n", encoding="utf-8")
    spec = importlib.util.spec_from_file_location("transport", foreign_file)
    assert spec is not None and spec.loader is not None
    foreign = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(foreign)
    monkeypatch.setitem(sys.modules, "transport", foreign)
    sidecar_spec = importlib.util.spec_from_file_location(
        "_ygg_sidecar_config_foreign_test",
        ROOT / "sidecar" / "config.py",
    )
    assert sidecar_spec is not None and sidecar_spec.loader is not None
    module = importlib.util.module_from_spec(sidecar_spec)

    with pytest.raises(ImportError, match="refusing to load transport"):
        sidecar_spec.loader.exec_module(module)


def test_package_relative_import_uses_the_plugin_sibling():
    package_name = "_ygg_sibling_package_test"
    spec = importlib.util.spec_from_file_location(
        package_name,
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert spec is not None and spec.loader is not None
    package = importlib.util.module_from_spec(spec)
    sys.modules[package_name] = package
    try:
        spec.loader.exec_module(package)
        submodule = importlib.import_module(f"{package_name}.gateway_adapter")
        assert Path(submodule.__file__).resolve().parent == ROOT

        calls: list[object] = []
        submodule.register = calls.append
        package.register("ctx")
        assert calls == ["ctx"]
    finally:
        for name in list(sys.modules):
            if name == package_name or name.startswith(f"{package_name}."):
                sys.modules.pop(name, None)


def test_standalone_loading_uses_plugin_siblings(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "_ygg_gateway_adapter_standalone_ok", ROOT / "gateway_adapter.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert Path(module.transport.__file__).resolve().parent == ROOT
    assert Path(module.files.__file__).resolve().parent == ROOT
    assert Path(module.results.__file__).resolve().parent == ROOT
    assert Path(module._tools_names.__file__).resolve().parent == ROOT


def test_missing_sibling_reports_its_name():
    spec = importlib.util.spec_from_file_location(
        "_ygg_sibling_helper_test", ROOT / "_sibling.py"
    )
    assert spec is not None and spec.loader is not None
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)

    with pytest.raises(ModuleNotFoundError) as exc:
        helper.import_sibling(
            "missing_sibling_xyz", "", str(ROOT / "gateway_adapter.py")
        )

    assert exc.value.name == "missing_sibling_xyz"
