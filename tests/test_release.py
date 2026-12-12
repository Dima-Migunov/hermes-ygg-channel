"""Release workflow and pinned-asset helper tests."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import yaml

from sidecar.install import ASSETS

ROOT = Path(__file__).resolve().parent.parent
HELPER = ROOT / "scripts" / "fetch_yggstack.py"


def test_helper_lists_the_pin_table():
    result = subprocess.run(
        [sys.executable, str(HELPER), "--list"],
        capture_output=True,
        text=True,
        check=True,
    )

    listed = dict(
        line.split() for line in result.stdout.splitlines() if line.strip()
    )
    expected = {asset.name: asset.sha256 for asset in ASSETS.values()}
    assert listed == expected


def test_helper_prints_the_pinned_version():
    result = subprocess.run(
        [sys.executable, str(HELPER), "--version"],
        capture_output=True,
        text=True,
        check=True,
    )

    assert result.stdout.strip() == "1.0.7"


def test_workflows_parse_and_wire_the_helper():
    release = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    )
    tests = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "test.yml").read_text(encoding="utf-8")
    )

    assert release["jobs"]
    assert tests["jobs"]
    release_text = (ROOT / ".github" / "workflows" / "release.yml").read_text()
    assert "scripts/release.py" in release_text
    assert "scripts/fetch_yggstack.py" in release_text
    assert "gh release upload" in release_text
    assert "yggstack-*" not in release_text
    test_text = (ROOT / ".github" / "workflows" / "test.yml").read_text()
    assert "python3 -m pytest -q" in test_text
    assert "python3 -m compileall -q ." in test_text
