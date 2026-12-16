"""Release workflow and pinned-asset helper tests."""

from __future__ import annotations

import importlib.util
import io
import json
import subprocess
import sys
import urllib.error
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


def _load_helper():
    spec = importlib.util.spec_from_file_location("fetch_yggstack", HELPER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False


def test_cross_check_failure_does_not_cost_the_release_its_assets(
    monkeypatch, capsys
):
    helper = _load_helper()
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GH_TOKEN", raising=False)

    def rate_limited(*_args, **_kwargs):
        raise urllib.error.HTTPError(
            helper.UPSTREAM_API, 403, "rate limit exceeded", None, None
        )

    monkeypatch.setattr(helper.urllib.request, "urlopen", rate_limited)

    # The pin table still verifies every download, so the cross-check may fail.
    assert helper.upstream_digests() == {}
    assert "cross-check is unavailable" in capsys.readouterr().err


def test_cross_check_sends_the_workflow_token(monkeypatch):
    helper = _load_helper()
    payload = {
        "assets": [
            {"name": "yggstack-linux-amd64-static", "digest": "sha256:" + "a" * 64}
        ]
    }
    seen = {}

    def fake_urlopen(request, timeout=0):
        seen["auth"] = request.get_header("Authorization")
        return _Response(json.dumps(payload).encode())

    monkeypatch.setattr(helper.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setenv("GITHUB_TOKEN", "ghs_test")

    assert helper.upstream_digests() == {"yggstack-linux-amd64-static": "a" * 64}
    assert seen["auth"] == "Bearer ghs_test"


def test_cross_check_omits_the_header_without_a_token(monkeypatch):
    helper = _load_helper()
    seen = {}

    def fake_urlopen(request, timeout=0):
        seen["auth"] = request.get_header("Authorization")
        return _Response(b'{"assets": []}')

    monkeypatch.setattr(helper.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GH_TOKEN", raising=False)

    assert helper.upstream_digests() == {}
    assert seen["auth"] is None


def test_workflows_check_out_the_shared_channel_library():
    expected = {"release.yml": 2, "test.yml": 1}
    for name, count in expected.items():
        workflow = (ROOT / ".github" / "workflows" / name).read_text(
            encoding="utf-8"
        )
        assert workflow.count("hermes-channel-common.git") == count
        assert workflow.count("../../hermes-channel-common/app") == count


def test_release_workflow_passes_the_token_to_the_fetch_step():
    release = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    )
    steps = release["jobs"]["yggstack-assets"]["steps"]
    fetch = next(
        step
        for step in steps
        if step.get("name") == "Fetch and verify pinned yggstack assets"
    )

    # Unauthenticated api.github.com calls are limited per IP and the release
    # runners share theirs; the step must use the workflow token.
    assert fetch["env"]["GITHUB_TOKEN"] == "${{ secrets.GITHUB_TOKEN }}"
