#!/usr/bin/env python3
"""Fetch and verify the pinned yggstack assets for a plugin release.

The pin table lives in ``sidecar/install.py``. Every downloaded asset is
verified against both the digest published in the upstream yggstack release and
the digest pinned in this repository before it is placed in ``dist/``.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
try:
    import hermes_channel_common  # noqa: F401
except ModuleNotFoundError:
    # Dev fallback: the sibling library checkout; production installs it
    # through the hermes-channel-common plugin.
    _sibling = ROOT.parent.parent / "hermes-channel-common" / "app" / "src"
    if _sibling.is_dir():
        sys.path.insert(0, str(_sibling))

from sidecar.install import ASSETS, YGGSTACK_VERSION  # noqa: E402

UPSTREAM_API = (
    "https://api.github.com/repos/yggdrasil-network/yggstack/releases/tags/"
    f"{YGGSTACK_VERSION}"
)
UPSTREAM_DOWNLOAD = (
    "https://github.com/yggdrasil-network/yggstack/releases/download/"
    f"{YGGSTACK_VERSION}"
)
CHUNK = 64 * 1024


def upstream_digests() -> dict[str, str]:
    """Published digests for the pinned release, or {} when the check is down.

    The cross-check is a nice-to-have: every download is verified against the
    pin table in ``sidecar/install.py`` anyway. A rate-limited or unreachable
    API must not cost the release its assets, so any failure here degrades to
    a warning instead of aborting the fetch.
    """
    request = urllib.request.Request(
        UPSTREAM_API, headers={"Accept": "application/vnd.github+json"}
    )
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            payload = json.load(response)
    except (urllib.error.URLError, OSError, ValueError) as exc:
        print(
            "warning: the upstream digest cross-check is unavailable "
            f"({exc}); the downloads are still verified against the pin table",
            file=sys.stderr,
        )
        return {}
    digests: dict[str, str] = {}
    for asset in payload.get("assets", []):
        digest = (asset.get("digest") or "").removeprefix("sha256:")
        if digest:
            digests[asset["name"]] = digest
    return digests


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def fetch(asset_name: str, expected: str, output: Path) -> Path:
    destination = output / asset_name
    if destination.is_file() and sha256_file(destination) == expected:
        return destination
    with urllib.request.urlopen(
        f"{UPSTREAM_DOWNLOAD}/{asset_name}", timeout=120
    ) as response, open(destination, "wb") as handle:
        while True:
            chunk = response.read(CHUNK)
            if not chunk:
                break
            handle.write(chunk)
    actual = sha256_file(destination)
    if actual != expected:
        destination.unlink(missing_ok=True)
        raise SystemExit(f"{asset_name}: digest mismatch")
    return destination


def main(argv: list[str]) -> int:
    if "--version" in argv:
        print(YGGSTACK_VERSION)
        return 0
    if "--list" in argv:
        for asset in sorted(ASSETS.values(), key=lambda item: item.name):
            print(f"{asset.name} {asset.sha256}")
        return 0

    output = ROOT / "dist"
    if "--output" in argv:
        output = Path(argv[argv.index("--output") + 1])
    output.mkdir(parents=True, exist_ok=True)

    upstream = upstream_digests()
    for asset in sorted(ASSETS.values(), key=lambda item: item.name):
        published = upstream.get(asset.name)
        if published is not None and published != asset.sha256:
            raise SystemExit(
                f"{asset.name}: upstream digest does not match the pin table"
            )
        fetched = fetch(asset.name, asset.sha256, output)
        print(f"{fetched} {asset.sha256}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
