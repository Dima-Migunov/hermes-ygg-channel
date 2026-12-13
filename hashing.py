"""One streamed SHA-256 helper; memory stays bounded at any file size."""

from __future__ import annotations

import hashlib
from pathlib import Path

CHUNK_BYTES = 256 * 1024


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while chunk := handle.read(CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()
