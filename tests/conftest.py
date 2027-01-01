"""Shared pytest fixtures for the Yggdrasil channel plugin test suite."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

ENV_NAMES = (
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
)


@pytest.fixture(autouse=True)
def _secure_umask():
    previous = os.umask(0o077)
    try:
        yield
    finally:
        os.umask(previous)


@pytest.fixture(autouse=True)
def _isolated_state_layout(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("HERMES_YGG_BIN", raising=False)
    monkeypatch.delenv("HERMES_YGG_FILES_DIR", raising=False)
    yield


@pytest.fixture
def clean_env(monkeypatch):
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.fixture
def state_dir(tmp_path, monkeypatch):
    path = tmp_path / "state"
    path.mkdir(mode=0o700)
    monkeypatch.setenv("HERMES_YGG_STATE_DIR", str(path))
    return path


@pytest.fixture
def client_key() -> Ed25519PrivateKey:
    return Ed25519PrivateKey.generate()


@pytest.fixture
def other_key() -> Ed25519PrivateKey:
    return Ed25519PrivateKey.generate()


@pytest.fixture
def make_key():
    return Ed25519PrivateKey.generate
