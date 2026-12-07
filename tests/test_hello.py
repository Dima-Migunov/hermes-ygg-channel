"""Challenge and signed-hello verification tests."""

from __future__ import annotations

import asyncio

import pytest

import transport
from helpers import hello_frame, public_key_hex


def allowlist_for(path, *keys: str) -> transport.Allowlist:
    return transport.Allowlist(path=path, env_reader=lambda: " ".join(keys))


def parse(frame: dict, nonce: str, allowlist: transport.Allowlist) -> str:
    return transport.parse_hello(
        transport.encode_frame(frame), nonce, allowlist
    )


def test_signed_hello_is_accepted(tmp_path, client_key):
    nonce = "ab" * 32
    key = public_key_hex(client_key)

    accepted = parse(
        hello_frame(client_key, nonce), nonce, allowlist_for(tmp_path / "a.json", key)
    )

    assert accepted == key


def test_forged_signature_is_refused(tmp_path, client_key, other_key):
    nonce = "cd" * 32
    frame = hello_frame(other_key, nonce)
    frame["pubkey"] = public_key_hex(client_key)

    with pytest.raises(transport.HelloError) as excinfo:
        parse(frame, nonce, allowlist_for(tmp_path / "a.json", frame["pubkey"]))

    assert excinfo.value.message == transport.ERR_UNAUTHORIZED


def test_nonce_mismatch_is_refused(tmp_path, client_key):
    frame = hello_frame(client_key, "11" * 32)

    with pytest.raises(transport.HelloError) as excinfo:
        parse(
            frame,
            "22" * 32,
            allowlist_for(tmp_path / "a.json", public_key_hex(client_key)),
        )

    assert excinfo.value.message == transport.ERR_UNAUTHORIZED


def test_replayed_hello_from_an_earlier_challenge_is_refused(tmp_path, client_key):
    key = public_key_hex(client_key)
    allowlist = allowlist_for(tmp_path / "a.json", key)
    first_nonce = "33" * 32
    replayed = hello_frame(client_key, first_nonce)
    parse(replayed, first_nonce, allowlist)

    with pytest.raises(transport.HelloError) as excinfo:
        parse(replayed, "44" * 32, allowlist)

    assert excinfo.value.message == transport.ERR_UNAUTHORIZED


def test_protocol_two_is_unsupported(tmp_path, client_key):
    nonce = "55" * 32
    frame = hello_frame(client_key, nonce)
    frame["protocol"] = 2

    with pytest.raises(transport.HelloError) as excinfo:
        parse(
            frame,
            nonce,
            allowlist_for(tmp_path / "a.json", public_key_hex(client_key)),
        )

    assert excinfo.value.message == transport.ERR_PROTOCOL_UNSUPPORTED


def test_unauthorized_key_is_refused(tmp_path, client_key):
    nonce = "66" * 32

    with pytest.raises(transport.HelloError) as excinfo:
        parse(hello_frame(client_key, nonce), nonce, allowlist_for(tmp_path / "a.json"))

    assert excinfo.value.message == transport.ERR_UNAUTHORIZED


@pytest.mark.parametrize(
    "frame",
    [
        {"type": "hello", "protocol": 1, "pubkey": "ab" * 32, "nonce": "cd" * 32},
        {"type": "hello", "protocol": 1, "pubkey": "zz" * 32, "nonce": "cd" * 32, "sig": "ef" * 64},
        {"type": "hello", "protocol": 1, "pubkey": "ab" * 31, "nonce": "cd" * 32, "sig": "ef" * 64},
        {"type": "hello", "protocol": 1, "pubkey": 1, "nonce": "cd" * 32, "sig": "ef" * 64},
        {"type": "hello", "pubkey": "ab" * 32, "nonce": "cd" * 32, "sig": "ef" * 64},
        {"type": "prompt", "text": "hi"},
        {"type": "hello"},
    ],
)
def test_malformed_hello_is_invalid_prompt(tmp_path, frame):
    nonce = "cd" * 32
    frame = dict(frame)
    if frame.get("nonce") == "cd" * 32:
        frame["nonce"] = nonce

    with pytest.raises(transport.HelloError) as excinfo:
        parse(frame, nonce, allowlist_for(tmp_path / "a.json"))

    assert excinfo.value.message == transport.ERR_INVALID_PROMPT


def test_non_json_hello_is_invalid_prompt(tmp_path):
    with pytest.raises(transport.HelloError) as excinfo:
        transport.parse_hello(
            b"not a frame", "ab" * 32, allowlist_for(tmp_path / "a.json")
        )

    assert excinfo.value.message == transport.ERR_INVALID_PROMPT


def test_nonce_is_unique_per_connection():
    nonces = {transport.new_nonce() for _ in range(20)}
    assert len(nonces) == 20
    assert all(len(nonce) == 64 for nonce in nonces)


def test_uppercase_allowlist_entry_authorizes_lowercase_client(tmp_path, client_key):
    key = public_key_hex(client_key)
    nonce = "77" * 32

    accepted = parse(
        hello_frame(client_key, nonce), nonce, allowlist_for(tmp_path / "a.json", key.upper())
    )

    assert accepted == key


def test_allowlist_add_normalizes(tmp_path, client_key):
    allowlist = transport.Allowlist(tmp_path / "allowlist.json", env_reader=lambda: "")
    key = public_key_hex(client_key).upper()

    normalized = asyncio.run(allowlist.add(key))

    assert normalized == key.lower()
    assert allowlist.check(key)
