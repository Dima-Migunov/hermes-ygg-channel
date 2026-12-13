"""Hermes-independent Yggdrasil channel transport (public facade).

The implementation lives in ``transport_core`` split by concern: frames,
configuration, authentication/allowlist/quotas, prompt parsing, streaming, and
the listener. This module re-exports every public name, so ``from transport
import X`` and the sidecar's fallback imports keep working unchanged.

Hermes imports live only in ``gateway_adapter.py``.
"""

from __future__ import annotations

import os  # noqa: F401  (the facade keeps ``transport.os`` patchable)

try:
    from .transport_core import *  # noqa: F401,F403
except ImportError:
    from transport_core import *  # noqa: F401,F403
