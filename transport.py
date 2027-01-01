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
    from . import _sibling
except ImportError:
    import _sibling

    _sibling_path = getattr(_sibling, "__file__", None)
    if _sibling_path is None or os.path.dirname(
        os.path.abspath(_sibling_path)
    ) != os.path.dirname(os.path.abspath(__file__)):
        raise ImportError(
            "refusing to load _sibling from outside the plugin directory"
        ) from None

_transport_core = _sibling.import_sibling(
    "transport_core", __package__, __file__
)
for _name in dir(_transport_core):
    if not _name.startswith("_"):
        globals()[_name] = getattr(_transport_core, _name)
del _name
