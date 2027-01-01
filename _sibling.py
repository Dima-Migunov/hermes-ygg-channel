"""Load plugin sibling modules without masking the original import error."""

from __future__ import annotations

import importlib
import importlib.util
import sys
from pathlib import Path
from types import ModuleType


def _plugin_root(caller_file: str) -> Path:
    directory = Path(caller_file).resolve().parent
    root = directory
    current = directory
    while (current / "__init__.py").is_file():
        root = current
        parent = current.parent
        if parent == current or not (parent / "__init__.py").is_file():
            break
        current = parent
    return root


def _within(root: Path, module_file: object) -> bool:
    if not isinstance(module_file, str) or not module_file:
        return False
    try:
        resolved = Path(module_file).resolve()
        return resolved.is_relative_to(root)
    except (OSError, RuntimeError, ValueError):
        return False


def _package_ready(package: str | None) -> bool:
    if not package:
        return False
    module = sys.modules.get(package)
    return module is not None and hasattr(module, "__path__")


def _load_file(name: str, path: Path, root: Path) -> ModuleType:
    if path.name == "__init__.py":
        spec = importlib.util.spec_from_file_location(
            name, path, submodule_search_locations=[str(path.parent)]
        )
    else:
        spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load sibling {name} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    if not _within(root, getattr(module, "__file__", None)):
        sys.modules.pop(name, None)
        raise ImportError(
            f"refusing to load {name} from outside the plugin directory"
        )
    return module


def import_sibling(name: str, package: str | None, caller_file: str) -> ModuleType:
    """Import a plugin sibling from the same directory or plugin root.

    Package-relative loading leaves ImportError untouched. Standalone loading
    resolves the sibling file inside the plugin directory, reuses a same-root
    loaded module, and refuses foreign same-named modules or files.
    """
    caller = Path(caller_file).resolve()
    directory = caller.parent
    root = _plugin_root(caller_file)
    if _package_ready(package):
        assert package is not None
        if directory == root:
            return importlib.import_module(f".{name}", package)
        if "." in package:
            root_package = package.rsplit(".", 1)[0]
            if _package_ready(root_package):
                return importlib.import_module(f".{name}", root_package)
    existing = sys.modules.get(name)
    if existing is not None:
        if not _within(root, getattr(existing, "__file__", None)):
            raise ImportError(
                f"refusing to load {name} from outside the plugin directory"
            )
        return existing
    candidates = (
        directory / f"{name}.py",
        directory / name / "__init__.py",
        root / f"{name}.py",
        root / name / "__init__.py",
    )
    for candidate in candidates:
        if candidate.is_file():
            return _load_file(name, candidate, root)
    raise ModuleNotFoundError(f"No module named {name!r}", name=name)
