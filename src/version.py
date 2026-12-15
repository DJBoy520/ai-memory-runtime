"""Single source of truth for the AMR release version."""
from __future__ import annotations

import os
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
_FALLBACK = "0.0.0"


def get_version() -> str:
    override = os.environ.get("AMR_VERSION")
    if override and override.strip():
        return override.strip()
    try:
        value = (_ROOT / "VERSION").read_text(encoding="utf-8").strip()
        return value or _FALLBACK
    except OSError:
        return _FALLBACK
