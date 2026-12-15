#!/usr/bin/env python3
"""Fail when release version references drift from VERSION."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent.parent
version = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
errors = []

def check(path, pattern, expected):
    text = (ROOT / path).read_text(encoding="utf-8")
    values = set(re.findall(pattern, text))
    if expected not in values:
        errors.append(f"{path}: expected {expected}, found {sorted(values)}")

check("deploy/docker/Dockerfile", r"ARG AMR_VERSION=([0-9]+\.[0-9]+\.[0-9]+)", version)
check("deploy/docker/docker-compose.yml", r"AMR_VERSION:-([0-9]+\.[0-9]+\.[0-9]+)", version)
check("deploy/docker/oneclick.sh", r"AMR_VERSION=\"\$\{AMR_VERSION:-([0-9]+\.[0-9]+\.[0-9]+)\}\"", version)
if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print(f"version ok: {version}")
