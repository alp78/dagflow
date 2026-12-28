#!/usr/bin/env python3
"""Shim: delegates to compile_manifests.py.

Run via: make sync-config
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from compile_manifests import main  # noqa: E402

if __name__ == "__main__":
    main()
