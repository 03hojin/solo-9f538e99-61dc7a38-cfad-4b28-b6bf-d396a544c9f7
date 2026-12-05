#!/usr/bin/env python3
"""命令行入口：生成冷库样例归档。

用法：
    python3 scripts/build_archive.py --root archive [--shard-size 65536] [--stripes 12] [--force]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.archive_builder import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
