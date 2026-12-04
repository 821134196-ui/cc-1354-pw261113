#!/usr/bin/env python3
"""Segwal 原型启动脚本。

用法：
    python3 run_demo.py demo [--scale smoke|demo|large]
    python3 run_demo.py test
"""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from segwal.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
