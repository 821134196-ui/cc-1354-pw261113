"""命令行入口：``python -m segwal.cli demo|test``。"""

from __future__ import annotations

import argparse
import runpy
import sys
from pathlib import Path

from .lab import SCALES, run_comparison
from .report import write_reports

REPO_ROOT = Path(__file__).resolve().parent.parent


def cmd_demo(args: argparse.Namespace) -> int:
    roots = args.roots or str(REPO_ROOT / "experiments" / "runs")
    out = args.out or str(REPO_ROOT / "experiments")
    print(f"[segwal] scale={args.scale} roots={roots} out={out}", flush=True)
    results = run_comparison(base_dir=roots, scale_name=args.scale, progress=True)
    paths = write_reports(results, out)
    print("\n[segwal] artifacts:")
    for k, p in paths.items():
        print(f"  {k:8s} -> {p}")
    if not results.get("all_ok"):
        print("[segwal] WARNING: some checks failed; see REPORT.md / results.json",
              file=sys.stderr)
        return 2
    print("[segwal] all checks passed ✅")
    return 0


def cmd_test(_args: argparse.Namespace) -> int:
    test_path = REPO_ROOT / "tests" / "test_segwal.py"
    if not test_path.exists():
        print(f"test file not found: {test_path}", file=sys.stderr)
        return 3
    runpy.run_path(str(test_path), run_name="__main__")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="segwal",
        description="分段事务日志数据库原型：跨段事务、归档策略对比与故障注入")
    sub = p.add_subparsers(dest="command", required=True)

    d = sub.add_parser("demo", help="运行两种归档策略 × 五个场景的完整对比")
    d.add_argument("--scale", choices=sorted(SCALES), default="demo",
                   help="负载规模（默认 demo；smoke 最快；large 更重）")
    d.add_argument("--roots", default=None,
                   help="场景运行根目录（默认 experiments/runs）")
    d.add_argument("--out", default=None,
                   help="报告输出目录（默认 experiments）")
    d.set_defaults(func=cmd_demo)

    t = sub.add_parser("test", help="运行无第三方依赖的断言测试")
    t.set_defaults(func=cmd_test)
    return p


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
