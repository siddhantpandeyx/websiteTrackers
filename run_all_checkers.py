"""
Run every removal checker sequentially from the repo root.

Each checker runs in a **separate Python process** (``python -m checkers.<name>``). If one exits
with an error or fails to start, the others still run.

Usage:
  python run_all_checkers.py
  python run_all_checkers.py -- --dry-run --limit 20
  python run_all_checkers.py -- --http-only --sleep 2

Optional arguments after ``--`` are appended to **each** checker subprocess.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent

CHECKER_MODULES = [
    "checkers.tnaflix_removal_checker",
    "checkers.noodlemagazine_removal_checker",
    "checkers.ukdevilz_removal_checker",
    "checkers.eporner_removal_checker",
]


def run_one(module: str, extra: list[str]) -> int:
    cmd = [sys.executable, "-m", module, *extra]
    print(f"\n{'=' * 60}\n▶ {module}\n{'=' * 60}")
    try:
        completed = subprocess.run(
            cmd,
            cwd=ROOT,
            check=False,
        )
        return int(completed.returncode)
    except OSError as exc:
        print(f"[!] Could not start subprocess for {module}: {exc}")
        return 127


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run all removal checkers sequentially; failures do not stop the rest.",
    )
    parser.add_argument(
        "forwarded",
        nargs=argparse.REMAINDER,
        help="Put after -- ; passed to each checker (e.g. -- --dry-run)",
    )
    args = parser.parse_args()
    extra = list(args.forwarded)
    if extra and extra[0] == "--":
        extra = extra[1:]

    failures: list[tuple[str, int]] = []
    for mod in CHECKER_MODULES:
        code = run_one(mod, extra)
        if code != 0:
            failures.append((mod, code))
            print(f"[!] {mod} exited with code {code} (continuing)")

    print(f"\n{'=' * 60}")
    print("Checker orchestrator summary")
    print(f"{'=' * 60}")
    print(f"  Ran: {len(CHECKER_MODULES)}")
    print(f"  Failed: {len(failures)}")
    if failures:
        for mod, code in failures:
            print(f"    - {mod} (exit {code})")
    if failures:
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
