"""
Run every site scraper sequentially from the repo root.

Each scraper runs in a **separate Python process** (``python -m scrapers.<name>``). If one exits
with an error or raises at process start, the others still run.

Usage:
  python run_all_scrapers.py
  python run_all_scrapers.py -- --headed                    # visible Chromium for noodle/uk (default is headless)
  python run_all_scrapers.py -- --client-offset 0 --client-limit 1

Optional arguments after ``--`` are appended to **each** subprocess (same as the underlying CLIs).
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent

# Order: shared Mongo hub first, then Playwright SERP scrapers (noodle / uk), then eporner.
SCRAPER_MODULES = [
    "scrapers.tnaflix_scraper",
    "scrapers.noodlemagazine_scraper",
    "scrapers.ukdevilz_scraper",
    "scrapers.eporner_scraper",
]


def run_one(module: str, extra: list[str]) -> int:
    cmd = [sys.executable, "-m", module, *extra]
    banner = f"▶ {module}"
    print(f"\n{'=' * 60}\n{banner}\n{'=' * 60}")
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
        description="Run all scrapers sequentially; failures do not stop the rest.",
    )
    parser.add_argument(
        "forwarded",
        nargs=argparse.REMAINDER,
        help="Put after -- ; passed to each scraper (e.g. -- --headed for visible browser)",
    )
    args = parser.parse_args()
    extra = list(args.forwarded)
    if extra and extra[0] == "--":
        extra = extra[1:]

    failures: list[tuple[str, int]] = []
    for mod in SCRAPER_MODULES:
        code = run_one(mod, extra)
        if code != 0:
            failures.append((mod, code))
            print(f"[!] {mod} exited with code {code} (continuing)")

    print(f"\n{'=' * 60}")
    print("Scraper orchestrator summary")
    print(f"{'=' * 60}")
    print(f"  Ran: {len(SCRAPER_MODULES)}")
    print(f"  Failed: {len(failures)}")
    if failures:
        for mod, code in failures:
            print(f"    - {mod} (exit {code})")
    if failures:
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
