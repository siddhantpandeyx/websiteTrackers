"""
Load rotating HTTP proxies for requests (host:port:user:password lines).

HTTPS targets use the same HTTP proxy URL (standard ``requests`` behavior).

Default file: ``proxies.txt`` next to this module. Override with env ``PROXIES_FILE``
or pass a path to :func:`load_requests_proxy_list`.
"""
from __future__ import annotations

import os
import random
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import quote

_DEFAULT_FILE = Path(__file__).resolve().parent / "proxies.txt"


def _line_to_requests_proxies(line: str) -> Optional[Dict[str, str]]:
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    parts = line.split(":")
    if len(parts) < 4:
        return None
    host, port, user = parts[0], parts[1], parts[2]
    password = ":".join(parts[3:])
    u = quote(user, safe="")
    p = quote(password, safe="")
    url = f"http://{u}:{p}@{host}:{port}"
    return {"http": url, "https": url}


def load_requests_proxy_list(path: Optional[os.PathLike[str] | str] = None) -> List[Dict[str, str]]:
    """
    Read proxies from file; each non-empty line is ``ip:port:user:password``.
    Returns a list of dicts suitable for ``requests`` Session ``proxies``.
    """
    p = Path(path or os.environ.get("PROXIES_FILE") or _DEFAULT_FILE)
    if not p.is_file():
        return []
    out: List[Dict[str, str]] = []
    text = p.read_text(encoding="utf-8", errors="replace")
    for line in text.splitlines():
        pr = _line_to_requests_proxies(line)
        if pr:
            out.append(pr)
    return out


def pick_random_proxy(proxy_list: List[Dict[str, str]]) -> Optional[Dict[str, str]]:
    """Return one random entry, or None if the list is empty."""
    if not proxy_list:
        return None
    return random.choice(proxy_list)
