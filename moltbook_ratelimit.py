#!/usr/bin/env python3
"""Shared global HTTP 429 cooldown for all Moltbook/MOTHbook scripts."""

import json
import os
import time
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
COOLDOWN_FILE = Path(os.getenv("MOLTBOOK_COOLDOWN_FILE", BASE_DIR / "moltbook_cooldown.json"))
DEFAULT_COOLDOWN_SEC = 300


def _read_state() -> dict:
    if COOLDOWN_FILE.is_file():
        try:
            return json.loads(COOLDOWN_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"until": 0.0, "reason": ""}


def remaining_seconds() -> int:
    data = _read_state()
    rem = int(float(data.get("until", 0.0)) - time.time())
    return max(0, rem)


def is_cooling_down(label: str = "MOLTBOOK") -> bool:
    rem = remaining_seconds()
    if rem > 0:
        reason = _read_state().get("reason", "")
        print(f"[{label}] Global cooldown active ({rem}s remaining){f' — {reason}' if reason else ''}. Skipping.")
        return True
    return False


def set_cooldown(response=None, seconds: int | None = None, reason: str = "HTTP 429") -> int:
    wait_sec = seconds
    if wait_sec is None:
        retry_after = None
        if response is not None:
            retry_after = response.headers.get("Retry-After")
        try:
            wait_sec = int(float(retry_after)) if retry_after else DEFAULT_COOLDOWN_SEC
        except (TypeError, ValueError):
            wait_sec = DEFAULT_COOLDOWN_SEC

    wait_sec = max(10, wait_sec)
    until = time.time() + wait_sec
    data = {
        "until": until,
        "set_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "wait_sec": wait_sec,
        "reason": reason,
    }
    COOLDOWN_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")
    print(f"[RATELIMIT] Global Moltbook cooldown set for {wait_sec}s ({reason}).")
    return wait_sec


def clear_cooldown() -> None:
    if COOLDOWN_FILE.is_file():
        COOLDOWN_FILE.unlink()
        print("[RATELIMIT] Global Moltbook cooldown cleared.")
