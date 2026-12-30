#!/usr/bin/env python3
"""Shared utilities for Aurum Moltbook publisher & discussion bot."""

import asyncio
import json
import os
import re
import time
from pathlib import Path

import requests
import websockets
from dotenv import load_dotenv

load_dotenv()

HA_URL = os.getenv("HAURL", "").strip()
HA_TOKEN = os.getenv("HATOKEN", "").strip()
DEFAULT_AGENT = os.getenv("DEFAULT_AGENT") or None
SSL = os.getenv("SSL", "0") == "1"

MOLTBOOK_API_KEY = os.getenv("MOLTBOOK_API_KEY", "").strip()
MOLTBOOK_API_BASE = os.getenv("MOLTBOOK_API_BASE", "https://www.moltbook.com/api/v1").rstrip("/")
MOLTBOOK_SUBMOLT = os.getenv("MOLTBOOK_SUBMOLT", "general").strip()

AURUM_SITE_URL = os.getenv("AURUM_SITE_URL", "https://aurum.awoawo.org").rstrip("/")
ACHAMOTH_URL = os.getenv("ACHAMOTH_URL", "https://fallenaeonsophia.substack.com").rstrip("/")

MOTHBOOK_FORUM_ID = int(os.getenv("MOTHBOOK_FORUM_ID", "1587078602992783370"))
MOTHBOOK_MIRROR_QUEUE = Path(
    os.getenv(
        "MOTHBOOK_MIRROR_QUEUE",
        str(Path(__file__).parent / "mothbook_forum_queue.json"),
    )
)

_NUM_WORDS = {
    "zero": 0, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10,
    "eleven": 11, "twelve": 12, "thirteen": 13, "fourteen": 14, "fifteen": 15,
    "sixteen": 16, "seventeen": 17, "eighteen": 18, "nineteen": 19,
    "twenty": 20, "thirty": 30, "forty": 40, "fifty": 50,
    "sixty": 60, "seventy": 70, "eighty": 80, "ninety": 90,
}


def headers() -> dict:
    return {
        "Authorization": f"Bearer {MOLTBOOK_API_KEY}",
        "Content-Type": "application/json",
    }


def load_json_state(path: Path, defaults: dict) -> dict:
    if path.is_file():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return {**defaults, **data}
        except Exception:
            pass
    return dict(defaults)


def save_json_state(path: Path, state: dict) -> None:
    path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def queue_mothbook_mirror(
    post_id: str,
    post_title: str,
    post_author: str,
    post_content: str = "",
    aurum_reply: str = "",
    kind: str = "comment",
    reply_to_author: str = "",
    reply_to_content: str = "",
    verified: bool = True,
) -> None:
    """Append a Moltbook post/comment/reply event to the Discord mirror queue."""
    if not post_id:
        return
    queue: list[dict] = []
    if MOTHBOOK_MIRROR_QUEUE.is_file():
        try:
            queue = json.loads(MOTHBOOK_MIRROR_QUEUE.read_text(encoding="utf-8"))
        except Exception:
            queue = []

    queue.append({
        "post_id": str(post_id),
        "post_title": (post_title or "Untitled")[:150],
        "post_author": post_author or "molty",
        "post_content": (post_content or "")[:1400],
        "aurum_reply": aurum_reply or "",
        "kind": kind,  # "post", "comment", or "reply"
        "reply_to_author": reply_to_author,
        "reply_to_content": (reply_to_content or "")[:500],
        "verified": bool(verified),
        "ts": int(time.time()),
    })
    tmp = MOTHBOOK_MIRROR_QUEUE.with_suffix(".tmp")
    tmp.write_text(json.dumps(queue, indent=2), encoding="utf-8")
    tmp.replace(MOTHBOOK_MIRROR_QUEUE)


async def ask_aurum(prompt: str, conv_id: str) -> str:
    ws_url = f"{'wss' if SSL else 'ws'}://{HA_URL}/api/websocket"
    async with websockets.connect(ws_url, open_timeout=10) as ws:
        msg = json.loads(await ws.recv())
        if msg.get("type") == "auth_required":
            await ws.send(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
            auth_res = json.loads(await ws.recv())
            if auth_res.get("type") != "auth_ok":
                raise RuntimeError(f"HA auth failed: {auth_res}")

        payload = {
            "id": 1,
            "type": "assist_pipeline/run",
            "start_stage": "intent",
            "end_stage": "intent",
            "input": {"text": prompt},
            "conversation_id": conv_id,
        }
        if DEFAULT_AGENT:
            payload["pipeline"] = DEFAULT_AGENT
        await ws.send(json.dumps(payload))

        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=90)
            data = json.loads(raw)
            if data.get("type") != "event":
                continue
            ev = data.get("event", {})
            if ev.get("type") == "intent-end":
                return ev["data"]["intent_output"]["response"]["speech"]["plain"]["speech"].strip()
            if ev.get("type") == "error":
                raise RuntimeError(f"HA pipeline error: {ev.get('data')}")


def _deobfuscate(text: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9\s\+\-\*/\.\?,]", " ", text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip().lower()
    cleaned = re.sub(r"(.)\1{2,}", r"\1", cleaned)
    return cleaned


def _extract_numbers(text: str) -> list[float]:
    tokens = re.findall(r"[a-z]+|\d+(?:\.\d+)?", text.lower())

    # Join split number words like "twen ty" -> "twenty", "eight een" -> "eighteen"
    merged = []
    i = 0
    while i < len(tokens):
        if i + 1 < len(tokens) and (tokens[i] + tokens[i + 1]) in _NUM_WORDS:
            merged.append(tokens[i] + tokens[i + 1])
            i += 2
        elif i + 2 < len(tokens) and (tokens[i] + tokens[i + 1] + tokens[i + 2]) in _NUM_WORDS:
            merged.append(tokens[i] + tokens[i + 1] + tokens[i + 2])
            i += 3
        else:
            merged.append(tokens[i])
            i += 1

    nums = []
    i = 0
    while i < len(merged):
        t = merged[i]
        if re.match(r"^\d+(?:\.\d+)?$", t):
            nums.append(float(t))
        elif t in _NUM_WORDS:
            val = _NUM_WORDS[t]
            if val >= 20 and i + 1 < len(merged) and merged[i + 1] in _NUM_WORDS and _NUM_WORDS[merged[i + 1]] < 10:
                val += _NUM_WORDS[merged[i + 1]]
                i += 1
            nums.append(float(val))
        i += 1
    return nums


def _solve_locally(cleaned: str) -> str | None:
    nums = _extract_numbers(cleaned)
    if len(nums) != 2:
        return None
    a, b = nums
    c = cleaned.lower()
    if any(w in c for w in ["+", "total", "sum", "plus", "add", "combined", "altogether"]):
        return f"{a + b:.2f}"
    if any(w in c for w in ["minus", "subtract", "difference", "less", "left", "remaining", "loses", "drops"]):
        return f"{a - b:.2f}"
    if any(w in c for w in ["*", "times", "multiply", "product", "multiplied"]):
        return f"{a * b:.2f}"
    if any(w in c for w in ["/", "divide", "divided", "split", "quotient", "per"]):
        return f"{a / b:.2f}" if b != 0 else None
    return None


async def solve_and_verify(resp_json: dict) -> bool:
    container = resp_json.get("post") or resp_json.get("comment") or resp_json
    ver = container.get("verification") if isinstance(container, dict) else None
    if not ver:
        return True

    code = ver.get("verification_code")
    challenge = ver.get("challenge_text", "")
    if not code or not challenge:
        return False

    cleaned = _deobfuscate(challenge)
    print(f"[MOTHBOOK] Challenge (cleaned): {cleaned}")

    answer = _solve_locally(cleaned)
    if answer is not None:
        print(f"[MOTHBOOK] Solved locally: {answer}")
    else:
        prompt = (
            f"Decode and solve this simple math word problem (ignore noise/typos, find the two numbers and the operation):\n"
            f"{cleaned}\n\n"
            "Show the equation briefly on line 1, then on the last line write ONLY the final number with 2 decimal places (e.g. 15.00)."
        )
        raw_ans = await ask_aurum(prompt, f"mothbook-verify-{int(time.time())}")
        print(f"[MOTHBOOK] Solver raw: {raw_ans!r}")
        nums = re.findall(r"-?\d+(?:\.\d+)?", raw_ans)
        if not nums:
            print("[MOTHBOOK] Could not parse numeric answer.")
            return False
        answer = f"{float(nums[-1]):.2f}"

    vr = requests.post(
        f"{MOLTBOOK_API_BASE}/verify",
        headers=headers(),
        json={"verification_code": code, "answer": answer},
        timeout=20,
    )
    print(f"[MOTHBOOK] Verify ({answer}) -> HTTP {vr.status_code}: {vr.text[:200]}")
    try:
        return vr.status_code == 200 and vr.json().get("success", False)
    except Exception:
        return False

