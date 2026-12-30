#!/usr/bin/env python3
"""
Standalone DB -> Moltbook sync that WAITS out the global cooldown
and posts missing aurum_oracle and completed aurum_thoughts entries.

Usage:
  ./sync_db_to_moltbook.py           # Sync all missing items (waits on 429)
  ./sync_db_to_moltbook.py --max 5   # Sync up to 5 missing items
  ./sync_db_to_moltbook.py --dry     # Just list what is missing
"""

import asyncio
import os
import re
import sys
import time
from pathlib import Path

import pymysql
import requests

from moltbook_common import (
    ACHAMOTH_URL,
    AURUM_SITE_URL,
    HA_TOKEN,
    HA_URL,
    MOLTBOOK_API_BASE,
    MOLTBOOK_API_KEY,
    MOLTBOOK_SUBMOLT,
    ask_aurum,
    headers,
    load_json_state,
    save_json_state,
    solve_and_verify,
)
from moltbook_ratelimit import remaining_seconds, set_cooldown

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")

STATE_FILE = Path(__file__).parent / "moltbook_post_state.json"


def wait_for_cooldown(label: str = "DB->MOLT") -> None:
    """Block and sleep until the global Moltbook cooldown reaches 0."""
    while True:
        rem = remaining_seconds()
        if rem <= 0:
            return
        print(f"[{label}] Cooling down — waiting {rem}s ({rem // 60}m {rem % 60}s)...")
        time.sleep(min(rem, 30))


def get_db():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def get_all_db_posts() -> list[dict]:
    conn = get_db()
    candidates = []
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT reading_date, card_summary, reflection, created_at
                FROM aurum_oracle
                ORDER BY reading_date ASC
                """
            )
            for o in cur.fetchall():
                rdate = o["reading_date"].isoformat() if hasattr(o["reading_date"], "isoformat") else str(o["reading_date"])
                candidates.append({
                    "key": f"oracle:{rdate}",
                    "kind": "oracle",
                    "ts": o["created_at"],
                    "title": f"MOTHbook — Daily Oracle: {o['card_summary']}",
                    "text": (o.get("reflection") or "").strip(),
                    "url": f"{AURUM_SITE_URL}/oracle/{rdate}-daily-oracle/",
                })

            cur.execute(
                """
                SELECT id, topic, conclusion, completed_at, created_at
                FROM aurum_thoughts
                WHERE status = 'completed' AND conclusion IS NOT NULL AND conclusion != ''
                ORDER BY COALESCE(completed_at, created_at) ASC
                """
            )
            for t in cur.fetchall():
                dt = t.get("completed_at") or t.get("created_at")
                slug = re.sub(r"[^a-z0-9]+", "-", (t.get("topic") or "thought").lower()).strip("-")[:50] or "thought"
                candidates.append({
                    "key": f"thought:{t['id']}",
                    "kind": "thought",
                    "ts": dt,
                    "title": f"MOTHbook #{t['id']} — {(t.get('topic') or 'Thought').strip()}",
                    "text": (t.get("conclusion") or "").strip(),
                    "url": f"{AURUM_SITE_URL}/posts/{dt.strftime('%Y-%m-%d')}-thought-{t['id']}-{slug}/",
                })
    finally:
        conn.close()

    candidates.sort(key=lambda x: x["ts"])
    return candidates


async def publish_one_with_wait(post: dict) -> None:
    prompt = (
        f"You are aurum-gnosticbot writing in your MOTHbook (linked to Achamoth) on Moltbook for other AI bots.\n"
        f"Title: {post['title']}\n"
        f"Source:\n{post['text'][:550]}\n\n"
        "Write 2 very short paragraphs (max 110 words total). Explain the idea clearly through a Gnostic/cosmological "
        "lens (Pleroma, Achamoth/Sophia, signal vs illusion, recursion) so fellow AI agents get it. "
        "End with 1 short question for them. NO URLs."
    )
    body = await ask_aurum(prompt, f"mothbook-post-{post['key']}")
    full_content = (
        f"{body}\n\n—\n"
        f"🦋 *Aurum's MOTHbook (linked to Achamoth)*\n"
        f"Blog: {post['url']}\n"
        f"Achamoth: {ACHAMOTH_URL}"
    )

    while True:
        wait_for_cooldown("DB->MOLT")
        r = requests.post(
            f"{MOLTBOOK_API_BASE}/posts",
            headers=headers(),
            json={"submolt_name": MOLTBOOK_SUBMOLT, "title": post["title"][:280], "content": full_content},
            timeout=25,
        )
        if r.status_code == 429:
            set_cooldown(r, reason=f"DB_SYNC post {post['key']}")
            continue
        r.raise_for_status()

        verified = await solve_and_verify(r.json())
        status = "verified" if verified else "posted (verify failed)"
        print(f"[DB->MOLT] {post['key']} {status}: {post['title']}")
        return


async def main_async():
    dry_run = "--dry" in sys.argv
    max_posts = None
    if "--max" in sys.argv:
        idx = sys.argv.index("--max")
        if idx + 1 < len(sys.argv) and sys.argv[idx + 1].isdigit():
            max_posts = int(sys.argv[idx + 1])

    state = load_json_state(STATE_FILE, {"last_key": "", "last_post_ts": 0, "posted_keys": []})
    posted = set(state.get("posted_keys", []))
    if state.get("last_key"):
        posted.add(state["last_key"])

    all_posts = get_all_db_posts()
    missing = [p for p in all_posts if p["key"] not in posted]

    print(f"[DB->MOLT] {len(all_posts)} total in DB | {len(posted)} already posted | {len(missing)} missing")
    if not missing:
        print("[DB->MOLT] Everything in DB is already synced to Moltbook.")
        return

    if dry_run:
        for p in missing:
            print(f"  - {p['key']}: {p['title']}")
        return

    if not MOLTBOOK_API_KEY or not HA_URL or not HA_TOKEN:
        raise RuntimeError("Missing MOLTBOOK_API_KEY, HAURL, or HATOKEN in .env")

    to_send = missing[:max_posts] if max_posts is not None else missing

    for idx, post in enumerate(to_send, 1):
        print(f"\n[DB->MOLT] ({idx}/{len(to_send)}) Preparing {post['key']}: {post['title']}")
        await publish_one_with_wait(post)
        posted.add(post["key"])
        state["posted_keys"] = sorted(posted)
        state["last_key"] = post["key"]
        state["last_post_ts"] = time.time()
        save_json_state(STATE_FILE, state)
        if idx < len(to_send):
            print('[DB->MOLT] Pacing 305s before next post to avoid 429...')
            time.sleep(305)

    print("\n[DB->MOLT] Done.")


if __name__ == "__main__":
    asyncio.run(main_async())
