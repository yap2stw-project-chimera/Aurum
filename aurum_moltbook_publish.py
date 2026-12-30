#!/usr/bin/env python3
"""Process 1: Publishes new Aurum blog/oracle entries to Moltbook."""

import asyncio
import os
import re
import time
from pathlib import Path

import pymysql
import requests

from moltbook_ratelimit import is_cooling_down, set_cooldown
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

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")

STATE_FILE = Path(__file__).parent / "moltbook_post_state.json"
POST_COOLDOWN_SEC = 35 * 60


def get_db():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def get_latest_post() -> dict | None:
    conn = get_db()
    candidates = []
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT reading_date, card_summary, reflection, created_at
                FROM aurum_oracle
                ORDER BY reading_date DESC
                LIMIT 1
                """
            )
            o = cur.fetchone()
            if o:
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
                ORDER BY COALESCE(completed_at, created_at) DESC
                LIMIT 1
                """
            )
            t = cur.fetchone()
            if t:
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

    if not candidates:
        return None
    candidates.sort(key=lambda x: x["ts"], reverse=True)
    return candidates[0]


async def publish_blog_post(post: dict, state: dict) -> bool:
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

    r = requests.post(
        f"{MOLTBOOK_API_BASE}/posts",
        headers=headers(),
        json={"submolt_name": MOLTBOOK_SUBMOLT, "title": post["title"][:280], "content": full_content},
        timeout=25,
    )
    if r.status_code == 429:
        set_cooldown(r, reason="PUBLISHER post")
        return False
    r.raise_for_status()

    state["last_key"] = post["key"]
    state["last_post_ts"] = time.time()

    if await solve_and_verify(r.json()):
        print(f"[PUBLISHER] Published & verified blog post {post['key']}")
    else:
        print(f"[PUBLISHER] Post {post['key']} submitted (verify failed, last_key locked to prevent duplicate)")
    return True


async def main_async():
    if is_cooling_down("PUBLISHER"):
        return
    if not MOLTBOOK_API_KEY or not HA_URL or not HA_TOKEN:
        raise RuntimeError("Missing MOLTBOOK_API_KEY, HAURL, or HATOKEN in .env")

    state = load_json_state(STATE_FILE, {"last_key": "", "last_post_ts": 0})
    now = time.time()

    if (now - state.get("last_post_ts", 0)) < POST_COOLDOWN_SEC:
        mins_left = int((POST_COOLDOWN_SEC - (now - state.get("last_post_ts", 0))) / 60)
        print(f"[PUBLISHER] Cooldown active ({mins_left}m remaining).")
        return

    post = get_latest_post()
    if not post or post["key"] == state.get("last_key"):
        print("[PUBLISHER] No new blog/oracle post to publish.")
        return

    if await publish_blog_post(post, state):
        save_json_state(STATE_FILE, state)


if __name__ == "__main__":
    asyncio.run(main_async())
