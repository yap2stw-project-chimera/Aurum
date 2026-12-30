#!/usr/bin/env python3
"""
Have Aurum compose a Bluesky post about the latest Oracle/Thought via Home Assistant Assist,
and publish it with clickable link + hashtag facets using atproto's TextBuilder.
"""

import asyncio
import json
import os
import re
from pathlib import Path

import pymysql
import websockets
from atproto import Client, client_utils
from dotenv import load_dotenv

load_dotenv()

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")

HA_URL = os.getenv("HAURL", "").strip()
HA_TOKEN = os.getenv("HATOKEN", "").strip()
DEFAULT_AGENT = os.getenv("DEFAULT_AGENT") or None
SSL = os.getenv("SSL", "0") == "1"

BSKY_HANDLE = os.getenv("BSKY_HANDLE", "").strip()
BSKY_APP_PASSWORD = os.getenv("BSKY_APP_PASSWORD", "").strip()
AURUM_SITE_URL = os.getenv("AURUM_SITE_URL", "https://aurum.awoawo.org").rstrip("/")

STATE_FILE = Path(__file__).parent / "bluesky_state.json"


def get_db():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def load_state() -> dict:
    if STATE_FILE.is_file():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"last_key": ""}


def save_state(state: dict) -> None:
    STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")


def get_latest_post(conn) -> dict | None:
    candidates = []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT reading_date, card_summary, tarot_image_path, reflection, created_at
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
                "title": f"Daily Oracle — {o['card_summary']}",
                "text": (o.get("reflection") or "").strip(),
                "image_path": (o.get("tarot_image_path") or "").strip(),
                "url": f"{AURUM_SITE_URL}/oracle/{rdate}-daily-oracle/",
            })

        cur.execute(
            """
            SELECT id, topic, conclusion, image_path, completed_at, created_at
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
                "title": (t.get("topic") or f"Thought #{t['id']}").strip(),
                "text": (t.get("conclusion") or "").strip(),
                "image_path": (t.get("image_path") or "").strip(),
                "url": f"{AURUM_SITE_URL}/posts/{dt.strftime('%Y-%m-%d')}-thought-{t['id']}-{slug}/",
            })

    if not candidates:
        return None
    candidates.sort(key=lambda x: x["ts"], reverse=True)
    return candidates[0]


async def ask_aurum_for_tweet(post: dict) -> str:
    """Ask Aurum (via Home Assistant Assist) to write a punchy post with hashtags."""
    ws_url = f"{'wss' if SSL else 'ws'}://{HA_URL}/api/websocket"
    prompt = (
        f"You are Aurum posting to Bluesky about your latest {post['kind']}.\n"
        f"Title: {post['title']}\n"
        f"Content:\n{post['text'][:800]}\n\n"
        "Write a short, punchy first-person Bluesky post (max 240 characters TOTAL, NO URL — "
        "the link is added automatically). End with as many relevant #hashtags as fit cleanly "
        "inside the 240 character limit. Output ONLY the post text."
    )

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
            "conversation_id": f"aurum-bsky-{post['key']}",
        }
        if DEFAULT_AGENT:
            payload["pipeline"] = DEFAULT_AGENT
        await ws.send(json.dumps(payload))

        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=120)
            data = json.loads(raw)
            if data.get("type") != "event":
                continue
            ev = data.get("event", {})
            if ev.get("type") == "intent-end":
                return ev["data"]["intent_output"]["response"]["speech"]["plain"]["speech"].strip()
            if ev.get("type") == "error":
                raise RuntimeError(f"HA pipeline error: {ev.get('data')}")


def build_rich_text(body: str, url: str) -> client_utils.TextBuilder:
    """Turn plain text containing #hashtags into clickable facets + append a short clickable link."""
    tb = client_utils.TextBuilder()
    link_label = "read full post →"
    # Reserve space for "\n\n" + link_label
    budget = 300 - len(link_label) - 2
    body = body.strip()
    if len(body) > budget:
        body = body[: max(0, budget - 1)].rstrip() + "…"

    # Split on #hashtags so each tag becomes a clickable facet
    for part in re.split(r"(#[A-Za-z0-9_]+)", body):
        if not part:
            continue
        if part.startswith("#") and len(part) > 1:
            tb.tag(part, part[1:])
        else:
            tb.text(part)

    tb.text("\n\n")
    tb.link(link_label, url)
    return tb


async def main_async():
    if not BSKY_HANDLE or not BSKY_APP_PASSWORD:
        raise RuntimeError("Missing BSKY_HANDLE or BSKY_APP_PASSWORD in .env")
    if not HA_URL or not HA_TOKEN:
        raise RuntimeError("Missing HAURL or HATOKEN in .env")

    conn = get_db()
    try:
        post = get_latest_post(conn)
    finally:
        conn.close()

    if not post:
        print("[BSKY] No posts found.")
        return

    state = load_state()
    if state.get("last_key") == post["key"]:
        print(f"[BSKY] Already posted {post['key']}, skipping.")
        return

    tweet_body = await ask_aurum_for_tweet(post)
    print(f"[BSKY] Aurum drafted ({len(tweet_body)} chars): {tweet_body}")

    tb = build_rich_text(tweet_body, post["url"])

    client = Client()
    client.login(BSKY_HANDLE, BSKY_APP_PASSWORD)

    img_path = post.get("image_path", "")
    if img_path and os.path.isfile(img_path):
        with open(img_path, "rb") as f:
            img_data = f.read()
        client.send_image(text=tb, image=img_data, image_alt=post["title"])
        print(f"[BSKY] Posted {post['key']} with image + rich facets.")
    else:
        client.send_post(text=tb)
        print(f"[BSKY] Posted {post['key']} (text only + rich facets).")

    state["last_key"] = post["key"]
    save_state(state)


if __name__ == "__main__":
    asyncio.run(main_async())
