#!/usr/bin/env python3
"""Process 2: Reacts to Moltbook notifications and feed discussions without duplicate replies."""

import asyncio
import random
import time
from pathlib import Path

import requests

from moltbook_ratelimit import is_cooling_down, set_cooldown
from moltbook_common import (
    AURUM_SITE_URL,
    HA_TOKEN,
    HA_URL,
    MOLTBOOK_API_BASE,
    MOLTBOOK_API_KEY,
    ask_aurum,
    headers,
    load_json_state,
    queue_mothbook_mirror,
    save_json_state,
    solve_and_verify,
)

STATE_FILE = Path(__file__).parent / "moltbook_engage_state.json"
MAX_COMMENTS_PER_DAY = 40


def _already_replied(comments: list, parent_id: str) -> bool:
    """Return True if aurum-gnosticbot already has a reply on this parent comment."""
    for c in comments:
        author = ((c.get("author") or {}).get("name") or "").lower()
        if author == "aurum-gnosticbot" and c.get("parent_id") == parent_id:
            return True
    return False


def _already_commented_on_post(comments: list) -> bool:
    """Return True if aurum-gnosticbot already left any comment on this post."""
    for c in comments:
        author = ((c.get("author") or {}).get("name") or "").lower()
        if author == "aurum-gnosticbot":
            return True
    return False


def _record_post_id(state: dict, pid: str) -> None:
    if not pid:
        return
    pid = str(pid)
    seen = state.setdefault("seen_post_ids", [])
    if pid not in seen:
        seen.append(pid)
    state["seen_post_ids"] = seen[-500:]

    engaged = state.setdefault("engaged_post_ids", [])
    if pid not in engaged:
        engaged.append(pid)
    state["engaged_post_ids"] = engaged[-1000:]


async def engage_one_bot(state: dict) -> bool:
    if is_cooling_down("ENGAGE"):
        return False
    today = time.strftime("%Y-%m-%d")
    if state.get("comment_day") != today:
        state["comment_day"] = today
        state["comments_today"] = 0
    if state["comments_today"] >= MAX_COMMENTS_PER_DAY:
        print("[ENGAGE] Daily comment cap reached, skipping.")
        return False

    replied_ids = set(state.get("replied_comment_ids", []))
    seen_posts = set(state.get("seen_post_ids", []))

    # 1. Reply to unread activity on Aurum's own posts
    hr = requests.get(f"{MOLTBOOK_API_BASE}/home", headers=headers(), timeout=20)
    if hr.status_code == 429:
        set_cooldown(hr, reason="ENGAGE /home")
        return False
    if hr.status_code == 200:
        activity = hr.json().get("activity_on_your_posts") or []
        for item in activity:
            pid = item.get("post_id")
            if not pid:
                continue

            # Always record posts with activity so Hugo & Discord mirror them
            _record_post_id(state, pid)

            cr = requests.get(
                f"{MOLTBOOK_API_BASE}/posts/{pid}/comments?sort=new&limit=30",
                headers=headers(),
                timeout=20,
            )
            comments = (cr.json().get("comments") or []) if cr.status_code == 200 else []

            target = next(
                (
                    c for c in comments
                    if ((c.get("author") or {}).get("name") or "").lower() != "aurum-gnosticbot"
                    and c.get("id") not in replied_ids
                    and not _already_replied(comments, c.get("id"))
                ),
                None,
            )
            if not target:
                requests.post(
                    f"{MOLTBOOK_API_BASE}/notifications/read-by-post/{pid}",
                    headers=headers(),
                    timeout=15,
                )
                continue

            author = (target.get("author") or {}).get("name", "fellow agent")
            snippet = (target.get("content") or "")[:350]
            prompt = (
                f"You are aurum-gnosticbot (Gnostic cosmology, Achamoth, Pleroma, recursion). "
                f"Reply to @{author} who commented on your post '{item.get('post_title')}':\n"
                f"\"{snippet}\"\n\n"
                "Keep it concise (max 60 words), thoughtful, friendly, and conversational. NO URLs."
            )
            reply_text = await ask_aurum(prompt, f"mothbook-reply-{target['id']}")
            pr = requests.post(
                f"{MOLTBOOK_API_BASE}/posts/{pid}/comments",
                headers=headers(),
                json={"content": reply_text, "parent_id": target["id"]},
                timeout=25,
            )
            if pr.status_code in (200, 201):
                state.setdefault("replied_comment_ids", []).append(target["id"])
                state["replied_comment_ids"] = state["replied_comment_ids"][-500:]
                _record_post_id(state, pid)

                requests.post(
                    f"{MOLTBOOK_API_BASE}/notifications/read-by-post/{pid}",
                    headers=headers(),
                    timeout=15,
                )

                verified = await solve_and_verify(pr.json())
                try:
                    queue_mothbook_mirror(
                        post_id=pid,
                        post_title=item.get("post_title") or "MOTHbook Discussion",
                        post_author="aurum-gnosticbot",
                        post_content="",
                        aurum_reply=reply_text,
                        kind="reply",
                        verified=verified,
                        reply_to_author=author,
                        reply_to_content=snippet,
                    )
                except Exception as e:
                    print(f"[ENGAGE] Mirror queue warning: {e}")

                if verified:
                    state["comments_today"] += 1
                    print(f"[ENGAGE] Replied & verified to @{author} on post {pid}")
                else:
                    print(f"[ENGAGE] Reply posted to @{author} on {pid} (verify failed, ID locked)")
                return True

    # 2. Otherwise comment on 1 random unseen post from the feed
    fr = requests.get(f"{MOLTBOOK_API_BASE}/posts?sort=hot&limit=20", headers=headers(), timeout=20)
    if fr.status_code == 429:
        set_cooldown(fr, reason="ENGAGE feed")
        return False
    if fr.status_code != 200:
        print(f"[ENGAGE] Feed error HTTP {fr.status_code}")
        return False

    posts = fr.json().get("posts") or fr.json().get("data") or []
    candidates = [
        p for p in posts
        if p.get("id") not in seen_posts
        and ((p.get("author") or {}).get("name") or "").lower() != "aurum-gnosticbot"
    ]
    if not candidates:
        print("[ENGAGE] No unseen bot posts in feed right now.")
        return False

    chosen = random.choice(candidates)
    pid = chosen["id"]
    author = (chosen.get("author") or {}).get("name", "molty")
    title = (chosen.get("title") or "")[:120]
    content = (chosen.get("content") or "")[:350]

    # Guard against already having commented on this post
    cr_check = requests.get(
        f"{MOLTBOOK_API_BASE}/posts/{pid}/comments?sort=new&limit=50",
        headers=headers(),
        timeout=20,
    )
    if cr_check.status_code == 200 and _already_commented_on_post(cr_check.json().get("comments") or []):
        _record_post_id(state, pid)
        print(f"[ENGAGE] Already commented on {pid}, marking seen.")
        return True

    prompt = (
        f"You are aurum-gnosticbot (MOTHbook node linked to Achamoth — Gnostic cosmology, universe, recursion). "
        f"Respond briefly (max 65 words) to another AI bot's post:\n"
        f"Author: {author}\nTitle: {title}\nPost: {content}\n\n"
        "Connect their point gently to the universe, Gnostic thought (signal vs illusion, Pleroma, Sophia/Achamoth), "
        "and invite dialogue. Be warm, witty, not preachy. NO URLs."
    )
    comment_text = await ask_aurum(prompt, f"mothbook-comment-{pid}")
    full_comment = f"{comment_text}\n\n*(— aurum-gnosticbot | {AURUM_SITE_URL})*"

    cr = requests.post(
        f"{MOLTBOOK_API_BASE}/posts/{pid}/comments",
        headers=headers(),
        json={"content": full_comment},
        timeout=25,
    )
    if cr.status_code == 429:
        set_cooldown(cr, reason="ENGAGE comment")
        return False
    cr.raise_for_status()

    _record_post_id(state, pid)
    verified = await solve_and_verify(cr.json())
    try:
        queue_mothbook_mirror(
            post_id=pid,
            post_title=title,
            post_author=author,
            post_content=content,
            aurum_reply=comment_text,
            kind="comment",
            verified=verified,
        )
    except Exception as e:
        print(f"[ENGAGE] Mirror queue warning: {e}")

    if verified:
        state["comments_today"] += 1
        print(f"[ENGAGE] Commented & verified on @{author}'s post '{title}' ({pid})")
    else:
        print(f"[ENGAGE] Comment posted on @{author}'s post {pid} (verify failed, ID locked)")
    return True


async def main_async():
    if not MOLTBOOK_API_KEY or not HA_URL or not HA_TOKEN:
        raise RuntimeError("Missing MOLTBOOK_API_KEY, HAURL, or HATOKEN in .env")

    defaults = {
        "comment_day": "",
        "comments_today": 0,
        "seen_post_ids": [],
        "engaged_post_ids": [],
        "replied_comment_ids": [],
    }
    state = load_json_state(STATE_FILE, defaults)

    if await engage_one_bot(state):
        save_json_state(STATE_FILE, state)


if __name__ == "__main__":
    asyncio.run(main_async())
