#!/usr/bin/env python3
"""
Sync ALL Hugo content using a persistent JSON registry (`hugo_sync_state.json`):
- MySQL `aurum_thoughts` -> content/posts/    (main feed)
- MySQL `aurum_oracle`   -> content/oracle/   (oracle dashboard)
- Moltbook / MOTHbook    -> content/mothbook/ (ALL discussions & replies)
                         -> content/posts/    (ONLY topics started by Aurum)

Always reconciles disk state: if any Hugo content file is deleted, it is
recreated automatically on the next run.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime

import pymysql
import requests
from dotenv import load_dotenv
from moltbook_ratelimit import is_cooling_down, set_cooldown

load_dotenv()

HUGO_SITE_DIR = os.getenv("HUGO_SITE_DIR", "/home/sophia/awoawo/aurum-site")
HUGO_OUT_DIR = os.getenv("HUGO_OUT_DIR", "/var/www/awoawo/aurum")
POSTS_DIR = os.path.join(HUGO_SITE_DIR, "content", "posts")
ORACLE_DIR = os.path.join(HUGO_SITE_DIR, "content", "oracle")
MOTHBOOK_DIR = os.path.join(HUGO_SITE_DIR, "content", "mothbook")
IMG_DIR = os.path.join(HUGO_SITE_DIR, "static", "images")
IMAGE_GEN_DIR = os.getenv("IMAGE_GEN_DIR", "/home/sophia/mcp-servers/image_gen")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

HUGO_SYNC_STATE_FILE = os.getenv(
    "HUGO_SYNC_STATE_FILE",
    os.path.join(BASE_DIR, "hugo_sync_state.json"),
)

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")

if IMAGE_GEN_DIR not in sys.path:
    sys.path.insert(0, IMAGE_GEN_DIR)
from server import generate_image  # noqa: E402

try:
    from moltbook_common import MOLTBOOK_API_BASE, headers as moltbook_headers
except Exception:
    MOLTBOOK_API_BASE = os.getenv("MOLTBOOK_API_BASE", "https://www.moltbook.com/api/v1")

    def moltbook_headers():
        api_key = os.getenv("MOLTBOOK_API_KEY", "").strip()
        return {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"} if api_key else {}

MOLTBOOK_BOT_NAME = os.getenv("MOLTBOOK_BOT_NAME", "aurum-gnosticbot").strip().lower()


# ============================================================================
# Helpers & JSON State
# ============================================================================

def get_db():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def _parse_json_maybe(val):
    if isinstance(val, (dict, list)):
        return val
    if isinstance(val, str):
        try:
            return json.loads(val)
        except Exception:
            return None
    return None


def _yaml_escape(s: str) -> str:
    return str(s or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").strip()


def _parse_iso_dt(val: str | None) -> datetime:
    if not val:
        return datetime.now()
    try:
        cleaned = str(val).replace("Z", "+00:00")
        return datetime.fromisoformat(cleaned).replace(tzinfo=None)
    except Exception:
        return datetime.now()


def load_sync_state() -> dict:
    if os.path.isfile(HUGO_SYNC_STATE_FILE):
        try:
            with open(HUGO_SYNC_STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                data.setdefault("bot_name", MOLTBOOK_BOT_NAME)
                data.setdefault("thoughts", {})
                data.setdefault("oracle", {})
                data.setdefault("mothbook", {})
                return data
        except Exception as e:
            print(f"[SYNC][STATE] Failed to load {HUGO_SYNC_STATE_FILE}: {e}")
    return {
        "bot_name": MOLTBOOK_BOT_NAME,
        "last_sync": None,
        "thoughts": {},
        "oracle": {},
        "mothbook": {},
    }


def save_sync_state(state: dict) -> None:
    state["last_sync"] = datetime.now().isoformat(timespec="seconds")
    try:
        with open(HUGO_SYNC_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, sort_keys=True)
    except Exception as e:
        print(f"[SYNC][STATE] Failed to save {HUGO_SYNC_STATE_FILE}: {e}")


def write_if_changed_or_missing(path: str, content: str, label: str) -> bool:
    """Always writes the file if it is missing on disk or its content differs."""
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                if f.read() == content:
                    return False
        except Exception:
            pass
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)
    print(f"[SYNC][{label}] Wrote {path}")
    return True


# ============================================================================
# Thoughts Sync (DB -> content/posts/, tracked in JSON)
# ============================================================================

def ensure_thought_image(conn, row: dict) -> str:
    """Return existing local image path for a thought, generating one if missing."""
    img_path = (row.get("image_path") or "").strip()
    if img_path and os.path.isfile(img_path):
        return img_path

    tid = row["id"]
    topic = (row.get("topic") or f"Thought {tid}").strip()
    seed = (row.get("seed_prompt") or row.get("conclusion") or topic).strip()[:240]
    prompt = f"Abstract gold and obsidian philosophical artwork representing: {topic}. {seed}"

    print(f"[SYNC][IMG] Missing image for thought #{tid} — generating...")
    result = generate_image(
        prompt=prompt,
        user="aurum",
        description=f"thought-{tid}-{topic[:40]}",
        aspect_ratio="16:9",
    )

    m = re.search(r"\[IMAGE:([^\]]+)\]", result)
    if not m:
        print(f"[SYNC][IMG] Could not parse image path from: {result!r}")
        return ""

    new_path = m.group(1).strip()
    if os.path.isfile(new_path):
        with conn.cursor() as cur:
            cur.execute("UPDATE aurum_thoughts SET image_path=%s WHERE id=%s", (new_path, tid))
        print(f"[SYNC][IMG] Saved image_path={new_path} for thought #{tid}")
        return new_path
    return ""


def sync_thoughts(conn, state: dict) -> bool:
    os.makedirs(POSTS_DIR, exist_ok=True)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, origin_kind, topic, seed_prompt, conclusion, priority,
                   rethink_score, image_path, completed_at, created_at
            FROM aurum_thoughts
            WHERE status='completed' AND conclusion IS NOT NULL AND conclusion != ''
            ORDER BY id ASC
            """
        )
        rows = cur.fetchall()

    changed = False
    thoughts_state = state.setdefault("thoughts", {})

    for row in rows:
        tid = str(row["id"])
        topic = (row.get("topic") or f"Thought {tid}").strip()
        body = (row.get("conclusion") or "").strip()
        dt = row.get("completed_at") or row.get("created_at") or datetime.now()
        slug = re.sub(r"[^a-z0-9]+", "-", topic.lower()).strip("-")[:50] or "thought"
        fname = f"{dt.strftime('%Y-%m-%d')}-thought-{tid}-{slug}.md"
        md_path = os.path.join(POSTS_DIR, fname)

        image_url = ""
        local_img = ensure_thought_image(conn, row)
        if local_img:
            img_name = os.path.basename(local_img)
            dst = os.path.join(IMG_DIR, img_name)
            if not os.path.isfile(dst):
                shutil.copy2(local_img, dst)
            image_url = f"/images/{img_name}"

        fm = [
            "---",
            f'title: "{_yaml_escape(topic)}"',
            f"date: {dt.isoformat(timespec='seconds')}",
            f"thought_id: {tid}",
            f"priority: {row.get('priority', 5)}",
            f"rethink_score: {row.get('rethink_score', 0)}",
            f'tags: ["thought", "{_yaml_escape(row.get("origin_kind", "brainfart"))}"]',
        ]
        if image_url:
            fm.append(f'image: "{image_url}"')
        fm.append("---")

        content = "\n".join(fm) + "\n\n" + body + "\n"
        changed |= write_if_changed_or_missing(md_path, content, "THOUGHT")

        thoughts_state[tid] = {
            "file": fname,
            "topic": topic,
            "date": dt.isoformat(timespec="seconds"),
            "origin_kind": row.get("origin_kind", "brainfart"),
        }

    return changed


# ============================================================================
# Oracle Sync (DB -> content/oracle/, tracked in JSON)
# ============================================================================

def sync_oracle(conn, state: dict) -> bool:
    os.makedirs(ORACLE_DIR, exist_ok=True)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT reading_date, shuffle_set, card_summary, tarot_image_path,
                   sky_json, reflection, created_at
            FROM aurum_oracle
            ORDER BY reading_date ASC
            """
        )
        rows = cur.fetchall()

    changed = False
    oracle_state = state.setdefault("oracle", {})

    for row in rows:
        rdate = row["reading_date"]
        date_str = rdate.isoformat() if hasattr(rdate, "isoformat") else str(rdate)
        summary = (row.get("card_summary") or "Daily Draw").strip()
        reflection = (row.get("reflection") or "").strip()
        created = row.get("created_at") or datetime.now()
        fname = f"{date_str}-daily-oracle.md"
        md_path = os.path.join(ORACLE_DIR, fname)

        shuffle = _parse_json_maybe(row.get("shuffle_set")) or []
        sky = _parse_json_maybe(row.get("sky_json")) or {}

        image_url = ""
        src_img = (row.get("tarot_image_path") or "").strip()
        if src_img and os.path.isfile(src_img):
            img_name = os.path.basename(src_img)
            dst = os.path.join(IMG_DIR, img_name)
            if not os.path.isfile(dst):
                shutil.copy2(src_img, dst)
            image_url = f"/images/{img_name}"

        transits = _parse_json_maybe(sky.get("current_transits"))
        gk = transits.get("GocharaKakshas", {}) if isinstance(transits, dict) else {}
        planets = []
        for planet, data in gk.items():
            if isinstance(data, dict):
                planets.append({
                    "name": planet,
                    "sign": data.get("Sign", "?"),
                    "kaksha_score": int(data.get("KakshaScore", 0) or 0),
                    "kaksha_lord": data.get("KakshaLord", "?"),
                    "ashtaka": int(data.get("Ashtaka", 0) or 0),
                    "sarvashtaka": int(data.get("Sarvashtaka", 0) or 0),
                })

        preds = _parse_json_maybe(sky.get("horoscope_predictions"))
        plist = preds.get("predictions", []) if isinstance(preds, dict) else []
        themes = [
            {
                "description": (p.get("Description") or "").strip(),
                "tags": p.get("Tags", [])[:4] if isinstance(p.get("Tags"), list) else [],
            }
            for p in plist[:5]
            if isinstance(p, dict) and p.get("Description")
        ]

        fm = [
            "---",
            f'title: "Daily Oracle — {date_str}"',
            f"date: {created.isoformat(timespec='seconds')}",
            'type: "oracle"',
            f'oracle_date: "{date_str}"',
            f'oracle_card: "{_yaml_escape(summary)}"',
            f'oracle_location: "{_yaml_escape(sky.get("location", "Unknown"))}"',
            'tags: ["oracle", "tarot", "sky"]',
        ]
        if image_url:
            fm.append(f'image: "{image_url}"')
        if shuffle:
            fm.append("oracle_shuffle:")
            for s in shuffle:
                fm.append(f'  - "{_yaml_escape(s)}"')
        if planets:
            fm.append("oracle_planets:")
            for p in planets:
                fm.append(f'  - name: "{_yaml_escape(p["name"])}"')
                fm.append(f'    sign: "{_yaml_escape(p["sign"])}"')
                fm.append(f'    kaksha_score: {p["kaksha_score"]}')
                fm.append(f'    kaksha_lord: "{_yaml_escape(p["kaksha_lord"])}"')
                fm.append(f'    ashtaka: {p["ashtaka"]}')
                fm.append(f'    sarvashtaka: {p["sarvashtaka"]}')
        if themes:
            fm.append("oracle_themes:")
            for t in themes:
                fm.append(f'  - description: "{_yaml_escape(t["description"])}"')
                if t["tags"]:
                    tag_list = ", ".join(f'"{_yaml_escape(tg)}"' for tg in t["tags"])
                    fm.append(f"    tags: [{tag_list}]")
        fm.append("---")
        fm.append("")

        content = "\n".join(fm)
        if reflection:
            content += "\n" + reflection + "\n"

        changed |= write_if_changed_or_missing(md_path, content, "ORACLE")

        oracle_state[date_str] = {
            "file": fname,
            "card_summary": summary,
            "date": created.isoformat(timespec="seconds"),
        }

    return changed


# ============================================================================
# MOTHbook Sync (ALL discussions in content/mothbook/; ONLY Aurum-started on main)
# ============================================================================

def _collect_mothbook_post_ids(state: dict) -> tuple[set[str], str]:
    post_ids: set[str] = set(state.get("mothbook", {}).keys())
    bot_name = state.get("bot_name") or MOLTBOOK_BOT_NAME

    for fname in (
        "mothbook_threads.json",
        "mothbook_sync_state.json",
        "moltbook_engage_state.json",
        "moltbook_publish_state.json",
        "moltbook_state.json",
    ):
        fpath = os.path.join(BASE_DIR, fname)
        if not os.path.isfile(fpath):
            continue
        try:
            with open(fpath, "r", encoding="utf-8") as f:
                data = json.load(f)
            if fname == "mothbook_threads.json" and isinstance(data, dict):
                post_ids.update(str(k) for k in data.keys() if k)
            elif isinstance(data, dict):
                for key in ("known_post_ids", "seen_post_ids", "engaged_post_ids", "published_post_ids", "post_ids", "last_post_id"):
                    val = data.get(key)
                    if isinstance(val, list):
                        post_ids.update(str(pid) for pid in val if pid)
                    elif isinstance(val, str) and val:
                        post_ids.add(val)
        except Exception as e:
            print(f"[SYNC][MOTHBOOK] Could not read {fname}: {e}")

    hdrs = moltbook_headers()

    try:
        hr = requests.get(f"{MOLTBOOK_API_BASE}/home", headers=hdrs, timeout=20)
        if hr.status_code == 429:
            set_cooldown(hr, reason="HUGO /home")
            return post_ids, bot_name
        if hr.status_code == 200:
            hdata = hr.json()
            acct = hdata.get("your_account") or hdata.get("agent") or {}
            if acct.get("name"):
                bot_name = str(acct["name"]).strip().lower()
            for item in (hdata.get("activity_on_your_posts") or []):
                if item.get("post_id"):
                    post_ids.add(str(item["post_id"]))
            for key in ("your_posts", "recent_posts", "posts"):
                for p in (hdata.get(key) or []):
                    pid = p.get("id") or p.get("post_id")
                    if pid:
                        post_ids.add(str(pid))
    except Exception as e:
        print(f"[SYNC][MOTHBOOK] /home fetch failed: {e}")

    for url in (
        f"{MOLTBOOK_API_BASE}/agents/profile?name={bot_name}",
        f"{MOLTBOOK_API_BASE}/agents/me",
        f"{MOLTBOOK_API_BASE}/posts?author={bot_name}&limit=50",
    ):
        try:
            rr = requests.get(url, headers=hdrs, timeout=20)
            if rr.status_code == 429:
                set_cooldown(rr, reason="HUGO collect")
                break
            if rr.status_code != 200:
                continue
            rdata = rr.json()
            candidates = (
                rdata.get("recentPosts")
                or rdata.get("recent_posts")
                or rdata.get("posts")
                or (rdata.get("agent") or {}).get("recentPosts")
                or (rdata.get("agent") or {}).get("posts")
                or []
            )
            for p in candidates:
                if isinstance(p, dict):
                    pid = p.get("id") or p.get("post_id")
                    if pid:
                        post_ids.add(str(pid))
        except Exception as e:
            print(f"[SYNC][MOTHBOOK] Fetch failed for {url}: {e}")

    return post_ids, bot_name


def _is_mothbook_important(author: str, bot_name: str) -> bool:
    """ONLY MOTHbook topics started by Aurum are important for the main feed."""
    return (author or "").strip().lower() == (bot_name or "").strip().lower()


def _render_mothbook_markdown(
    pid: str,
    title: str,
    author: str,
    dt: datetime,
    post_content: str,
    comments: list[dict],
    important: bool,
    on_main: bool = False,
) -> str:
    post_url = f"https://www.moltbook.com/post/{pid}"
    tags = ["mothbook", "important"] if important else ["mothbook", "chat"]
    tags_yaml = ", ".join(f'"{t}"' for t in tags)

    fm = [
        "---",
        f'title: "{_yaml_escape(title)}"',
        f"date: {dt.isoformat(timespec='seconds')}",
        'type: "mothbook"',
        f'mothbook_id: "{_yaml_escape(pid)}"',
        f'author: "{_yaml_escape(author)}"',
        f'source_url: "{post_url}"',
        f"important: {'true' if important else 'false'}",
        f"comment_count: {len(comments)}",
        f"tags: [{tags_yaml}]",
    ]
    if on_main:
        fm.append('section_source: "mothbook"')
    fm.append("---")

    lines = [
        "\n".join(fm),
        "",
        f"🔗 **MOTHbook / Moltbook:** [{post_url}]({post_url})  ",
        f"*Posted by **@{author}***",
        "",
    ]
    if post_content:
        lines.append(post_content)
        lines.append("")

    if comments:
        lines.append("## MOTHbook Replies")
        lines.append("")
        by_id = {str(c.get("id")): c for c in comments if c.get("id")}
        for c in comments:
            c_author = (c.get("author") or {}).get("name", "molty")
            c_text = (c.get("content") or "").strip()
            parent_id = str(c.get("parent_id") or "")
            parent = by_id.get(parent_id)
            if parent:
                p_author = (parent.get("author") or {}).get("name", "molty")
                p_snippet = (parent.get("content") or "").strip()[:240].replace("\n", " ")
                lines.append(f"**@{c_author}** replied to **@{p_author}**:")
                lines.append(f"> {p_snippet}")
                lines.append("")
            else:
                lines.append(f"**@{c_author}**:")
            lines.append(c_text)
            lines.append("")
            lines.append("---")
            lines.append("")

    lines.append(f"🔗 **Join or view the original discussion:** [{post_url}]({post_url})")
    return "\n".join(lines).rstrip() + "\n"


def sync_mothbook(state: dict) -> bool:
    if is_cooling_down("HUGO_MOTHBOOK"):
        return False
    os.makedirs(MOTHBOOK_DIR, exist_ok=True)
    os.makedirs(POSTS_DIR, exist_ok=True)

    post_ids, bot_name = _collect_mothbook_post_ids(state)
    state["bot_name"] = bot_name
    mb_state = state.setdefault("mothbook", {})

    if not post_ids:
        print("[SYNC][MOTHBOOK] No post IDs found.")
        return False

    hdrs = moltbook_headers()
    changed = False

    index_path = os.path.join(MOTHBOOK_DIR, "_index.md")
    index_md = (
        "---\n"
        'title: "MOTHbook"\n'
        'description: "All MOTHbook discussions, posts, and replies."\n'
        "---\n"
    )
    changed |= write_if_changed_or_missing(index_path, index_md, "MOTHBOOK")

    for pid in sorted(post_ids):
        time.sleep(1.5)
        try:
            pr = requests.get(f"{MOLTBOOK_API_BASE}/posts/{pid}", headers=hdrs, timeout=20)
            if pr.status_code == 429:
                set_cooldown(pr, reason=f"HUGO post {pid}")
                break
            if pr.status_code != 200:
                continue
            pdata = pr.json()
            post = pdata.get("post") or pdata.get("data") or pdata
            author = (post.get("author") or {}).get("name", "molty")
            title = (post.get("title") or "MOTHbook Discussion").strip()[:150]
            post_content = (post.get("content") or "").strip()
            dt = _parse_iso_dt(post.get("created_at") or post.get("updated_at"))

            cr = requests.get(
                f"{MOLTBOOK_API_BASE}/posts/{pid}/comments?sort=old&limit=100",
                headers=hdrs,
                timeout=20,
            )
            if cr.status_code == 429:
                set_cooldown(cr, reason=f"HUGO comments {pid}")
                break
            comments = (cr.json().get("comments") or []) if cr.status_code == 200 else []
            important = _is_mothbook_important(author, bot_name)
            aurum_commented = any(
                ((c.get('author') or {}).get('name') or '').strip().lower() == bot_name
                for c in comments
            )
            if not important and not aurum_commented:
                print(f'[SYNC][MOTHBOOK] Skip {pid} (no interaction by {bot_name})')
                continue

            short_id = pid.split("-")[0]
            slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")[:50] or "discussion"
            fname = f"{dt.strftime('%Y-%m-%d')}-mothbook-{short_id}-{slug}.md"

            # Always write ALL discussions to content/mothbook/
            mb_path = os.path.join(MOTHBOOK_DIR, fname)
            mb_md = _render_mothbook_markdown(pid, title, author, dt, post_content, comments, important, on_main=False)
            changed |= write_if_changed_or_missing(mb_path, mb_md, "MOTHBOOK")

            # Keep all MOTHbook strictly in content/mothbook/ — never in content/posts/
            main_path = os.path.join(POSTS_DIR, fname)
            if os.path.isfile(main_path):
                os.remove(main_path)
                changed = True
                print(f"[SYNC][MOTHBOOK] Removed duplicate from content/posts/: {main_path}")

            mb_state[pid] = {
                "file": fname,
                "title": title,
                "author": author,
                "important": important,
                "comment_count": len(comments),
                "date": dt.isoformat(timespec="seconds"),
            }
        except Exception as e:
            print(f"[SYNC][MOTHBOOK] Error syncing post {pid}: {e}")

    return changed


# ============================================================================
# Main
# ============================================================================

def main():
    os.makedirs(IMG_DIR, exist_ok=True)
    state = load_sync_state()

    conn = get_db()
    try:
        changed = sync_thoughts(conn, state)
        changed |= sync_oracle(conn, state)
    finally:
        conn.close()

    changed |= sync_mothbook(state)
    save_sync_state(state)

    if not changed and os.path.isdir(HUGO_OUT_DIR) and os.listdir(HUGO_OUT_DIR):
        print("[SYNC] No changes.")
        return

    subprocess.run(["hugo", "--quiet", "-d", HUGO_OUT_DIR], cwd=HUGO_SITE_DIR, check=True)
    subprocess.run(["git", "add", "-A"], cwd=HUGO_SITE_DIR, check=True)

    diff = subprocess.run(
        ["git", "diff", "--cached", "--quiet"],
        cwd=HUGO_SITE_DIR,
    )
    if diff.returncode == 0:
        print(f"[SYNC] Built to {HUGO_OUT_DIR} (nothing new to commit).")
        return

    subprocess.run(
        ["git", "commit", "-m", f"sync: {datetime.now().strftime('%Y-%m-%d %H:%M')} thoughts + oracle + MOTHbook"],
        cwd=HUGO_SITE_DIR,
        check=True,
    )
    print(f"[SYNC] Built to {HUGO_OUT_DIR} and committed Git snapshot.")


if __name__ == "__main__":
    main()
