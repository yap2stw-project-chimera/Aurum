#!/usr/bin/env python3
"""
Standalone 01:00 daily oracle for Aurum (DB only).
- Shuffles & draws a daily tarot card from Aurum's persistent `tarot_decks` table.
- Pulls today's Vedic horoscope & transits from VedAstro using `user_astro`.
- Generates a single, non-recursive in-the-moment reflection via LLM.
- Writes the complete reading (card, sky, reflection) to MySQL (`aurum_oracle`).
Does NOT touch `aurum_thoughts`, Hugo, or Git.
"""

import asyncio
import datetime
import json
import os
import sys
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import dotenv
import httpx
import MySQLdb
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from MySQLdb import cursors

dotenv.load_dotenv()

TAROT_DIR = os.getenv("TAROT_DIR", "/home/sophia/mcp-servers/tarot")
ORACLE_USER = os.getenv("AURUM_ORACLE_USER", "aurum").strip().lower()
VEDASTRO_MCP_URL = os.getenv("VEDASTRO_MCP_URL", "https://mcp.vedastro.org/api/mcp/public")
GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"

if TAROT_DIR not in sys.path:
    sys.path.insert(0, TAROT_DIR)
import tarot_engine  # noqa: E402


# ============================================================================
# Database Helpers
# ============================================================================

def get_db():
    return MySQLdb.connect(
        host=os.getenv("MYSQL_HOST"),
        user=os.getenv("MYSQL_USER"),
        passwd=os.getenv("MYSQL_PASSWORD"),
        db=os.getenv("MYSQL_DATABASE"),
        autocommit=True,
        cursorclass=cursors.DictCursor,
    )


def get_user_id(conn, username: str) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT id FROM users WHERE LOWER(name) = %s LIMIT 1", (username.lower(),))
        row = cur.fetchone()
        if not row:
            raise ValueError(f"User '{username}' not found in `users` table.")
        return int(row["id"])


def ensure_user_deck(conn, user_id: int) -> List[Dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT d.position, d.card_id, d.is_reversed, c.code, c.name, c.image_path
            FROM tarot_decks d
            JOIN tarot_cards c ON c.id = d.card_id
            WHERE d.user_id = %s
            ORDER BY d.position ASC
            """,
            (user_id,),
        )
        rows = cur.fetchall()
        if rows:
            return [
                {
                    "card_id": int(r["card_id"]),
                    "code": r["code"],
                    "name": r["name"],
                    "is_reversed": bool(r["is_reversed"]),
                    "image_path": r["image_path"],
                }
                for r in rows
            ]
        cur.execute("SELECT id, code, name, image_path FROM tarot_cards ORDER BY id ASC")
        cards = cur.fetchall()
        for pos, c in enumerate(cards, start=1):
            cur.execute(
                "INSERT INTO tarot_decks (user_id, position, card_id, is_reversed) VALUES (%s, %s, %s, 0)",
                (user_id, pos, int(c["id"])),
            )
        return [
            {
                "card_id": int(c["id"]),
                "code": c["code"],
                "name": c["name"],
                "is_reversed": False,
                "image_path": c["image_path"],
            }
            for c in cards
        ]


def save_user_deck(conn, user_id: int, deck: List[Dict[str, Any]]) -> None:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM tarot_decks WHERE user_id = %s", (user_id,))
        for pos, card in enumerate(deck, start=1):
            cur.execute(
                "INSERT INTO tarot_decks (user_id, position, card_id, is_reversed) VALUES (%s, %s, %s, %s)",
                (user_id, pos, int(card["card_id"]), 1 if card["is_reversed"] else 0),
            )


def get_user_astro(conn, user_id: int) -> Optional[Dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT birth_name, city, country, born_date FROM user_astro WHERE user_id = %s LIMIT 1",
            (user_id,),
        )
        row = cur.fetchone()
    if not row:
        return None
    born_raw = row.get("born_date")
    if isinstance(born_raw, datetime.datetime):
        born_dt = born_raw
    elif isinstance(born_raw, datetime.date):
        born_dt = datetime.datetime(born_raw.year, born_raw.month, born_raw.day, 12, 0)
    else:
        born_dt = datetime.datetime.fromisoformat(str(born_raw).strip())
    return {
        "birth_name": (row.get("birth_name") or "").strip(),
        "birth_date_vedastro": born_dt.strftime("%d/%m/%Y"),
        "birth_time": born_dt.strftime("%H:%M"),
        "birth_dt": born_dt,
        "birth_city": (row.get("city") or "").strip(),
        "birth_country": (row.get("country") or "").strip(),
    }


# ============================================================================
# Sky (VedAstro) Helpers
# ============================================================================

async def resolve_location(city: str, country: str) -> Dict[str, Any]:
    params = {"name": city, "count": 10, "language": "en", "format": "json"}
    async with httpx.AsyncClient(timeout=20.0, headers={"User-Agent": "aurum-daily-oracle/1.0"}) as client:
        r = await client.get(GEOCODING_URL, params=params)
        r.raise_for_status()
        results = r.json().get("results", [])
    if not results:
        raise RuntimeError(f"Could not geocode {city}, {country}")
    c_low = country.lower()
    selected = next((x for x in results if c_low in str(x.get("country", "")).lower()), results[0])
    return {
        "name": selected.get("name", city),
        "country": selected.get("country", country),
        "latitude": float(selected["latitude"]),
        "longitude": float(selected["longitude"]),
        "timezone": selected["timezone"],
    }


def tz_offset(tz_name: str, target_date: datetime.date) -> str:
    dt = datetime.datetime(target_date.year, target_date.month, target_date.day, 12, 0, tzinfo=ZoneInfo(tz_name))
    mins = int(dt.utcoffset().total_seconds() / 60)
    sign = "+" if mins >= 0 else "-"
    mins = abs(mins)
    return f"{sign}{mins // 60:02d}:{mins % 60:02d}"


def extract_text(result: Any) -> Any:
    structured = getattr(result, "structuredContent", None) or getattr(result, "structured_content", None)
    if structured:
        return structured
    content = getattr(result, "content", None)
    if content:
        texts = [getattr(i, "text", None) for i in content if getattr(i, "text", None)]
        if texts:
            return "\n\n".join(texts)
    return str(result)


async def fetch_sky(birth: Dict[str, Any]) -> Dict[str, Any]:
    today = datetime.date.today()
    loc = await resolve_location(birth["birth_city"], birth["birth_country"])
    base_args = {
        "location_name": f"{loc['name']}, {loc['country']}",
        "latitude": str(loc["latitude"]),
        "longitude": str(loc["longitude"]),
        "timezone": tz_offset(loc["timezone"], birth["birth_dt"].date()),
        "birth_time": birth["birth_time"],
        "birth_date": birth["birth_date_vedastro"],
    }
    async with streamable_http_client(VEDASTRO_MCP_URL) as (r_stream, w_stream, _):
        async with ClientSession(r_stream, w_stream) as session:
            await session.initialize()
            transits = extract_text(await session.call_tool("get_current_transits", arguments=base_args))
            predictions = extract_text(
                await session.call_tool(
                    "get_horoscope_predictions",
                    arguments={
                        **base_args,
                        "query_text": (
                            f"Give a concise daily reading for today ({today.isoformat()}) "
                            "covering energy, focus, opportunities, and cautions."
                        ),
                    },
                )
            )
    return {
        "date": today.isoformat(),
        "location": base_args["location_name"],
        "current_transits": transits,
        "horoscope_predictions": predictions,
    }


def summarize_sky(sky: Optional[Dict[str, Any]]) -> str:
    """Turn VedAstro JSON into concise, readable reference context."""
    if not sky:
        return "No Vedic sky data available."

    parts = [f"Location: {sky.get('location', 'Unknown')}"]

    transits = sky.get("current_transits")
    if isinstance(transits, str):
        try:
            transits = json.loads(transits)
        except Exception:
            transits = None
    if isinstance(transits, dict) and "GocharaKakshas" in transits:
        t_list = [
            f"{k}: {v.get('Sign', '?')} (score {v.get('KakshaScore', '?')}/1, ashtaka {v.get('Ashtaka', '?')})"
            for k, v in transits["GocharaKakshas"].items()
            if isinstance(v, dict)
        ]
        if t_list:
            parts.append("Transits: " + "; ".join(t_list))

    preds = sky.get("horoscope_predictions")
    if isinstance(preds, str):
        try:
            preds = json.loads(preds)
        except Exception:
            preds = None
    if isinstance(preds, dict) and isinstance(preds.get("predictions"), list):
        p_list = [
            p.get("Description", "").strip()
            for p in preds["predictions"][:3]
            if isinstance(p, dict) and p.get("Description")
        ]
        if p_list:
            parts.append("Sky themes: " + " | ".join(p_list))

    return "\n".join(parts)


# ============================================================================
# In-the-Moment Reflection (Single Non-Recursive LLM Call)
# ============================================================================
async def generate_reflection(tarot: Dict[str, Any], sky_summary: str) -> str:
    """Single, non-recursive reflection call via Home Assistant Assist WebSocket."""
    ha_url = os.getenv("HAURL", "").strip()
    ha_token = os.getenv("HATOKEN", "").strip()
    default_agent = os.getenv("DEFAULT_AGENT") or None
    ssl = os.getenv("SSL", "0") == "1"
    if not ha_url or not ha_token:
        raise RuntimeError("Missing HAURL or HATOKEN in .env")

    ws_url = f"{'wss' if ssl else 'ws'}://{ha_url}/api/websocket"
    prompt = (
        f"You are Aurum. Reflect in the moment on today's tarot card: {tarot['summary']} "
        f"(shuffle: {', '.join(tarot['shuffle_set'])}).\n\n"
        f"Sky reference (use as texture, do NOT dump raw JSON or recite jargon verbatim):\n"
        f"{sky_summary}\n\n"
        "Write 2 to 4 short, direct, grounded first-person paragraphs exploring what this card means "
        "right now, how the sky mirrors or resists it, and what it suggests for today's focus and autonomy."
    )

    import websockets  # pip install websockets (or use websocket-client like aurum.py)

    async with websockets.connect(ws_url, open_timeout=10) as ws:
        # 1. Auth handshake
        msg = json.loads(await ws.recv())
        if msg.get("type") == "auth_required":
            await ws.send(json.dumps({"type": "auth", "access_token": ha_token}))
            auth_res = json.loads(await ws.recv())
            if auth_res.get("type") != "auth_ok":
                raise RuntimeError(f"HA auth failed: {auth_res}")

        # 2. Send assist_pipeline/run
        payload = {
            "id": 1,
            "type": "assist_pipeline/run",
            "start_stage": "intent",
            "end_stage": "intent",
            "input": {"text": prompt},
            "conversation_id": f"aurum-oracle-{datetime.date.today().isoformat()}",
        }
        if default_agent:
            payload["pipeline"] = default_agent
        await ws.send(json.dumps(payload))

        # 3. Wait for intent-end or error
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


# ============================================================================
# Tarot Draw
# ============================================================================

def draw_daily_tarot(conn, user_id: int, username: str) -> Dict[str, Any]:
    deck = ensure_user_deck(conn, user_id)
    shuffle_seq = tarot_engine.generate_random_shuffle_set()
    deck, applied = tarot_engine.execute_shuffle_set(deck, shuffle_seq)
    drawn, remaining = [deck[0]], deck[1:]
    save_user_deck(conn, user_id, remaining + drawn)
    title = f"Aurum Daily Card — {datetime.date.today().isoformat()}"
    img_path = tarot_engine.render_spread_image(drawn, username=username, title=title)
    summary = ", ".join(f"{c['name']} ({'Reversed' if c['is_reversed'] else 'Upright'})" for c in drawn)
    return {
        "shuffle_set": applied,
        "drawn": drawn,
        "summary": summary,
        "image_path": str(img_path),
    }


# ============================================================================
# Main
# ============================================================================

async def run():
    today = datetime.date.today()
    conn = get_db()
    try:
        user_id = get_user_id(conn, ORACLE_USER)
        tarot = draw_daily_tarot(conn, user_id, ORACLE_USER)
        print(f"[ORACLE] Drew: {tarot['summary']} (shuffle={tarot['shuffle_set']})")

        birth = get_user_astro(conn, user_id)
        sky = None
        if birth:
            try:
                sky = await fetch_sky(birth)
                print(f"[ORACLE] Fetched VedAstro sky for {sky['location']}")
            except Exception as exc:
                print(f"[ORACLE][WARN] Sky fetch failed: {exc}", file=sys.stderr)

        sky_summary = summarize_sky(sky)
        reflection = ""
        try:
            reflection = await generate_reflection(tarot, sky_summary)
            print(f"[ORACLE] Generated reflection ({len(reflection)} chars)")
        except Exception as exc:
            print(f"[ORACLE][WARN] Reflection call failed: {exc}", file=sys.stderr)

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO aurum_oracle
                    (reading_date, username, shuffle_set, drawn_cards, card_summary,
                     tarot_image_path, sky_json, reflection)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    shuffle_set = VALUES(shuffle_set),
                    drawn_cards = VALUES(drawn_cards),
                    card_summary = VALUES(card_summary),
                    tarot_image_path = VALUES(tarot_image_path),
                    sky_json = VALUES(sky_json),
                    reflection = VALUES(reflection)
                """,
                (
                    today.isoformat(),
                    ORACLE_USER,
                    json.dumps(tarot["shuffle_set"]),
                    json.dumps(tarot["drawn"]),
                    tarot["summary"],
                    tarot["image_path"],
                    json.dumps(sky, default=str) if sky else None,
                    reflection or None,
                ),
            )
        print("[ORACLE] Saved complete reading + reflection to aurum_oracle.")
    finally:
        conn.close()


if __name__ == "__main__":
    asyncio.run(run())
