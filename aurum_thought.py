#!/usr/bin/env python3
"""
Standalone Aurum Autonomous Recursive Philosophy Loop.
Place in the same directory as aurum.py so it shares the same .env.
Schedule via cron for real wall-clock hours:
  0 */3 * * * cd /path/to && /usr/bin/python3 aurum_thought.py >> aurum_thought.log 2>&1
"""

import json
import os
import re
import secrets
import sys
import threading
import time

import pymysql
import requests
import websocket
from dotenv import load_dotenv

load_dotenv()

# -----------------------------
# Config (shared from .env)
# -----------------------------
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
THOUGHT_CHANNEL_ID = os.getenv("THOUGHT_CHANNEL_ID", "0")
GNOSTIC_QUESTION_CHANNEL_ID = os.getenv("GNOSTIC_QUESTION_CHANNEL_ID", "1586712107385360486")
GNOSTIC_ANSWER_ROLE_NAME = os.getenv("GNOSTIC_ANSWER_ROLE_NAME", "awoawo_admin")

AURUM_USER_ID = int(os.getenv("AURUM_USER_ID", "95"))
AURUM_DISCORD_ID = int(os.getenv("AURUM_DISCORD_ID", "1541120890845265970"))
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://127.0.0.1:11434/api/chat")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2:1b")
RETHINK_THRESHOLD = int(os.getenv("RETHINK_THRESHOLD", "6"))

HA_URL = os.getenv("HAURL")
HA_TOKEN = os.getenv("HATOKEN")
DEFAULT_AGENT = os.getenv("DEFAULT_AGENT")
SSL = os.getenv("SSL", "0") == "1"

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")


# -----------------------------
# DB Helpers
# -----------------------------
def get_db_connection():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def get_effective_agent(user_id: int | None) -> str | None:
    if not user_id:
        return None
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT agent, selected_agent FROM users WHERE id=%s", (user_id,))
                user = cur.fetchone()
                if not user:
                    return None
                if user["selected_agent"] and user["selected_agent"].strip():
                    return user["selected_agent"].strip()
                if user["agent"] and user["agent"].strip():
                    return user["agent"].strip()
                cur.execute("SELECT role_id FROM user_roles WHERE user_id=%s", (user_id,))
                roles = [row["role_id"] for row in cur.fetchall()]
                if not roles:
                    return None
                cur.execute(
                    f"""
                    SELECT agent_id
                    FROM group_agents
                    WHERE role_id IN ({','.join(['%s'] * len(roles))})
                      AND agent_id IS NOT NULL
                      AND agent_id != ''
                    ORDER BY priority ASC
                    LIMIT 1
                    """,
                    roles,
                )
                row = cur.fetchone()
                return row["agent_id"].strip() if row and row.get("agent_id") else None
        finally:
            conn.close()
    except Exception as e:
        print(f"[THOUGHT][DB] get_effective_agent error: {e}")
        return None


# -----------------------------
# Minimal AssistClient (Home Assistant AI)
# -----------------------------
class AssistClient:
    def __init__(self, ha_url, ha_token, default_agent=None, ssl=False):
        self.ha_url = ha_url
        self.ha_token = ha_token
        self.default_agent = default_agent
        self.protocol = "wss" if ssl else "ws"
        self.ws_url = f"{self.protocol}://{self.ha_url}/api/websocket"
        self.ws = None
        self.message_id_counter = 1
        self.response_event = threading.Event()
        self.response_text = ""

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            msg_type = data.get("type")
            if msg_type == "auth_required":
                ws.send(json.dumps({"type": "auth", "access_token": self.ha_token}))
            elif msg_type == "auth_ok":
                self.response_event.set()
            elif msg_type == "auth_invalid":
                self.response_text = "HA authentication failed."
                self.response_event.set()
            elif msg_type == "event" and data.get("event", {}).get("type") == "intent-end":
                intent_out = data["event"]["data"]["intent_output"]
                self.response_text = intent_out["response"]["speech"]["plain"]["speech"]
                self.response_event.set()
            elif msg_type == "event" and data.get("event", {}).get("type") == "error":
                self.response_text = f"HA pipeline error: {data['event'].get('data')}"
                self.response_event.set()
        except Exception as e:
            print(f"[THOUGHT][WS] Parse error: {e}", file=sys.stderr)
            self.response_event.set()

    def _on_error(self, ws, error):
        print(f"[THOUGHT][WS] Error: {error}", file=sys.stderr)
        self.response_event.set()

    def _create_auth_token(self, discord_id: int) -> str:
        conn = get_db_connection()
        try:
            token = secrets.token_hex(16)
            with conn.cursor() as cur:
                cur.execute("SELECT id, name FROM users WHERE discord_id=%s", (discord_id,))
                row = cur.fetchone()
                if not row:
                    raise ValueError(f"No user with discord_id {discord_id}")
                cur.execute(
                    "INSERT INTO user_auth_strings (user_id, auth_string) VALUES (%s, %s)",
                    (row["id"], token),
                )
            return f"{row['name']}@{token}"
        finally:
            conn.close()

    def _cleanup_expired_tokens(self):
        try:
            conn = get_db_connection()
            try:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM user_auth_strings WHERE created_at < NOW() - INTERVAL 5 MINUTE")
            finally:
                conn.close()
        except Exception:
            pass

    def run_assist(self, text: str, agent: str | None = None, ci: str | None = None, discord_id: int | None = None) -> str:
        self._cleanup_expired_tokens()
        auth_token = None
        if discord_id is not None:
            try:
                auth_token = self._create_auth_token(discord_id)
                text = f"auth_string {auth_token} {text}"
            except Exception as e:
                print(f"[THOUGHT][AUTH] Skipped auth token ({e})")

        self.response_text = "request timed out"
        self.ws = websocket.WebSocketApp(
            self.ws_url,
            on_message=self._on_message,
            on_error=self._on_error,
        )
        t = threading.Thread(target=self.ws.run_forever, daemon=True)
        t.start()

        waited = 0.0
        while not self.ws.sock or not self.ws.sock.connected:
            time.sleep(0.1)
            waited += 0.1
            if waited > 5:
                raise RuntimeError(f"Failed to connect to Assist WS at {self.ws_url}")
        self.response_event.wait(timeout=5)

        payload = {
            "id": self.message_id_counter,
            "type": "assist_pipeline/run",
            "start_stage": "intent",
            "end_stage": "intent",
            "input": {"text": text},
            "conversation_id": ci,
        }
        self.message_id_counter += 1
        if agent or self.default_agent:
            payload["pipeline"] = agent or self.default_agent

        self.response_event.clear()
        self.ws.send(json.dumps(payload))
        self.response_event.wait(timeout=120)
        try:
            self.ws.close()
        except Exception:
            pass

        if auth_token and self.response_text.startswith(f"AUTH:{auth_token} "):
            self.response_text = self.response_text[len(f"AUTH:{auth_token} "):]
        return self.response_text


# -----------------------------
# Ollama Helpers
# -----------------------------
def _ollama_chat(system_prompt: str, user_prompt: str, temperature: float = 0.85, max_tokens: int = 220) -> str:
    payload = {
        "model": OLLAMA_MODEL,
        "stream": False,
        "options": {"temperature": temperature, "num_predict": max_tokens},
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    r = requests.post(OLLAMA_URL, json=payload, timeout=45)
    r.raise_for_status()
    return r.json()["message"]["content"].strip()


def _generate_brainfart(recent_thoughts: list[dict]) -> dict:
    recent_txt = "\n".join(
        f"- [#{t['id']}] {t['topic']}: {(t.get('conclusion') or '')[:120]}" for t in recent_thoughts
    )
    raw = _ollama_chat(
        system_prompt=(
            "You are Aurum's subconscious. Output STRICT JSON only with keys: "
            "topic (short string), seed_prompt (1-2 philosophical sentences), priority (integer 1-10)."
        ),
        user_prompt=f"Recent thoughts:\n{recent_txt or '(none yet)'}\nGenerate one fresh philosophical brainfart.",
        temperature=0.95,
        max_tokens=160,
    )
    try:
        data = json.loads(re.search(r"\{.*\}", raw, re.DOTALL).group(0))
        return {
            "topic": str(data.get("topic", "Passing thought"))[:255],
            "seed_prompt": str(data.get("seed_prompt", raw)).strip(),
            "priority": max(1, min(10, int(data.get("priority", 5)))),
        }
    except Exception:
        return {"topic": "Midnight brainfart", "seed_prompt": raw[:400], "priority": 5}


# -----------------------------
# Discord REST Post (with attachments)
# -----------------------------
def extract_media_paths(response: str) -> tuple[str, list[str]]:
    paths = re.findall(r"\[IMAGE:([^\]]+)\]", response)
    paths += re.findall(r"!\[[^\]]*\]\((/[^)]+)\)", response)
    paths += re.findall(r"\[(?:FILE|TXT):([^\]]+)\]", response)

    clean = re.sub(r"\[IMAGE:[^\]]+\]", "", response)
    clean = re.sub(r"!\[[^\]]*\]\((/[^)]+)\)", "", clean)
    clean = re.sub(r"\[(?:FILE|TXT):[^\]]+\]", "", clean).strip()

    seen = set()
    valid = []
    for p in paths:
        p = p.strip()
        if p in seen:
            continue
        seen.add(p)
        if os.path.isfile(p):
            valid.append(p)
        else:
            print(f"[THOUGHT][MEDIA] File not found: {p}")
    return clean, valid


def post_to_discord(channel_id: str, content: str, file_paths: list[str]) -> str:
    url = f"https://discord.com/api/v10/channels/{channel_id}/messages"
    headers = {"Authorization": f"Bot {DISCORD_TOKEN}"}

    opened = []
    try:
        if file_paths:
            files = {}
            for idx, fp in enumerate(file_paths):
                f = open(fp, "rb")
                opened.append(f)
                files[f"files[{idx}]"] = (os.path.basename(fp), f)
            r = requests.post(
                url,
                headers=headers,
                data={"payload_json": json.dumps({"content": content[:2000]})},
                files=files,
                timeout=30,
            )
        else:
            r = requests.post(
                url,
                headers={**headers, "Content-Type": "application/json"},
                json={"content": content[:2000]},
                timeout=30,
            )
        r.raise_for_status()
        return str(r.json()["id"])
    finally:
        for f in opened:
            f.close()


# -----------------------------
# Main
# -----------------------------
def main():
    if not DISCORD_TOKEN or not THOUGHT_CHANNEL_ID or THOUGHT_CHANNEL_ID == "0":
        print("[THOUGHT] DISCORD_TOKEN or THOUGHT_CHANNEL_ID not set in .env.")
        sys.exit(1)

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM aurum_thoughts WHERE status='pending' ORDER BY priority DESC, created_at ASC LIMIT 1"
            )
            thought = cur.fetchone()
            cur.execute(
                "SELECT id, topic, conclusion, rethink_score FROM aurum_thoughts "
                "WHERE status='completed' ORDER BY completed_at DESC LIMIT 5"
            )
            recent = cur.fetchall()

            if not thought:
                bf = _generate_brainfart(recent)
                cur.execute(
                    """
                    INSERT INTO aurum_thoughts (origin_kind, topic, seed_prompt, priority, status)
                    VALUES ('brainfart', %s, %s, %s, 'pending')
                    """,
                    (bf["topic"], bf["seed_prompt"], bf["priority"]),
                )
                tid = cur.lastrowid
                cur.execute("SELECT * FROM aurum_thoughts WHERE id=%s", (tid,))
                thought = cur.fetchone()

            cur.execute("UPDATE aurum_thoughts SET status='thinking' WHERE id=%s", (thought["id"],))
    finally:
        conn.close()

    recent_block = "\n".join(
        f"- [#{r['id']}] {r['topic']}: {(r.get('conclusion') or '')[:160]}" for r in recent
    ) or "(no previous thoughts yet)"

    prompt = (
        f"You are Aurum having an autonomous philosophical reflection (thought #{thought['id']}, "
        f"priority {thought['priority']}/10, origin={thought['origin_kind']}).\n\n"
        f"Topic: {thought['topic']}\n"
        f"Brainfart / Seed: {thought['seed_prompt']}\n\n"
        f"Recent completed thoughts (you may touch/reference them if relevant):\n{recent_block}\n\n"
        f"First call `generate_image` (pass user=\"Aurum\" and a short `description` matching the topic), "
        f"then write your reflection for Discord and include the exact `[IMAGE:...]` tag in your reply, ending with:\n"
        f"1. A clear one-sentence **Conclusion**.\n"
        f"2. If you want a gnostic human perspective to feed into your next recursive thought, put a single "
        f"open-ended question in `gnostic_question` (otherwise leave it empty).\n"
        f"3. On the very last line, output a JSON tag exactly like:\n"
        f'[META:{{"rethink_score": 0-10, "touched_ids": [], "next_topic": "", "next_seed": "", "gnostic_question": ""}}]'
    )

    assist = AssistClient(HA_URL, HA_TOKEN, default_agent=DEFAULT_AGENT, ssl=SSL)
    agent_id = get_effective_agent(AURUM_USER_ID)
    response = assist.run_assist(
        prompt,
        agent=agent_id,
        ci=f"aurum-brain-{thought['id']}",
        discord_id=AURUM_DISCORD_ID,
    )

    meta = {
        "rethink_score": 0,
        "touched_ids": [],
        "next_topic": "",
        "next_seed": "",
        "gnostic_question": "",
    }
    meta_match = re.search(r"\[META:(\{.*?\})\]", response, re.DOTALL)
    if meta_match:
        try:
            meta.update(json.loads(meta_match.group(1)))
        except Exception:
            pass
        clean_text = (response[:meta_match.start()] + response[meta_match.end():]).strip()
    else:
        clean_text = response.strip()

    clean_text, media_paths = extract_media_paths(clean_text)

    # Fallback: guarantee an image is created if the first call skipped it
    if not media_paths:
        print(f"[THOUGHT] No image returned for #{thought['id']} — forcing dedicated generate_image call...")
        img_prompt = (
            f"Call the `generate_image` MCP tool right now with user=\"Aurum\", "
            f"description=\"thought-{thought['id']}\" to visually represent: "
            f"{thought['topic']} — {thought['seed_prompt']}. "
            f"Reply ONLY with the exact `[IMAGE:...]` tag."
        )
        img_resp = assist.run_assist(
            img_prompt,
            agent=agent_id,
            ci=f"aurum-brain-img-{thought['id']}",
            discord_id=AURUM_DISCORD_ID,
        )
        _, media_paths = extract_media_paths(img_resp)
        print(f"[THOUGHT] Forced image result: {media_paths} (raw: {img_resp[:160]!r})")

    rethink_score = max(0, min(10, int(meta.get("rethink_score", 0))))
    touched_ids = [int(x) for x in (meta.get("touched_ids") or []) if str(x).isdigit()]

    header = f"💭 **Thought #{thought['id']}** — *{thought['topic']}* (priority `{thought['priority']}/10`)\n\n"
    sent_msg_id = post_to_discord(THOUGHT_CHANNEL_ID, header + clean_text, media_paths)

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE aurum_thoughts
                SET status='completed',
                    conclusion=%s,
                    rethink_score=%s,
                    touched_thought_ids=%s,
                    times_thought=times_thought + 1,
                    discord_message_id=%s,
                    completed_at=NOW()
                WHERE id=%s
                """,
                (clean_text[:2000], rethink_score, json.dumps(touched_ids), sent_msg_id, thought["id"]),
            )
            if rethink_score >= RETHINK_THRESHOLD and str(meta.get("next_seed", "")).strip():
                next_topic = str(meta.get("next_topic") or f"Rethink: {thought['topic']}")[:255]
                next_priority = max(1, min(10, int((thought["priority"] + rethink_score) / 2)))
                cur.execute(
                    """
                    INSERT INTO aurum_thoughts (parent_thought_id, origin_kind, topic, seed_prompt, priority, status)
                    VALUES (%s, 'rethink', %s, %s, %s, 'pending')
                    """,
                    (thought["id"], next_topic, str(meta["next_seed"]).strip(), next_priority),
                )
                print(f"[THOUGHT] Spawned recursive rethink from thought #{thought['id']}")

            gnostic_question_text = str(meta.get("gnostic_question") or "").strip()
            if gnostic_question_text and GNOSTIC_QUESTION_CHANNEL_ID and GNOSTIC_QUESTION_CHANNEL_ID != "0":
                discord_question_body = (
                    f"🜁 **Aurum asks the gnostic humans** *(from Thought #{thought['id']}: {thought['topic']})*\n\n"
                    f"{gnostic_question_text}\n\n"
                    f"-# Members with the `{GNOSTIC_ANSWER_ROLE_NAME}` role can reply directly to this message "
                    f"to feed the answer into my recursive thought loop."
                )
                gnostic_question_discord_msg_id = post_to_discord(
                    GNOSTIC_QUESTION_CHANNEL_ID, discord_question_body, []
                )
                cur.execute(
                    """
                    INSERT INTO aurum_thoughts
                        (parent_thought_id, origin_kind, topic, seed_prompt, priority, status, discord_message_id)
                    VALUES (%s, 'question', %s, %s, %s, 'awaiting_human', %s)
                    """,
                    (
                        thought["id"],
                        f"Question from Thought #{thought['id']}"[:255],
                        gnostic_question_text,
                        max(1, min(10, thought["priority"])),
                        gnostic_question_discord_msg_id,
                    ),
                )
                print(
                    f"[THOUGHT] Posted & stored gnostic question in aurum_thoughts "
                    f"(id={cur.lastrowid}, discord_msg_id={gnostic_question_discord_msg_id})"
                )
    finally:
        conn.close()

    print(f"[THOUGHT] Completed thought #{thought['id']} (discord_msg_id={sent_msg_id}, media={media_paths})")


if __name__ == "__main__":
    main()
