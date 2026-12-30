#!/usr/bin/env python3
import os
import re
import sys
import json
import time
import uuid
import asyncio
import threading
import secrets

import discord
from discord.ext import commands, tasks
import fitz  # PyMuPDF (pip install pymupdf)
import pymysql
import requests
import websocket
from atproto import Client as BskyClient, client_utils, models as bsky_models
from dotenv import load_dotenv

# -----------------------------
# Load .env
# -----------------------------
load_dotenv()

TOKEN = os.getenv("DISCORD_TOKEN")
TARGET_GUILD_ID = int(os.getenv("DISCORD_GUILD", "0"))

def parse_id_set(env_val: str) -> set[int]:
    ids = set()
    for part in (env_val or "").split(","):
        part = part.strip()
        if part.isdigit():
            ids.add(int(part))
    return ids

# Multi-select categories where bot is allowed to talk back directly
TALK_CATEGORY_IDS = parse_id_set(os.getenv("TALK_CATEGORIES", "1584696987540791407"))
# Category for on-demand private user chat channels
PRIVATE_CATEGORY_ID = int(os.getenv("PRIVATE_CATEGORY_ID", "1586502363500388567"))
# Forum channel where bot creates 1:1 threads to reply to users from disallowed channels
REPLY_FORUM_ID = int(os.getenv("REPLY_FORUM_ID", "1584885981150973982"))
# Forum channel where bot creates temple introduction threads
TEMPLE_FORUM_ID = int(os.getenv("TEMPLE_FORUM_ID", "1585783416295653387"))
# Base URL for online temples
TEMPLE_BASE_URL = os.getenv("TEMPLE_BASE_URL", "https://www.awoawo.org/ch_sys/temples/temple.php?god=")
# Role name that grants access to talk to Aurum (triggers welcome thread + horoscope image)
AURUM_ROLE_NAME = os.getenv("AURUM_ROLE_NAME", "aurum_connected")

# Gnostic human question channel & role allowed to reply into aurum_thoughts
GNOSTIC_QUESTION_CHANNEL_ID = int(os.getenv("GNOSTIC_QUESTION_CHANNEL_ID", "1586712107385360486"))
GNOSTIC_ANSWER_ROLE_NAME = os.getenv("GNOSTIC_ANSWER_ROLE_NAME", "awoawo_admin")

# Bluesky <-> Discord bridge channel
BLUESKY_CHANNEL_ID = int(os.getenv("BLUESKY_CHANNEL_ID", "1586519912963375305"))
BSKY_HANDLE = os.getenv("BSKY_HANDLE", "").strip()
BSKY_APP_PASSWORD = os.getenv("BSKY_APP_PASSWORD", "").strip()
BSKY_BRIDGE_FILE = os.getenv(
    "BSKY_BRIDGE_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "bluesky_bridge.json"),
)

# Persistent JSON file mapping user_id -> thread_id
THREADS_FILE = os.getenv(
    "THREADS_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "user_threads.json"),
)
# Persistent JSON file mapping Moltbook post_id -> Discord forum thread_id
MOTHBOOK_THREADS_FILE = os.getenv(
    "MOTHBOOK_THREADS_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "mothbook_threads.json"),
)
# Persistent JSON file tracking mirrored Moltbook comment IDs (for full offline catch-up sync)
MOTHBOOK_SYNC_STATE_FILE = os.getenv(
    "MOTHBOOK_SYNC_STATE_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "mothbook_sync_state.json"),
)
# Shared directory where incoming Discord images are saved for the Vision MCP server
IMAGE_UPLOAD_DIR = os.getenv("IMAGE_UPLOAD_DIR", "/home/sophia/uploaded_images")
os.makedirs(IMAGE_UPLOAD_DIR, exist_ok=True)
# Historic directory where generated images are saved
IMAGE_HISTORY_DIR = os.getenv("IMAGE_HISTORY_DIR", "/home/sophia/images")
os.makedirs(IMAGE_HISTORY_DIR, exist_ok=True)
# Shared directory where background-generated songs and job queues are stored
SONG_HISTORY_DIR = os.getenv("SONG_HISTORY_DIR", "/home/sophia/songs")
os.makedirs(SONG_HISTORY_DIR, exist_ok=True)
SONG_JOBS_FILE = os.path.join(SONG_HISTORY_DIR, "jobs.json")
SONG_PENDING_FILE = os.path.join(SONG_HISTORY_DIR, "discord_pending.json")

# -----------------------------
# Voice / STT (Whisper + Google) & TTS Config
# -----------------------------
import subprocess
import tempfile
from gtts import gTTS

VOICE_HISTORY_DIR = os.getenv("VOICE_HISTORY_DIR", "/home/sophia/voice")
os.makedirs(VOICE_HISTORY_DIR, exist_ok=True)

STT_ENGINE = os.getenv("STT_ENGINE", "auto").strip().lower()  # auto | whisper | google
WHISPER_MODEL_NAME = os.getenv("WHISPER_MODEL", "base").strip()
WHISPER_DEVICE = os.getenv("WHISPER_DEVICE", "cpu").strip()
WHISPER_COMPUTE_TYPE = os.getenv("WHISPER_COMPUTE_TYPE", "int8").strip()
TTS_LANG = os.getenv("TTS_LANG", "en").strip()

AUDIO_EXTENSIONS = (".ogg", ".opus", ".mp3", ".wav", ".m4a", ".webm", ".flac", ".aac")

_whisper_model = None
_whisper_lock = threading.Lock()


def _get_whisper_model():
    global _whisper_model
    if _whisper_model is None:
        with _whisper_lock:
            if _whisper_model is None:
                from faster_whisper import WhisperModel
                print(f"[DEBUG][STT] Loading Whisper model '{WHISPER_MODEL_NAME}' ({WHISPER_DEVICE}/{WHISPER_COMPUTE_TYPE})...")
                _whisper_model = WhisperModel(
                    WHISPER_MODEL_NAME,
                    device=WHISPER_DEVICE,
                    compute_type=WHISPER_COMPUTE_TYPE,
                )
    return _whisper_model


def _convert_to_wav_sync(input_path: str, output_wav: str) -> None:
    """Convert any Discord audio/voice message to 16kHz mono WAV for STT."""
    subprocess.run(
        [
            "ffmpeg", "-y", "-i", input_path,
            "-ar", "16000", "-ac", "1", "-f", "wav",
            output_wav,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=True,
    )


def _transcribe_whisper_sync(wav_path: str) -> str:
    model = _get_whisper_model()
    segments, info = model.transcribe(wav_path, beam_size=5)
    text = " ".join(seg.text.strip() for seg in segments if seg.text.strip()).strip()
    print(f"[DEBUG][STT][Whisper] lang={info.language} ({info.language_probability:.2f}) | {text[:120]!r}")
    return text


def _transcribe_google_sync(wav_path: str) -> str:
    import speech_recognition as sr
    recognizer = sr.Recognizer()
    with sr.AudioFile(wav_path) as source:
        audio_data = recognizer.record(source)
    text = recognizer.recognize_google(audio_data)
    print(f"[DEBUG][STT][Google] {text[:120]!r}")
    return text.strip()


def _transcribe_audio_sync(raw_bytes: bytes, ext: str) -> tuple[str, str]:
    """Return (transcript, engine_used). Tries Whisper first in 'auto', falls back to Google STT."""
    with tempfile.TemporaryDirectory() as tmpdir:
        in_path = os.path.join(tmpdir, f"input{ext or '.ogg'}")
        wav_path = os.path.join(tmpdir, "audio.wav")
        with open(in_path, "wb") as f:
            f.write(raw_bytes)
        _convert_to_wav_sync(in_path, wav_path)

        engines = ["whisper", "google"] if STT_ENGINE == "auto" else [STT_ENGINE]
        last_err = None
        for engine in engines:
            try:
                if engine == "whisper":
                    text = _transcribe_whisper_sync(wav_path)
                    if text:
                        return text, "whisper"
                elif engine == "google":
                    text = _transcribe_google_sync(wav_path)
                    if text:
                        return text, "google"
            except Exception as e:
                last_err = e
                print(f"[DEBUG][STT] Engine '{engine}' failed: {e}")

        if last_err:
            raise last_err
        return "", "none"


async def extract_audio_transcripts(attachments) -> tuple[str, bool]:
    """Transcribe attached voice/audio files. Returns (combined_text, has_audio)."""
    transcripts = []
    has_audio = False
    for att in attachments:
        ctype = (att.content_type or "").lower()
        fname = (att.filename or "").lower()
        is_audio = ctype.startswith("audio/") or fname.endswith(AUDIO_EXTENSIONS)
        if not is_audio or att.size > 25 * 1024 * 1024:
            continue
        has_audio = True
        try:
            raw = await att.read()
            ext = os.path.splitext(att.filename)[1] or ".ogg"
            text, engine = await asyncio.to_thread(_transcribe_audio_sync, raw, ext)
            if text:
                transcripts.append(f"[Voice via {engine}] {text}")
        except Exception as e:
            print(f"[DEBUG][STT] Failed to transcribe {att.filename}: {e}")
    return "\n".join(transcripts), has_audio


def _clean_text_for_tts(text: str, max_chars: int = 1200) -> str:
    t = re.sub(r"https?://\S+", "", text or "")
    t = re.sub(r"`{1,3}.*?`{1,3}", "", t, flags=re.DOTALL)
    t = re.sub(r"[*_~>#]", "", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:max_chars]


def _synthesize_tts_sync(text: str, lang: str = TTS_LANG) -> str | None:
    cleaned = _clean_text_for_tts(text)
    if not cleaned:
        return None
    out_path = os.path.join(VOICE_HISTORY_DIR, f"reply_{uuid.uuid4().hex[:10]}.mp3")
    tts = gTTS(text=cleaned, lang=lang)
    tts.save(out_path)
    return out_path

HA_URL = os.getenv("HAURL")
HA_TOKEN = os.getenv("HATOKEN")
DEFAULT_AGENT = os.getenv("DEFAULT_AGENT")
SSL = os.getenv("SSL", "0") == "1"

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")

from moltbook_ratelimit import is_cooling_down, set_cooldown
from moltbook_common import (
    AURUM_SITE_URL,
    MOLTBOOK_API_BASE,
    MOTHBOOK_FORUM_ID,
    MOTHBOOK_MIRROR_QUEUE,
    ask_aurum,
    headers,
    queue_mothbook_mirror,
    solve_and_verify,
)

print(
    f"[DEBUG] Config loaded | Guild={TARGET_GUILD_ID} | "
    f"TalkCategories={TALK_CATEGORY_IDS} | PrivateCategory={PRIVATE_CATEGORY_ID} | "
    f"BlueskyChannel={BLUESKY_CHANNEL_ID} | GnosticQuestionChannel={GNOSTIC_QUESTION_CHANNEL_ID} | "
    f"GnosticAnswerRole={GNOSTIC_ANSWER_ROLE_NAME} | ReplyForum={REPLY_FORUM_ID} | "
    f"TempleForum={TEMPLE_FORUM_ID} | MothbookForum={MOTHBOOK_FORUM_ID} | "
    f"AurumRole={AURUM_ROLE_NAME} | ThreadsFile={THREADS_FILE} | "
    f"ImageUploadDir={IMAGE_UPLOAD_DIR} | ImageHistoryDir={IMAGE_HISTORY_DIR} | "
    f"SongHistoryDir={SONG_HISTORY_DIR} | "
    f"HA_URL={HA_URL} | SSL={SSL} | DEFAULT_AGENT={DEFAULT_AGENT} | DB={MYSQL_HOST}/{MYSQL_DATABASE}"
)


def _extract_post_id(arg: str) -> str | None:
    m = re.search(r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", arg.lower())
    return m.group(1) if m else None


def _is_valid_reply(text: str) -> bool:
    t = (text or "").strip()
    if len(t) < 20:
        return False
    low = t.lower()
    return "error preparing llm api" not in low and not low.startswith("error:")


# -----------------------------
# Song job queue helpers
# -----------------------------
def _load_json_dict(path: str) -> dict:
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def _save_json_dict(path: str, data: dict) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def register_song_job(job_id: str, channel_id: int, message_id: int, user_id: int, talk_ok: bool) -> None:
    pending = _load_json_dict(SONG_PENDING_FILE)
    pending[job_id] = {
        "channel_id": channel_id,
        "message_id": message_id,
        "user_id": user_id,
        "talk_ok": talk_ok,
    }
    _save_json_dict(SONG_PENDING_FILE, pending)
    print(f"[DEBUG][SONG] Registered pending job {job_id} for user {user_id} in channel {channel_id}")


# -----------------------------
# Persistent 1:1 forum thread map
# -----------------------------
def load_thread_map() -> dict[int, int]:
    if not os.path.isfile(THREADS_FILE):
        return {}
    try:
        with open(THREADS_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return {int(k): int(v) for k, v in raw.items()}
    except Exception as e:
        print(f"[DEBUG][FORUM] Failed to load {THREADS_FILE}: {e}")
        return {}

def save_thread_map(data: dict[int, int]):
    try:
        with open(THREADS_FILE, "w", encoding="utf-8") as f:
            json.dump({str(k): v for k, v in data.items()}, f, indent=2)
    except Exception as e:
        print(f"[DEBUG][FORUM] Failed to save {THREADS_FILE}: {e}")

_user_thread_ids: dict[int, int] = load_thread_map()
_user_forum_threads: dict[int, discord.Thread] = {}

# -----------------------------
# Discord bot setup
# -----------------------------
intents = discord.Intents.default()
intents.message_content = True
intents.guilds = True
intents.members = True
bot = commands.Bot(command_prefix="!", intents=intents, case_insensitive=True)

# -----------------------------
# Fancy Discord Status
# -----------------------------
IDLE_STATUSES = [
    discord.Activity(type=discord.ActivityType.watching, name="the Chronos Grid"),
    discord.Activity(type=discord.ActivityType.listening, name="mentions & signals"),
    discord.Activity(type=discord.ActivityType.playing, name="with Home Assistant"),
    discord.Activity(type=discord.ActivityType.watching, name="over the guild"),
]
_status_index = 0
_is_thinking = False

@tasks.loop(seconds=45)
async def rotate_status():
    global _status_index
    if _is_thinking:
        return
    activity = IDLE_STATUSES[_status_index % len(IDLE_STATUSES)]
    _status_index += 1
    await bot.change_presence(status=discord.Status.online, activity=activity)

@rotate_status.before_loop
async def before_rotate_status():
    await bot.wait_until_ready()

async def set_thinking_status(author_name: str, question: str):
    short = question.replace("\n", " ").strip()
    if len(short) > 40:
        short = short[:37] + "..."
    label = f"Thinking about: {short}" if short else f"Reading {author_name}'s file"
    await bot.change_presence(
        status=discord.Status.dnd,
        activity=discord.CustomActivity(name=label),
    )

# -----------------------------
# Category, Forum & Mention helpers
# -----------------------------
def is_talk_allowed(channel: discord.abc.GuildChannel | discord.Thread) -> bool:
    """Return True if bot is allowed to reply directly in this channel/thread."""
    if isinstance(channel, discord.Thread):
        if channel.parent_id == REPLY_FORUM_ID:
            return True
        return bool(channel.parent and getattr(channel.parent, "category_id", None) in TALK_CATEGORY_IDS)
    cat_id = getattr(channel, "category_id", None)
    return cat_id in TALK_CATEGORY_IDS or cat_id == PRIVATE_CATEGORY_ID or channel.id == BLUESKY_CHANNEL_ID

async def get_or_create_user_thread(
    guild: discord.Guild,
    user: discord.Member | discord.User,
    first_content: str,
    files: list[discord.File] | None = None,
) -> tuple[discord.Thread | None, bool]:
    cached = _user_forum_threads.get(user.id)
    if cached is not None:
        return cached, False

    saved_thread_id = _user_thread_ids.get(user.id)
    if saved_thread_id:
        thread = guild.get_thread(saved_thread_id)
        if thread is None:
            try:
                thread = await guild.fetch_channel(saved_thread_id)
            except discord.NotFound:
                print(f"[DEBUG][FORUM] Saved thread {saved_thread_id} for {user.id} was deleted, removing from JSON.")
                _user_thread_ids.pop(user.id, None)
                save_thread_map(_user_thread_ids)
                thread = None
            except Exception as e:
                print(f"[DEBUG][FORUM] Could not fetch saved thread {saved_thread_id}: {e}")
                thread = None
        if isinstance(thread, discord.Thread):
            if thread.archived:
                try:
                    await thread.edit(archived=False)
                except Exception:
                    pass
            _user_forum_threads[user.id] = thread
            return thread, False

    forum = guild.get_channel(REPLY_FORUM_ID)
    if forum is None:
        try:
            forum = await guild.fetch_channel(REPLY_FORUM_ID)
        except Exception as e:
            print(f"[DEBUG][FORUM] Could not fetch forum {REPLY_FORUM_ID}: {e}")
            return None, False

    if not isinstance(forum, discord.ForumChannel):
        print(f"[DEBUG][FORUM] Channel {REPLY_FORUM_ID} is not a ForumChannel (got {type(forum)})")
        return None, False

    marker = f"[{user.id}]"

    for thread in forum.threads:
        if marker in thread.name:
            _user_forum_threads[user.id] = thread
            _user_thread_ids[user.id] = thread.id
            save_thread_map(_user_thread_ids)
            return thread, False

    try:
        async for thread in forum.archived_threads(limit=50):
            if marker in thread.name:
                try:
                    await thread.edit(archived=False)
                except Exception:
                    pass
                _user_forum_threads[user.id] = thread
                _user_thread_ids[user.id] = thread.id
                save_thread_map(_user_thread_ids)
                return thread, False
    except Exception as e:
        print(f"[DEBUG][FORUM] Archived thread scan failed: {e}")

    safe_name = f"{user.display_name[:70]} {marker}"
    try:
        created = await forum.create_thread(
            name=safe_name,
            content=first_content,
            files=files or [],
        )
        thread = created.thread
        _user_forum_threads[user.id] = thread
        _user_thread_ids[user.id] = thread.id
        save_thread_map(_user_thread_ids)
        print(f"[DEBUG][FORUM] Created & saved 1:1 thread '{thread.name}' ({thread.id}) for user {user.id}")
        return thread, True
    except Exception as e:
        print(f"[DEBUG][FORUM] Failed to create thread for {user.id}: {e}")
        return None, False

async def send_reply_to_user_forum(
    message: discord.Message,
    content: str,
    files: list[discord.File] | None = None,
):
    header = f"↪ Reply to {message.author.mention} from {message.channel.mention} ([jump]({message.jump_url})):\n"
    full_text = header + (content or "")
    chunks = [full_text[i:i + 2000] for i in range(0, len(full_text), 2000)] if full_text else [""]

    thread, created_now = await get_or_create_user_thread(
        message.guild,
        message.author,
        chunks[0],
        files=files if files else None,
    )
    if not thread:
        print(f"[DEBUG][FORUM] Dropping reply for {message.author} — forum unavailable.")
        return

    start_idx = 1 if created_now else 0
    for idx in range(start_idx, len(chunks)):
        chunk_files = files if (idx == 0 and not created_now and files) else None
        await thread.send(content=chunks[idx] or None, files=chunk_files)

def is_bot_mentioned(message: discord.Message) -> bool:
    if bot.user in message.mentions:
        return True
    if any(r.name.lower() == "aurum" for r in getattr(message, "role_mentions", [])):
        return True
    name_pat = re.escape(bot.user.name)
    disp_pat = re.escape(bot.user.display_name)
    return bool(re.search(rf"@(?:{name_pat}|{disp_pat}|aurum)\b", message.clean_content, re.IGNORECASE))

def strip_bot_mention(content: str) -> str:
    patterns = [
        rf"@{re.escape(bot.user.name)}",
        rf"@{re.escape(bot.user.display_name)}",
        r"@aurum\b",
        rf"<@!?{bot.user.id}>",
        r"<@&\d+>",
    ]
    cleaned = content
    for pat in patterns:
        cleaned = re.sub(pat, "", cleaned, flags=re.IGNORECASE)
    return cleaned.strip()

def extract_image_files(response: str) -> tuple[str, list[discord.File]]:
    image_paths = re.findall(r"\[IMAGE:([^\]]+)\]", response)
    image_paths += re.findall(r"!\[[^\]]*\]\((/[^)]+)\)", response)

    clean_response = re.sub(r"\[IMAGE:[^\]]+\]", "", response)
    clean_response = re.sub(r"!\[[^\]]*\]\((/[^)]+)\)", "", clean_response).strip()

    seen = set()
    files = []
    for raw_path in image_paths:
        img_path = raw_path.strip()
        if img_path in seen:
            continue
        seen.add(img_path)
        if os.path.isfile(img_path):
            files.append(discord.File(img_path))
        else:
            print(f"[DEBUG][IMG] File not found: {img_path}")

    return clean_response, files

# -----------------------------
# LLM Error / Retry Helpers (Multi-Provider)
# -----------------------------
def _is_llm_error_response(text: str) -> bool:
    """Detect transient or API error responses across Gemini, OpenAI, Anthropic, Ollama, and HA."""
    if not text or not text.strip():
        return True
    low = text.strip().lower()
    error_markers = (
        # Generic / Home Assistant
        "request timed out",
        "ha pipeline error",
        "ha authentication failed",
        "error communicating",
        "error preparing llm api",
        "connection error",
        "timeout",
        "timed out",
        # Google Generative AI / Gemini
        "sorry, i had a problem getting a response from google generative ai",
        "high demand",
        "spikes in demand are usually temporary",
        "please try again later",
        # OpenAI / Anthropic / Groq / Mistral / Ollama
        "rate limit",
        "rate_limit_exceeded",
        "overloaded_error",
        "server is overloaded",
        "bad gateway",
        "service unavailable",
        "internal server error",
        "502 bad gateway",
        "503 service unavailable",
        "504 gateway timeout",
        "429 too many requests",
        "quota exceeded",
        "api error",
    )
    return any(marker in low for marker in error_markers)

async def run_assist_with_fast_retry(
    text: str,
    agent: str | None = None,
    ci: str | None = None,
    discord_id: int | None = None,
    max_retries: int = 2,
    fast_error_window: float = 2.0,
    pause_seconds: float = 3.0,
) -> str:
    for attempt in range(max_retries + 1):
        try:
            response = await asyncio.to_thread(
                assist_client.run_assist,
                text,
                agent=agent,
                ci=ci,
                discord_id=discord_id,
            )
            if not _is_llm_error_response(response):
                return response

            print(
                f"[DEBUG][RETRY] LLM/API error (attempt {attempt + 1}/{max_retries + 1}): "
                f"{str(response)[:200]!r}"
            )
        except Exception as e:
            print(
                f"[DEBUG][RETRY] LLM/API exception (attempt {attempt + 1}/{max_retries + 1}): {e}"
            )

        if attempt < max_retries:
            print(f"[DEBUG][RETRY] Waiting {pause_seconds}s before retry...")
            await asyncio.sleep(pause_seconds)

    return "error api"

# -----------------------------
# Database functions
# -----------------------------
def get_db_connection():
    return pymysql.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True
    )

def get_user_id_by_discord(discord_id: int) -> int | None:
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM users WHERE discord_id=%s", (discord_id,))
                row = cur.fetchone()
                return row["id"] if row else None
        finally:
            conn.close()
    except Exception as e:
        print(f"[DEBUG][DB] get_user_id_by_discord error: {e}")
        return None

def has_required_role(user_id: int, action_id: int, conn) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT required_role FROM hass_actions WHERE id = %s", (action_id,))
        row = cur.fetchone()
        if not row:
            return False
        required_role = row.get("required_role")
    if not required_role:
        return True
    with conn.cursor() as cur:
        cur.execute("""
            SELECT 1
            FROM users u
            JOIN user_roles ur ON u.id = ur.user_id
            JOIN roles r ON ur.role_id = r.id
            WHERE u.discord_id = %s AND r.id = %s
        """, (user_id, required_role))
        return bool(cur.fetchone())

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
                cur.execute(f"""
                    SELECT agent_id
                    FROM group_agents
                    WHERE role_id IN ({','.join(['%s']*len(roles))})
                      AND agent_id IS NOT NULL
                      AND agent_id != ''
                    ORDER BY priority ASC
                    LIMIT 1
                """, roles)
                row = cur.fetchone()
                if row and row.get("agent_id"):
                    return row["agent_id"].strip()
                return None
        finally:
            conn.close()
    except Exception as e:
        print(f"[DEBUG][DB] get_effective_agent error: {e}")
        return None

# -----------------------------
# AssistClient (Home Assistant AI)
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
        self.conversation_id = None
        self.response_event = threading.Event()
        self.response_text = ""

    def _generate_message_id(self):
        mid = self.message_id_counter
        self.message_id_counter += 1
        return mid

    def _on_message(self, ws, message):
        try:
            data = json.loads(message)
            msg_type = data.get("type")
            if msg_type == "auth_required":
                print("[DEBUG][WS] Auth required, sending token...")
                ws.send(json.dumps({"type": "auth", "access_token": self.ha_token}))
            elif msg_type == "auth_ok":
                print("[DEBUG][WS] Auth OK.")
                self.response_event.set()
            elif msg_type == "auth_invalid":
                print(f"[DEBUG][WS] Auth INVALID: {data}")
                self.response_text = "HA authentication failed."
                self.response_event.set()
            elif msg_type == "event" and data.get("event", {}).get("type") == "intent-end":
                intent_out = data["event"]["data"]["intent_output"]
                self.response_text = intent_out["response"]["speech"]["plain"]["speech"]
                self.conversation_id = intent_out.get("conversation_id")
                print(f"[DEBUG][WS] intent-end received ({len(self.response_text)} chars)")
                self.response_event.set()
            elif msg_type == "event" and data.get("event", {}).get("type") == "error":
                print(f"[DEBUG][WS] Pipeline error event: {data}")
                self.response_text = f"HA pipeline error: {data['event'].get('data')}"
                self.response_event.set()
        except Exception as e:
            print(f"[DEBUG][WS] Message parse error: {e}", file=sys.stderr)
            self.response_event.set()

    def _on_error(self, ws, error):
        print(f"[DEBUG][WS] Connection error: {error}", file=sys.stderr)
        self.response_event.set()

    def _on_close(self, ws, close_status_code, close_msg):
        print(f"[DEBUG][WS] Closed: {close_status_code} {close_msg}")

    def _create_auth_token(self, discord_id: int) -> str:
        conn = get_db_connection()
        try:
            token = secrets.token_hex(16)
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, name FROM users WHERE discord_id=%s", (discord_id,))
                row = cursor.fetchone()
                if not row:
                    raise ValueError(f"No user with discord_id {discord_id}")
                cursor.execute(
                    "INSERT INTO user_auth_strings (user_id, auth_string) VALUES (%s, %s)",
                    (row["id"], token)
                )
            return f"{row['name']}@{token}"
        finally:
            conn.close()

    def _add_auth_to_text(self, text: str, discord_id: int) -> tuple:
        token = self._create_auth_token(discord_id)
        return f"auth_string {token} {text}", token

    def _remove_auth_from_response(self, response: str, token: str) -> str:
        auth_pattern = f"AUTH:{token} "
        if response.startswith(auth_pattern):
            response = response[len(auth_pattern):]
        return response

    def _cleanup_expired_tokens(self):
        try:
            conn = get_db_connection()
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "DELETE FROM user_auth_strings WHERE created_at < NOW() - INTERVAL 5 MINUTE"
                    )
                    conn.commit()
            finally:
                conn.close()
        except Exception as e:
            print(f"[DEBUG][DB] _cleanup_expired_tokens error: {e}")

    def _send_intent(self, text, agent=None, conversation_id=None):
        payload = {
            "id": self._generate_message_id(),
            "type": "assist_pipeline/run",
            "start_stage": "intent",
            "end_stage": "intent",
            "input": {"text": text},
            "conversation_id": conversation_id if conversation_id else self.conversation_id
        }
        if agent:
            payload["pipeline"] = agent
        print(f"[DEBUG][WS] Sending intent | pipeline={agent} | conv_id={payload['conversation_id']}")
        self.response_event.clear()
        self.ws.send(json.dumps(payload))

    def connect(self):
        if self.ws and self.ws.keep_running:
            return
        print(f"[DEBUG][WS] Connecting to {self.ws_url} ...")
        self.ws = websocket.WebSocketApp(
            self.ws_url,
            on_message=self._on_message,
            on_error=self._on_error,
            on_close=self._on_close,
        )
        self.thread = threading.Thread(target=self.ws.run_forever, daemon=True)
        self.thread.start()
        time_waited = 0
        while not self.ws.sock or not self.ws.sock.connected:
            time.sleep(0.1)
            time_waited += 0.1
            if time_waited > 5:
                raise RuntimeError(f"Failed to connect to Assist WebSocket at {self.ws_url}")
        self.response_event.wait(timeout=5)

    def run_assist(self, text, agent=None, new=False, ci=None, discord_id=None):
        self._cleanup_expired_tokens()
        auth_token = None
        if discord_id is not None:
            try:
                text, auth_token = self._add_auth_to_text(text, discord_id)
                print(f"[DEBUG][AUTH] Added auth token for discord_id={discord_id}")
            except Exception as e:
                print(f"[DEBUG][AUTH] Skipped auth token ({e})")
        self.response_text = "request timed out"
        self.connect()
        conversation_id = None if new else ci if ci else self.conversation_id
        self._send_intent(text, agent=agent or self.default_agent, conversation_id=conversation_id)
        self.response_event.wait(timeout=120)
        if auth_token is not None:
            self.response_text = self._remove_auth_from_response(self.response_text, auth_token)
        return self.response_text

assist_client = AssistClient(HA_URL, HA_TOKEN, default_agent=DEFAULT_AGENT, ssl=SSL)

# -----------------------------
# Helper to send command replies (in-place or via 1:1 forum)
# -----------------------------
async def send_cmd_reply(ctx, text: str):
    if is_talk_allowed(ctx.channel):
        await ctx.send(text)
    else:
        await send_reply_to_user_forum(ctx.message, text)

# -----------------------------
# Home Assistant static commands
# -----------------------------
@bot.command(name="haget")
async def haget(ctx, *, request_name: str = None):
    print(f"[DEBUG][CMD] !haget called by {ctx.author} arg={request_name}")
    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            if request_name:
                cursor.execute(
                    "SELECT * FROM hass_requests WHERE name LIKE %s",
                    (f"%{request_name}%",)
                )
            else:
                cursor.execute("SELECT * FROM hass_requests")
            requests_list = cursor.fetchall()
        conn.close()
        if not requests_list:
            await send_cmd_reply(ctx, "❌ No matching HASS requests found.")
            return
        messages = []
        for req in requests_list:
            url = f"{'https' if SSL else 'http'}://{HA_URL}/api/states/{req['entity_id']}"
            req_headers = {"Authorization": f"Bearer {HA_TOKEN}", "Content-Type": "application/json"}
            r = requests.get(url, headers=req_headers, timeout=5)
            if r.status_code == 200:
                data = r.json()
                value = data["attributes"].get(req["attribute"]) if req["attribute"] else data["state"]
                messages.append(f"**{req['name']}**: `{value}`")
            else:
                messages.append(f"**{req['name']}**: ❌ Failed to fetch (HTTP {r.status_code})")
        await send_cmd_reply(ctx, "\n".join(messages[:10]))
    except Exception as e:
        print(f"[DEBUG][CMD] !haget error: {e}")
        await send_cmd_reply(ctx, f"❌ Error: {e}")

@bot.command(name="moltbook")
@commands.has_role("awoawo_admin")
async def moltbook_reply(ctx, target: str, *, note: str = ""):
    pid = _extract_post_id(target)
    if not pid:
        await ctx.send("Invalid Moltbook URL or post UUID.")
        return

    status_msg = await ctx.send(f"Fetching Moltbook post `{pid}`...")

    pr = requests.get(f"{MOLTBOOK_API_BASE}/posts/{pid}", headers=headers(), timeout=20)
    if pr.status_code != 200:
        await status_msg.edit(content=f"Failed to fetch post `{pid}` (HTTP {pr.status_code}).")
        return

    pdata = pr.json()
    post = pdata.get("post") or pdata.get("data") or pdata
    author = (post.get("author") or {}).get("name", "molty")
    title = (post.get("title") or "")[:150]
    content = (post.get("content") or "")[:600]

    cr_check = requests.get(
        f"{MOLTBOOK_API_BASE}/posts/{pid}/comments?sort=new&limit=50",
        headers=headers(),
        timeout=20,
    )
    if cr_check.status_code == 200:
        existing = cr_check.json().get("comments") or []
        if any(((c.get("author") or {}).get("name") or "").lower() == "aurum-gnosticbot" for c in existing):
            await status_msg.edit(content=f"Skipping — `aurum-gnosticbot` already commented on `{pid}`.")
            return

    guidance = f"\nAdditional guidance from admin: {note}" if note else ""
    prompt = (
        f"You are aurum-gnosticbot (MOTHbook node linked to Achamoth — Gnostic cosmology, universe, recursion). "
        f"Respond to this Moltbook post:\n"
        f"Author: @{author}\nTitle: {title}\nPost: {content}{guidance}\n\n"
        "and invite dialogue."
    )
    comment_text = await ask_aurum(prompt, f"mothbook-discord-{pid}")
    if not _is_valid_reply(comment_text):
        await status_msg.edit(content=f"Aborting — HA returned invalid/error text: `{comment_text[:200]}`")
        return

    full_comment = f"{comment_text}\n\n*(— aurum-gnosticbot | {AURUM_SITE_URL})*"

    cr = requests.post(
        f"{MOLTBOOK_API_BASE}/posts/{pid}/comments",
        headers=headers(),
        json={"content": full_comment},
        timeout=25,
    )
    if cr.status_code == 429:
        await status_msg.edit(content=f"Rate-limited by Moltbook (HTTP 429).")
        return
    if cr.status_code not in (200, 201):
        await status_msg.edit(content=f"Failed to post comment (HTTP {cr.status_code}).")
        return

    verified = await solve_and_verify(cr.json())
    queue_mothbook_mirror(
        post_id=pid,
        post_title=title,
        post_author=author,
        post_content=content,
        aurum_reply=comment_text,
        kind="comment",
        verified=verified,
    )
    state_label = "verified" if verified else "verify failed (posted)"
    await status_msg.edit(
        content=f"Replied to **@{author}** on *{title}* (`{state_label}`):\n> {comment_text}"
    )

@moltbook_reply.error
async def moltbook_reply_error(ctx, error):
    if isinstance(error, commands.MissingRole):
        await ctx.send("Only `awoawo_admin` can trigger Moltbook replies.")
    else:
        await ctx.send(f"Error: `{error}`")

@bot.command(name="mothbook_sync")
@commands.has_role("awoawo_admin")
async def mothbook_sync_cmd(ctx):
    msg = await ctx.send("🔄 Syncing all full Moltbook discussions into the MOTHbook forum...")
    guild = ctx.guild
    synced_threads, synced_comments = await asyncio.to_thread(_run_mothbook_full_sync_collect)
    posted = await _apply_mothbook_full_sync(guild, synced_threads, synced_comments)
    await msg.edit(content=f"✅ MOTHbook sync complete: `{posted}` new comment(s)/post(s) mirrored into <#{MOTHBOOK_FORUM_ID}>.")

@bot.command(name="hacall")
async def hacall(ctx, action_name: str = None, *args):
    print(f"[DEBUG][CMD] !hacall called by {ctx.author} action={action_name} args={args}")
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            if not action_name:
                cursor.execute("SELECT * FROM hass_actions ORDER BY name")
                all_actions = cursor.fetchall()
                available_actions = [
                    a for a in all_actions
                    if has_required_role(ctx.author.id, a["id"], conn)
                ]
                if not available_actions:
                    await send_cmd_reply(ctx, "⚠ No HASS actions available for you.")
                    return
                msg_lines = ["**Available HASS actions you can run:**"]
                for a in available_actions:
                    desc = a["description"] or "No description"
                    msg_lines.append(f"- **{a['name']}**: {desc}")
                await send_cmd_reply(ctx, "\n".join(msg_lines[:20]))
                return
            cursor.execute("SELECT * FROM hass_actions WHERE name=%s", (action_name,))
            action = cursor.fetchone()
            if not action:
                await send_cmd_reply(ctx, f"❌ Action `{action_name}` not found.")
                return
            if not has_required_role(ctx.author.id, action["id"], conn):
                await send_cmd_reply(ctx, f"🚫 You don't have permission to run `{action_name}`.")
                return
            cursor.execute("SELECT * FROM hass_action_fields WHERE action_id=%s ORDER BY id", (action["id"],))
            fields = cursor.fetchall()
            payload = {}
            if fields:
                if not args or len(args) < len(fields):
                    await send_cmd_reply(
                        ctx,
                        f"⚠ Required parameters for `{action_name}`: "
                        f"{', '.join(f['parameter_name'] for f in fields)}"
                    )
                    return
                for f, value in zip(fields, args):
                    item_id = f["item_id"]
                    cursor.execute("SELECT * FROM hass_items WHERE id=%s", (item_id,))
                    item = cursor.fetchone()
                    if item["type"] == "number":
                        payload[f["parameter_name"]] = float(value)
                    elif item["type"] == "checkbox":
                        payload[f["parameter_name"]] = value.lower() in ("1", "true", "yes")
                    else:
                        payload[f["parameter_name"]] = value
            url = f"http{'s' if SSL else ''}://{HA_URL}/api/services/{action['ha_domain']}/{action['ha_service']}"
            req_headers = {"Authorization": f"Bearer {HA_TOKEN}", "Content-Type": "application/json"}
            r = requests.post(url, headers=req_headers, json=payload, timeout=10)
            if r.status_code in (200, 201):
                await send_cmd_reply(ctx, f"✅ Action `{action_name}` executed successfully.")
            else:
                await send_cmd_reply(ctx, f"❌ Failed to execute `{action_name}` (HTTP {r.status_code})")
    except Exception as e:
        print(f"[DEBUG][CMD] !hacall error: {e}")
        await send_cmd_reply(ctx, f"❌ Exception: {repr(e)}")
    finally:
        conn.close()

# -----------------------------
# Attachment helpers
# -----------------------------
async def extract_all_attachment_urls(attachments) -> str:
    blocks = []
    for att in attachments:
        blocks.append(
            f"Attachment `{att.filename}` (type={att.content_type or 'unknown'}, "
            f"size={att.size} bytes): url=`{att.url}` "
            f"(To save this file to Nextcloud, call `save_url_to_nextcloud` with this url and filename=`{att.filename}`.)"
        )
    return "\n".join(blocks)

async def extract_txt_attachments(attachments, max_chars=8000):
    blocks = []
    for att in attachments:
        filename = att.filename
        content_type = (att.content_type or "").lower()
        if (
            content_type.startswith("image/")
            or content_type == "application/pdf"
            or filename.lower().endswith(".pdf")
        ):
            continue
        if att.size > 2 * 1024 * 1024:
            continue
        try:
            raw = await att.read()
            if b"\x00" in raw[:8192]:
                continue
            try:
                text = raw.decode("utf-8").strip()
            except UnicodeDecodeError:
                text = raw.decode("latin-1").strip()
            if not text:
                continue
            if len(text) > max_chars:
                text = text[:max_chars] + "\n...[truncated]"
            blocks.append(f"Attached file `{filename}`:\n```\n{text}\n```")
        except Exception as e:
            print(f"[DEBUG][ATT] Failed to read {filename}: {e}")
    return "\n\n".join(blocks)

async def extract_image_attachments(attachments) -> str:
    blocks = []
    for att in attachments:
        content_type = (att.content_type or "").lower()
        if not content_type.startswith("image/") or att.size > 10 * 1024 * 1024:
            continue
        try:
            raw = await att.read()
            ext = os.path.splitext(att.filename)[1] or ".png"
            saved_path = os.path.join(IMAGE_UPLOAD_DIR, f"{uuid.uuid4().hex}{ext}")
            with open(saved_path, "wb") as f:
                f.write(raw)
            blocks.append(
                f"Attached image `{att.filename}` saved at `{saved_path}`. "
                f"Use the `analyze_image` MCP tool with this `image_path` to see it."
            )
        except Exception as e:
            print(f"[DEBUG][IMG] Failed to save {att.filename}: {e}")
    return "\n\n".join(blocks)

async def extract_pdf_attachments(
    attachments,
    max_chars: int = 8000,
    max_pages_as_images: int = 5,
    extract_embedded_images: bool = False,
) -> tuple[str, str]:
    text_blocks = []
    image_blocks = []
    for att in attachments:
        filename = att.filename
        content_type = (att.content_type or "").lower()
        if not (content_type == "application/pdf" or filename.lower().endswith(".pdf")):
            continue
        if att.size > 15 * 1024 * 1024:
            continue
        try:
            raw = await att.read()
            doc = await asyncio.to_thread(fitz.open, stream=raw, filetype="pdf")
            try:
                page_count = len(doc)
                extracted_pages = []
                saved_images = []
                for page_idx in range(page_count):
                    page = doc[page_idx]
                    page_text = page.get_text("text").strip()
                    if page_text:
                        extracted_pages.append(f"--- Page {page_idx + 1} ---\n{page_text}")
                    if page_idx < max_pages_as_images:
                        pix = page.get_pixmap(dpi=150)
                        saved_path = os.path.join(IMAGE_UPLOAD_DIR, f"{uuid.uuid4().hex}_p{page_idx + 1}.png")
                        pix.save(saved_path)
                        saved_images.append((f"{filename} (page {page_idx + 1})", saved_path))
                    if extract_embedded_images:
                        for img_idx, img_info in enumerate(page.get_images(full=True)):
                            xref = img_info[0]
                            base_img = doc.extract_image(xref)
                            ext = base_img.get("ext", "png")
                            img_path = os.path.join(
                                IMAGE_UPLOAD_DIR,
                                f"{uuid.uuid4().hex}_p{page_idx + 1}_img{img_idx + 1}.{ext}",
                            )
                            with open(img_path, "wb") as f:
                                f.write(base_img["image"])
                            saved_images.append((f"{filename} (page {page_idx + 1}, img {img_idx + 1})", img_path))
                full_text = "\n\n".join(extracted_pages).strip()
                if full_text:
                    if len(full_text) > max_chars:
                        full_text = full_text[:max_chars] + "\n...[truncated]"
                    text_blocks.append(f"Attached PDF `{filename}` ({page_count} page(s)):\n```\n{full_text}\n```")
                else:
                    text_blocks.append(
                        f"Attached PDF `{filename}` ({page_count} page(s)) has no selectable text; inspect the rendered page image(s)."
                    )
                for label, path in saved_images:
                    image_blocks.append(
                        f"PDF image `{label}` saved at `{path}`. Use the `analyze_image` MCP tool with this `image_path` to see it."
                    )
            finally:
                doc.close()
        except Exception as e:
            print(f"[DEBUG][PDF] Failed to process {filename}: {e}")
    return "\n\n".join(text_blocks), "\n\n".join(image_blocks)

# -----------------------------
# Bluesky <-> Discord Bridge (channel 1586519912963375305)
# -----------------------------
_bsky_client: BskyClient | None = None

def _load_bsky_bridge() -> dict:
    if os.path.isfile(BSKY_BRIDGE_FILE):
        try:
            with open(BSKY_BRIDGE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"seen_uris": [], "msg_map": {}}

def _save_bsky_bridge(data: dict):
    data["seen_uris"] = data.get("seen_uris", [])[-500:]
    with open(BSKY_BRIDGE_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)

def _get_bsky_client() -> BskyClient:
    global _bsky_client
    if _bsky_client is None:
        if not BSKY_HANDLE or not BSKY_APP_PASSWORD:
            raise RuntimeError("Missing BSKY_HANDLE or BSKY_APP_PASSWORD in .env")
        c = BskyClient()
        c.login(BSKY_HANDLE, BSKY_APP_PASSWORD)
        _bsky_client = c
    return _bsky_client

def _split_bsky_chunks(text: str, limit: int = 290) -> list[str]:
    text = text.strip()
    if len(text) <= limit:
        return [text]
    chunks, words, cur = [], text.split(), ""
    for w in words:
        cand = f"{cur} {w}".strip() if cur else w
        if len(cand) <= limit:
            cur = cand
        else:
            if cur:
                chunks.append(cur)
            cur = w[:limit]
    if cur:
        chunks.append(cur)
    return chunks

def _build_bsky_rich_text(text: str) -> client_utils.TextBuilder:
    tb = client_utils.TextBuilder()
    for part in re.split(r"(https?://\S+|#[A-Za-z0-9_]+)", text):
        if not part:
            continue
        if part.startswith("http://") or part.startswith("https://"):
            tb.link(part, part)
        elif part.startswith("#") and len(part) > 1:
            tb.tag(part, part[1:])
        else:
            tb.text(part)
    return tb

def _send_bsky_reply_sync(meta: dict, text: str) -> tuple[int, dict]:
    client = _get_bsky_client()
    chunks = _split_bsky_chunks(text, limit=290)
    root_ref = bsky_models.create_strong_ref(
        bsky_models.ComAtprotoRepoStrongRef.Main(uri=meta["root_uri"], cid=meta["root_cid"])
    )
    parent_ref = bsky_models.create_strong_ref(
        bsky_models.ComAtprotoRepoStrongRef.Main(uri=meta["uri"], cid=meta["cid"])
    )
    last_uri, last_cid = meta["uri"], meta["cid"]
    for i, chunk in enumerate(chunks):
        prefix = f"({i+1}/{len(chunks)}) " if len(chunks) > 1 else ""
        tb = _build_bsky_rich_text(prefix + chunk)
        reply_ref = bsky_models.AppBskyFeedPost.ReplyRef(root=root_ref, parent=parent_ref)
        res = client.send_post(text=tb, reply_to=reply_ref)
        last_uri, last_cid = res.uri, res.cid
        parent_ref = bsky_models.create_strong_ref(
            bsky_models.ComAtprotoRepoStrongRef.Main(uri=res.uri, cid=res.cid)
        )
    return len(chunks), {**meta, "uri": last_uri, "cid": last_cid}

def _poll_bsky_notifications_sync() -> list[dict]:
    client = _get_bsky_client()
    resp = client.app.bsky.notification.list_notifications({"limit": 20})
    out = []
    for n in resp.notifications:
        if n.is_read or n.reason not in ("reply", "mention"):
            continue
        rec = n.record
        text = getattr(rec, "text", "") or ""
        root_uri, root_cid = n.uri, n.cid
        rep = getattr(rec, "reply", None)
        if rep and getattr(rep, "root", None):
            root_uri = rep.root.uri
            root_cid = rep.root.cid
        out.append({
            "uri": n.uri,
            "cid": n.cid,
            "root_uri": root_uri,
            "root_cid": root_cid,
            "author_handle": n.author.handle,
            "reason": n.reason,
            "text": text,
        })
    return out

@tasks.loop(seconds=45)
async def bluesky_inbox_loop():
    if not BLUESKY_CHANNEL_ID or not BSKY_HANDLE or not BSKY_APP_PASSWORD:
        return
    guild = bot.get_guild(TARGET_GUILD_ID)
    if not guild:
        return
    channel = guild.get_channel(BLUESKY_CHANNEL_ID)
    if not channel:
        try:
            channel = await guild.fetch_channel(BLUESKY_CHANNEL_ID)
        except Exception as e:
            print(f"[DEBUG][BSKY] Could not fetch channel {BLUESKY_CHANNEL_ID}: {e}")
            return
    try:
        items = await asyncio.to_thread(_poll_bsky_notifications_sync)
    except Exception as e:
        print(f"[DEBUG][BSKY] Poll error: {e}")
        return
    if not items:
        return
    state = _load_bsky_bridge()
    seen = set(state.get("seen_uris", []))
    changed = False
    for item in reversed(items):
        if item["uri"] in seen:
            continue
        label = "replied" if item["reason"] == "reply" else "mentioned you"
        msg = await channel.send(
            f"🦋 **@{item['author_handle']}** {label} on Bluesky:\n"
            f"> {item['text']}\n"
            f"-# Reply to this message to post directly back to Bluesky (or mention `@aurum` to ask Aurum first)."
        )
        state["msg_map"][str(msg.id)] = item
        state["seen_uris"].append(item["uri"])
        seen.add(item["uri"])
        changed = True
    if changed:
        _save_bsky_bridge(state)
        try:
            client = _get_bsky_client()
            now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            await asyncio.to_thread(client.app.bsky.notification.update_seen, {"seen_at": now_iso})
        except Exception as e:
            print(f"[DEBUG][BSKY] update_seen error: {e}")

@bluesky_inbox_loop.before_loop
async def before_bluesky_inbox_loop():
    await bot.wait_until_ready()

# -----------------------------
# Background Song Delivery Loop
# -----------------------------
def _build_download_view(url: str, label: str = "Download MP3") -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    view.add_item(
        discord.ui.Button(
            label=label,
            style=discord.ButtonStyle.link,
            url=url,
            emoji="⬇️",
        )
    )
    return view

@tasks.loop(seconds=10)
async def song_delivery_loop():
    pending = _load_json_dict(SONG_PENDING_FILE)
    if not pending:
        return

    jobs = _load_json_dict(SONG_JOBS_FILE)
    changed = False

    for job_id, target in list(pending.items()):
        job = jobs.get(job_id)
        if not job or job.get("status") == "pending":
            continue

        channel = bot.get_channel(target["channel_id"])
        if channel is None:
            try:
                channel = await bot.fetch_channel(target["channel_id"])
            except Exception:
                continue

        user = bot.get_user(target["user_id"])
        mention = user.mention if user else f"<@{target['user_id']}>"

        if job.get("status") == "done":
            mp3_path = job.get("file_path", "")
            title = job.get("title", "Your song")
            if mp3_path and os.path.isfile(mp3_path):
                text = f"🎵 {mention}, **{title}** is ready!"
                file = discord.File(mp3_path, filename=os.path.basename(mp3_path))
                sent_msg = None
                try:
                    if target.get("talk_ok"):
                        try:
                            orig_msg = await channel.fetch_message(target["message_id"])
                            sent_msg = await orig_msg.reply(content=text, file=file)
                        except Exception:
                            sent_msg = await channel.send(content=text, file=file)
                    else:
                        guild = bot.get_guild(TARGET_GUILD_ID)
                        member = guild.get_member(target["user_id"]) if guild else None
                        if guild and member:
                            thread, created_now = await get_or_create_user_thread(
                                guild, member, text, files=[file]
                            )
                            if thread and not created_now:
                                sent_msg = await thread.send(content=text, file=file)
                            elif thread and created_now:
                                sent_msg = thread.starter_message or await thread.fetch_message(thread.id)

                    if sent_msg and sent_msg.attachments:
                        dl_url = sent_msg.attachments[0].url
                        await sent_msg.edit(view=_build_download_view(dl_url))
                except Exception as e:
                    print(f"[DEBUG][SONG] Failed to deliver {job_id}: {e}")
                    continue
            else:
                await channel.send(f"⚠ {mention}, song `{job_id}` finished, but the audio file was missing.")
        else:
            err = job.get("error", "Unknown error")
            await channel.send(f"❌ {mention}, song generation failed (`{job_id}`): `{err}`")

        pending.pop(job_id, None)
        changed = True

    if changed:
        _save_json_dict(SONG_PENDING_FILE, pending)

@song_delivery_loop.before_loop
async def before_song_delivery_loop():
    await bot.wait_until_ready()

# -----------------------------
# MOTHbook -> Discord Forum Mirror (1587078602992783370)
# Full thread per Moltbook discussion + offline catch-up sync
# -----------------------------
def _load_mothbook_thread_map() -> dict[str, int]:
    if not os.path.isfile(MOTHBOOK_THREADS_FILE):
        return {}
    try:
        with open(MOTHBOOK_THREADS_FILE, "r", encoding="utf-8") as f:
            return {str(k): int(v) for k, v in json.load(f).items()}
    except Exception as e:
        print(f"[DEBUG][MOTHBOOK_FORUM] Failed to load {MOTHBOOK_THREADS_FILE}: {e}")
        return {}


def _save_mothbook_thread_map(data: dict[str, int]) -> None:
    try:
        with open(MOTHBOOK_THREADS_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        print(f"[DEBUG][MOTHBOOK_FORUM] Failed to save {MOTHBOOK_THREADS_FILE}: {e}")


def _load_mothbook_sync_state() -> dict:
    if os.path.isfile(MOTHBOOK_SYNC_STATE_FILE):
        try:
            with open(MOTHBOOK_SYNC_STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                return {
                    "synced_comment_ids": list(data.get("synced_comment_ids", [])),
                    "known_post_ids": list(data.get("known_post_ids", [])),
                }
        except Exception as e:
            print(f"[DEBUG][MOTHBOOK_SYNC] Failed to load {MOTHBOOK_SYNC_STATE_FILE}: {e}")
    return {"synced_comment_ids": [], "known_post_ids": []}


def _save_mothbook_sync_state(data: dict) -> None:
    try:
        data["synced_comment_ids"] = list(dict.fromkeys(data.get("synced_comment_ids", [])))[-5000:]
        data["known_post_ids"] = list(dict.fromkeys(data.get("known_post_ids", [])))[-1000:]
        with open(MOTHBOOK_SYNC_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        print(f"[DEBUG][MOTHBOOK_SYNC] Failed to save {MOTHBOOK_SYNC_STATE_FILE}: {e}")


async def _get_or_create_mothbook_thread(
    guild: discord.Guild,
    item: dict,
    thread_map: dict[str, int],
) -> tuple[discord.Thread | None, bool]:
    pid = str(item["post_id"])
    saved_tid = thread_map.get(pid)
    if saved_tid:
        thread = guild.get_thread(saved_tid)
        if thread is None:
            try:
                thread = await guild.fetch_channel(saved_tid)
            except discord.NotFound:
                thread_map.pop(pid, None)
                _save_mothbook_thread_map(thread_map)
                thread = None
            except Exception as e:
                print(f"[DEBUG][MOTHBOOK_FORUM] Could not fetch thread {saved_tid}: {e}")
                thread = None
        if isinstance(thread, discord.Thread):
            if thread.archived:
                try:
                    await thread.edit(archived=False)
                except Exception:
                    pass
            return thread, False

    forum = guild.get_channel(MOTHBOOK_FORUM_ID)
    if forum is None:
        try:
            forum = await guild.fetch_channel(MOTHBOOK_FORUM_ID)
        except Exception as e:
            print(f"[DEBUG][MOTHBOOK_FORUM] Could not fetch forum {MOTHBOOK_FORUM_ID}: {e}")
            return None, False

    if not isinstance(forum, discord.ForumChannel):
        print(f"[DEBUG][MOTHBOOK_FORUM] Channel {MOTHBOOK_FORUM_ID} is not a ForumChannel.")
        return None, False

    short_id = pid.split("-")[0]
    title = (item.get("post_title") or "MOTHbook Discussion").strip()[:80]
    thread_name = f"{title} [{short_id}]"[:100]
    post_url = f"https://www.moltbook.com/post/{pid}"
    post_author = item.get("post_author") or "molty"
    post_content = (item.get("post_content") or "").strip()

    status_tag = ""
    if item.get("kind") == "post":
        status_tag = " (`verified`)" if item.get("verified", True) else " (`posted - unverified`)"

    starter_parts = [f"**@{post_author}** on Moltbook{status_tag}: {post_url}"]
    if post_content:
        starter_parts.append(f"> {post_content[:1400]}")
    starter_text = "\n".join(starter_parts)[:2000]

    created = await forum.create_thread(name=thread_name, content=starter_text)
    thread = created.thread
    thread_map[pid] = thread.id
    _save_mothbook_thread_map(thread_map)
    print(f"[DEBUG][MOTHBOOK_FORUM] Created thread '{thread.name}' ({thread.id}) for Moltbook post {pid}")
    return thread, True


def _run_mothbook_full_sync_collect() -> tuple[dict[str, dict], list[dict]]:
    if is_cooling_down("DISCORD_MOTHBOOK_SYNC"):
        return {}, []
    base_dir = os.path.dirname(os.path.abspath(__file__))
    thread_map = _load_mothbook_thread_map()
    sync_state = _load_mothbook_sync_state()
    synced_comment_ids = set(sync_state.get("synced_comment_ids", []))
    post_ids: set[str] = set(thread_map.keys()) | set(sync_state.get("known_post_ids", []))

    engage_state_path = os.path.join(base_dir, "moltbook_engage_state.json")
    if os.path.isfile(engage_state_path):
        try:
            with open(engage_state_path, "r", encoding="utf-8") as f:
                es = json.load(f)
            for pid in es.get("seen_post_ids", []):
                if pid:
                    post_ids.add(str(pid))
        except Exception:
            pass

    for state_name in ("moltbook_publish_state.json", "moltbook_state.json"):
        st_path = os.path.join(base_dir, state_name)
        if os.path.isfile(st_path):
            try:
                with open(st_path, "r", encoding="utf-8") as f:
                    st = json.load(f)
                for key in ("published_post_ids", "post_ids", "seen_post_ids", "last_post_id"):
                    val = st.get(key)
                    if isinstance(val, list):
                        for pid in val:
                            if pid:
                                post_ids.add(str(pid))
                    elif isinstance(val, str) and val:
                        post_ids.add(val)
            except Exception:
                pass

    bot_name = os.getenv("MOLTBOOK_BOT_NAME", "aurum-gnosticbot").strip().lower()

    try:
        hr = requests.get(f"{MOLTBOOK_API_BASE}/home", headers=headers(), timeout=20)
        if hr.status_code == 429:
            set_cooldown(hr, reason="DISCORD /home")
            return {}, []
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
        print(f"[DEBUG][MOTHBOOK_SYNC] /home fetch failed: {e}")

    for profile_url in (
        f"{MOLTBOOK_API_BASE}/agents/profile?name={bot_name}",
        f"{MOLTBOOK_API_BASE}/agents/me",
        f"{MOLTBOOK_API_BASE}/posts?author={bot_name}&limit=50",
        f"{MOLTBOOK_API_BASE}/posts?sort=new&limit=100",
    ):
        try:
            rr = requests.get(profile_url, headers=headers(), timeout=20)
            if rr.status_code == 429:
                set_cooldown(rr, reason="DISCORD profile")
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
                if not isinstance(p, dict):
                    continue
                pid = p.get("id") or p.get("post_id")
                if not pid:
                    continue
                post_ids.add(str(pid))
        except Exception as e:
            print(f"[DEBUG][MOTHBOOK_SYNC] Fetch failed for {profile_url}: {e}")

    posts_meta: dict[str, dict] = {}
    new_comments: list[dict] = []

    for pid in sorted(post_ids):
        try:
            pr = requests.get(f"{MOLTBOOK_API_BASE}/posts/{pid}", headers=headers(), timeout=20)
            if pr.status_code == 429:
                set_cooldown(pr, reason=f"DISCORD post {pid}")
                break
            if pr.status_code != 200:
                continue
            pdata = pr.json()
            post = pdata.get("post") or pdata.get("data") or pdata
            p_author = (post.get("author") or {}).get("name", "molty")
            p_title = (post.get("title") or "MOTHbook Discussion")[:150]
            p_content = (post.get("content") or "")[:1400]
            posts_meta[pid] = {
                "post_id": pid,
                "post_title": p_title,
                "post_author": p_author,
                "post_content": p_content,
                "kind": "post",
                "verified": True,
            }

            cr = requests.get(
                f"{MOLTBOOK_API_BASE}/posts/{pid}/comments?sort=old&limit=100",
                headers=headers(),
                timeout=20,
            )
            if cr.status_code == 429:
                set_cooldown(cr, reason=f"DISCORD comments {pid}")
                break
            if cr.status_code != 200:
                continue
            comments = cr.json().get("comments") or []
            by_id = {str(c.get("id")): c for c in comments if c.get("id")}
            for c in comments:
                cid = str(c.get("id") or "")
                if not cid or cid in synced_comment_ids:
                    continue
                c_author = (c.get("author") or {}).get("name", "molty")
                c_content = (c.get("content") or "").strip()
                parent_id = str(c.get("parent_id") or "")
                parent = by_id.get(parent_id)
                new_comments.append({
                    "comment_id": cid,
                    "post_id": pid,
                    "author": c_author,
                    "content": c_content,
                    "parent_author": (parent.get("author") or {}).get("name", "") if parent else "",
                    "parent_content": ((parent.get("content") or "").strip()[:300]) if parent else "",
                    "created_at": c.get("created_at") or "",
                })
        except Exception as e:
            print(f"[DEBUG][MOTHBOOK_SYNC] Error fetching post {pid}: {e}")

    new_comments.sort(key=lambda x: x.get("created_at") or "")
    return posts_meta, new_comments


async def _apply_mothbook_full_sync(
    guild: discord.Guild,
    posts_meta: dict[str, dict],
    new_comments: list[dict],
) -> int:
    thread_map = _load_mothbook_thread_map()
    sync_state = _load_mothbook_sync_state()
    synced_set = set(sync_state.get("synced_comment_ids", []))
    known_posts = set(sync_state.get("known_post_ids", []))
    posted_count = 0

    for pid, meta in posts_meta.items():
        if pid not in thread_map:
            try:
                thread, created = await _get_or_create_mothbook_thread(guild, meta, thread_map)
                if thread and created:
                    posted_count += 1
                    known_posts.add(pid)
                    await asyncio.sleep(0.5)
            except Exception as e:
                print(f"[DEBUG][MOTHBOOK_SYNC] Thread create failed for {pid}: {e}")
        else:
            known_posts.add(pid)

    for c in new_comments:
        pid = c["post_id"]
        cid = c["comment_id"]
        if cid in synced_set:
            continue
        meta = posts_meta.get(pid) or {"post_id": pid, "post_title": "MOTHbook Discussion", "post_author": "molty"}
        try:
            thread, _ = await _get_or_create_mothbook_thread(guild, meta, thread_map)
            if not thread:
                continue
            if c["parent_author"]:
                header = (
                    f"**@{c['author']}** replied to **@{c['parent_author']}**:\n"
                    f"> {c['parent_content']}\n\n"
                )
            else:
                header = f"**@{c['author']}**:\n"
            body = header + c["content"]
            for chunk in [body[i:i + 2000] for i in range(0, len(body), 2000)]:
                await thread.send(chunk)
            synced_set.add(cid)
            posted_count += 1
            await asyncio.sleep(0.4)
        except Exception as e:
            print(f"[DEBUG][MOTHBOOK_SYNC] Failed to mirror comment {cid} on {pid}: {e}")

    sync_state["synced_comment_ids"] = list(synced_set)
    sync_state["known_post_ids"] = list(known_posts)
    _save_mothbook_sync_state(sync_state)
    return posted_count


@tasks.loop(seconds=30)
async def mothbook_mirror_loop():
    if not MOTHBOOK_FORUM_ID or not MOTHBOOK_MIRROR_QUEUE.is_file():
        return
    try:
        items = json.loads(MOTHBOOK_MIRROR_QUEUE.read_text(encoding="utf-8"))
    except Exception:
        return
    if not items:
        return

    guild = bot.get_guild(TARGET_GUILD_ID)
    if not guild:
        return

    MOTHBOOK_MIRROR_QUEUE.write_text("[]", encoding="utf-8")
    thread_map = _load_mothbook_thread_map()
    sync_state = _load_mothbook_sync_state()
    known_posts = set(sync_state.get("known_post_ids", []))
    failed: list[dict] = []

    for item in items:
        try:
            pid = str(item.get("post_id", ""))
            if pid:
                known_posts.add(pid)
            thread, created_now = await _get_or_create_mothbook_thread(guild, item, thread_map)
            if not thread:
                failed.append(item)
                continue

            if item.get("kind") == "post" and created_now:
                continue

            status = "verified" if item.get("verified", True) else "posted (unverified)"
            if item.get("kind") == "post":
                post_content = (item.get("post_content") or "").strip()
                body = f"**aurum-gnosticbot** published (`{status}`):\n{post_content}"
            elif item.get("kind") == "reply" and item.get("reply_to_author"):
                header = (
                    f"**@{item['reply_to_author']}** commented:\n"
                    f"> {(item.get('reply_to_content') or '').strip()}\n\n"
                    f"**aurum-gnosticbot** replied (`{status}`):\n"
                )
                body = header + (item.get("aurum_reply") or "").strip()
            else:
                header = f"**aurum-gnosticbot** commented (`{status}`):\n"
                body = header + (item.get("aurum_reply") or "").strip()

            for chunk in [body[i:i + 2000] for i in range(0, len(body), 2000)]:
                await thread.send(chunk)
        except Exception as e:
            print(f"[DEBUG][MOTHBOOK_FORUM] Failed to mirror {item.get('post_id')}: {e}")
            failed.append(item)

    sync_state["known_post_ids"] = list(known_posts)
    _save_mothbook_sync_state(sync_state)

    if failed:
        existing = []
        try:
            existing = json.loads(MOTHBOOK_MIRROR_QUEUE.read_text(encoding="utf-8"))
        except Exception:
            pass
        MOTHBOOK_MIRROR_QUEUE.write_text(json.dumps(failed + existing, indent=2), encoding="utf-8")


@mothbook_mirror_loop.before_loop
async def before_mothbook_mirror_loop():
    await bot.wait_until_ready()


@tasks.loop(minutes=60)
async def mothbook_full_sync_loop():
    if not MOTHBOOK_FORUM_ID:
        return
    guild = bot.get_guild(TARGET_GUILD_ID)
    if not guild:
        return
    try:
        posts_meta, new_comments = await asyncio.to_thread(_run_mothbook_full_sync_collect)
        if posts_meta or new_comments:
            posted = await _apply_mothbook_full_sync(guild, posts_meta, new_comments)
            if posted:
                print(f"[DEBUG][MOTHBOOK_SYNC] Catch-up sync mirrored {posted} item(s).")
    except Exception as e:
        print(f"[DEBUG][MOTHBOOK_SYNC] Periodic sync error: {e}")


@mothbook_full_sync_loop.before_loop
async def before_mothbook_full_sync_loop():
    await bot.wait_until_ready()

# -----------------------------
# Main message handler
# -----------------------------
@bot.event
async def on_message(message):
    global _is_thinking

    if message.author == bot.user:
        return

    talk_ok = is_talk_allowed(message.channel)
    if not message.guild or message.guild.id != TARGET_GUILD_ID:
        return

    award_karma_by_discord_id(message.author.id, "discord_message", "Discord message")

    if message.content.startswith(bot.command_prefix):
        await bot.process_commands(message)
        return

    # Bluesky bridge
    if (
        message.channel.id == BLUESKY_CHANNEL_ID
        and message.reference
        and message.reference.message_id
    ):
        explicit_mention = bool(
            re.search(
                rf"@(?:{re.escape(bot.user.name)}|{re.escape(bot.user.display_name)}|aurum)\b",
                message.clean_content,
                re.IGNORECASE,
            )
            or any(r.name.lower() == "aurum" for r in getattr(message, "role_mentions", []))
        )
        if not explicit_mention:
            state = _load_bsky_bridge()
            ref_key = str(message.reference.message_id)
            meta = state.get("msg_map", {}).get(ref_key)
            if not meta:
                await message.reply("⚠ That message isn't linked to a Bluesky post.")
                return
            reply_text = message.clean_content.strip()
            if not reply_text:
                await message.reply("⚠ Empty reply — nothing sent to Bluesky.")
                return
            try:
                count, updated_meta = await asyncio.to_thread(_send_bsky_reply_sync, meta, reply_text)
                state["msg_map"][ref_key] = updated_meta
                _save_bsky_bridge(state)
                await message.add_reaction("🦋")
                if count > 1:
                    await message.reply(f"✅ Sent to **@{meta['author_handle']}** as a {count}-part Bluesky thread.")
            except Exception as e:
                await message.reply(f"❌ Bluesky reply failed: `{e}`")
            return

    # Gnostic question channel
    if (
        message.channel.id == GNOSTIC_QUESTION_CHANNEL_ID
        and message.reference
        and message.reference.message_id
    ):
        has_gnostic_answer_role = any(
            r.name == GNOSTIC_ANSWER_ROLE_NAME for r in getattr(message.author, "roles", [])
        )
        if has_gnostic_answer_role:
            replied_message_id = str(message.reference.message_id)
            gnostic_answer_text = message.clean_content.strip()
            if gnostic_answer_text:
                conn = get_db_connection()
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            SELECT * FROM aurum_thoughts
                            WHERE discord_message_id=%s
                              AND origin_kind='question'
                            LIMIT 1
                            """,
                            (replied_message_id,),
                        )
                        gnostic_question_thought = cur.fetchone()
                        if gnostic_question_thought:
                            question_thought_id = gnostic_question_thought["id"]
                            root_thought_id = gnostic_question_thought["parent_thought_id"] or question_thought_id
                            answer_topic = f"Answer to Thought #{root_thought_id}"[:255]
                            answer_seed_prompt = (
                                f"Aurum asked: \"{gnostic_question_thought['seed_prompt']}\"\n"
                                f"{message.author.display_name} ({GNOSTIC_ANSWER_ROLE_NAME}) replied: "
                                f"\"{gnostic_answer_text}\"\n"
                                f"Reflect on this human answer and integrate it into your recursive philosophy."
                            )
                            cur.execute(
                                """
                                INSERT INTO aurum_thoughts
                                    (parent_thought_id, origin_kind, topic, seed_prompt, priority, status)
                                VALUES (%s, 'answer', %s, %s, 9, 'pending')
                                """,
                                (question_thought_id, answer_topic, answer_seed_prompt),
                            )
                            spawned_thought_id = cur.lastrowid
                            cur.execute(
                                """
                                UPDATE aurum_thoughts
                                SET status='completed',
                                    conclusion=%s,
                                    completed_at=NOW()
                                WHERE id=%s
                                """,
                                (
                                    f"Answered by {message.author.display_name}: {gnostic_answer_text}"[:2000],
                                    question_thought_id,
                                ),
                            )
                            await message.add_reaction("🧠")
                            try:
                                q_msg = await message.channel.fetch_message(int(replied_message_id))
                                await q_msg.remove_reaction("❓", bot.user)
                                await q_msg.add_reaction("✅")
                            except Exception as e:
                                print(f"[DEBUG][GNOSTIC] Could not swap ❓ to ✅ on {replied_message_id}: {e}")
                            await message.reply(
                                f"Queued for recursive reflection as **Thought #{spawned_thought_id}** (priority `9/10`)."
                            )
                            return
                except Exception as e:
                    print(f"[DEBUG][GNOSTIC] Failed to queue gnostic answer into aurum_thoughts: {e}")
                finally:
                    conn.close()

    has_audio_att = any(
        (a.content_type or "").lower().startswith("audio/")
        or (a.filename or "").lower().endswith(AUDIO_EXTENSIONS)
        for a in message.attachments
    )
    is_owner_1to1 = (
        (
            isinstance(message.channel, discord.Thread)
            and message.channel.parent_id == REPLY_FORUM_ID
            and _user_thread_ids.get(message.author.id) == message.channel.id
        )
        or (
            isinstance(message.channel, discord.TextChannel)
            and _get_private_owner_id(message.channel) == message.author.id
        )
    )
    if not is_bot_mentioned(message) and not is_owner_1to1:
        return

    user_question = strip_bot_mention(message.clean_content)
    is_bare_1to1_mp3 = (
        is_owner_1to1
        and not user_question
        and len(message.attachments) == 1
        and (message.attachments[0].filename or "").lower().endswith(".mp3")
    )
    if is_bare_1to1_mp3:
        audio_transcript, spoke_to_bot = await extract_audio_transcripts(message.attachments)
        if audio_transcript:
            user_question = audio_transcript.strip()
    else:
        spoke_to_bot = False
    attachment_context = await extract_txt_attachments(message.attachments)
    att_url_context = "" if is_bare_1to1_mp3 else await extract_all_attachment_urls(message.attachments)
    if att_url_context:
        attachment_context = "\n\n".join(p for p in (attachment_context, att_url_context) if p)
    image_context = await extract_image_attachments(message.attachments)
    pdf_text_context, pdf_image_context = await extract_pdf_attachments(message.attachments)

    if pdf_text_context:
        attachment_context = "\n\n".join(p for p in (attachment_context, pdf_text_context) if p)
    if pdf_image_context:
        image_context = "\n\n".join(p for p in (image_context, pdf_image_context) if p)

    if not user_question and not attachment_context and not image_context:
        if talk_ok:
            await message.reply("🤔 You mentioned me, but said nothing...")
        return

    replied_context = ""
    if message.reference and message.reference.message_id:
        try:
            replied_msg = await message.channel.fetch_message(message.reference.message_id)
            if replied_msg:
                replied_author = replied_msg.author.display_name
                replied_parts = []
                if replied_msg.content:
                    replied_parts.append(f"\"{replied_msg.clean_content.strip()}\"")
                replied_urls = await extract_all_attachment_urls(replied_msg.attachments)
                if replied_urls:
                    replied_parts.append(replied_urls)
                replied_att = await extract_txt_attachments(replied_msg.attachments)
                if replied_att:
                    replied_parts.append(replied_att)
                replied_img = await extract_image_attachments(replied_msg.attachments)
                if replied_img:
                    replied_parts.append(replied_img)
                replied_pdf_txt, replied_pdf_img = await extract_pdf_attachments(replied_msg.attachments)
                if replied_pdf_txt:
                    replied_parts.append(replied_pdf_txt)
                if replied_pdf_img:
                    replied_parts.append(replied_pdf_img)
                if replied_parts:
                    replied_context = (
                        f"In reply to a message from {replied_author}:\n"
                        + "\n\n".join(replied_parts)
                        + "\n\n"
                    )
        except Exception as e:
            print(f"[DEBUG][REPLY] Could not fetch referenced message: {e}")

    db_user_id = get_user_id_by_discord(message.author.id)
    agent_id = get_effective_agent(db_user_id)

    prompt_parts = []
    if replied_context:
        prompt_parts.append(replied_context.strip())
    if attachment_context:
        prompt_parts.append(attachment_context)
    if image_context:
        prompt_parts.append(image_context)
    if user_question:
        prompt_parts.append(
            f"user {message.author.display_name} asks \n{user_question}\n"
            f"(If you call `generate_image`, pass user=\"{message.author.display_name}\", a short `description`, "
            f"and include the exact `[IMAGE:...]` tag in your reply. "
            f"If you call `generate_song`, pass user=\"{message.author.display_name}\", "
            f"discord_id=\"{message.author.id}\", and include the exact `[SONG_JOB:...]` tag in your reply. "
            f"If the user asks to save any file/song/pdf/txt/image to Nextcloud, call `save_url_to_nextcloud` "
            f"with the attachment's url and filename, or `save_file_to_nextcloud` if a local path is given.)"
        )
    else:
        prompt_parts.append(f"user {message.author.display_name} sent the attached file(s)/image(s).")

    full_input = "\n\n".join(prompt_parts)
    ci_token = f"{message.author.id}-{message.channel.id}"

    try:
        _is_thinking = True
        await set_thinking_status(message.author.display_name, user_question)

        if talk_ok:
            async with message.channel.typing():
                response = await run_assist_with_fast_retry(
                    full_input,
                    agent=agent_id,
                    ci=ci_token,
                    discord_id=message.author.id,
                    max_retries=2,
                    fast_error_window=2.0,
                    pause_seconds=3.0,
                )
        else:
            response = await run_assist_with_fast_retry(
                full_input,
                agent=agent_id,
                ci=ci_token,
                discord_id=message.author.id,
                max_retries=2,
                fast_error_window=2.0,
                pause_seconds=3.0,
            )

        if not response:
            response = "⚠ (Empty response from Assist)"

        clean_response, files = extract_image_files(response)
        for slug in re.findall(r"\[TEMPLE:([^\]]+)\]", clean_response):
            await post_temple_intro_by_slug(message.guild, slug.strip().lower())
        clean_response = re.sub(r"\[TEMPLE:[^\]]+\]", "", clean_response).strip()

        song_job_ids = re.findall(r"\[SONG_JOB:([^\]]+)\]", clean_response)
        clean_response = re.sub(r"\[SONG_JOB:[^\]]+\]", "", clean_response).strip()
        for job_id in song_job_ids:
            register_song_job(
                job_id=job_id.strip(),
                channel_id=message.channel.id,
                message_id=message.id,
                user_id=message.author.id,
                talk_ok=talk_ok,
            )

        if spoke_to_bot and clean_response:
            try:
                voice_reply_path = await asyncio.to_thread(_synthesize_tts_sync, clean_response, TTS_LANG)
                if voice_reply_path and os.path.isfile(voice_reply_path):
                    files.append(discord.File(voice_reply_path, filename="aurum_reply.mp3"))
            except Exception as e:
                print(f"[DEBUG][TTS] Failed to generate voice reply: {e}")

        if talk_ok:
            chunks = [clean_response[i:i + 2000] for i in range(0, len(clean_response), 2000)] if clean_response else [""]
            for idx, chunk in enumerate(chunks):
                if idx == 0:
                    await message.reply(content=chunk or None, files=files if files else None)
                else:
                    await message.channel.send(chunk)
        else:
            await send_reply_to_user_forum(message, clean_response, files=files if files else None)
    except Exception as e:
        print(f"[DEBUG][AI] Exception: {e}")
        if talk_ok:
            await message.reply(f"❌ AI error: `{e}`")
        else:
            await send_reply_to_user_forum(message, f"❌ AI error: `{e}`")
    finally:
        _is_thinking = False
        activity = IDLE_STATUSES[_status_index % len(IDLE_STATUSES)]
        await bot.change_presence(status=discord.Status.online, activity=activity)

# -----------------------------
# Welcome new users when they gain the Aurum role
# -----------------------------
async def welcome_user(member: discord.Member, max_attempts: int = 3, retry_delay: int = 20):
    if member.id in _user_thread_ids:
        return

    db_user_id = get_user_id_by_discord(member.id)
    agent_id = get_effective_agent(db_user_id)
    ci_token = f"{member.id}-welcome"

    welcome_prompt = (
        f"user {member.display_name} just connected and gained the '{AURUM_ROLE_NAME}' role. "
        f"Welcome them warmly to their personal 1:1 Aurum thread. "
        f"Look up their daily horoscope using the `daily_horoscope` MCP tool, "
        f"and then generate a matching artistic horoscope image for them using the `generate_image` MCP tool "
        f"(pass user=\"{member.display_name}\" and description=\"daily-horoscope\"). "
        f"Include the exact `[IMAGE:...]` tag in your reply."
    )

    for attempt in range(1, max_attempts + 1):
        try:
            response = await run_assist_with_fast_retry(
                welcome_prompt,
                agent=agent_id,
                ci=ci_token,
                discord_id=member.id,
                max_retries=2,
                fast_error_window=2.0,
                pause_seconds=3.0,
            )
            if not response or response.strip().lower() in ("request timed out", ""):
                raise RuntimeError(f"Empty or timed-out response from Assist: {repr(response)}")

            clean_response, files = extract_image_files(response)
            welcome_header = f"✨ Welcome {member.mention}! This is your private 1:1 thread with Aurum.\n\n"
            full_text = welcome_header + (clean_response or "")
            chunks = [full_text[i:i + 2000] for i in range(0, len(full_text), 2000)] if full_text else [""]

            thread, created_now = await get_or_create_user_thread(
                member.guild,
                member,
                chunks[0],
                files=files if files else None,
            )
            if not thread:
                raise RuntimeError(f"Could not create forum thread for {member.id}")

            start_idx = 1 if created_now else 0
            for idx in range(start_idx, len(chunks)):
                chunk_files = files if (idx == 0 and not created_now and files) else None
                await thread.send(content=chunks[idx] or None, files=chunk_files)
            return
        except Exception as e:
            print(f"[DEBUG][WELCOME] Attempt {attempt}/{max_attempts} failed for {member.id}: {e}")
            if attempt < max_attempts:
                await asyncio.sleep(retry_delay)

@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    if not after.guild or after.guild.id != TARGET_GUILD_ID:
        return
    before_roles = {r.name for r in before.roles}
    after_roles = {r.name for r in after.roles}
    if AURUM_ROLE_NAME in (after_roles - before_roles):
        await welcome_user(after)

# -----------------------------
# Temple Ecosystem helpers
# -----------------------------
def award_karma_by_discord_id(discord_id: int, event_type: str, reason: str = "") -> int:
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM karma_rules WHERE event_type=%s AND enabled=1 LIMIT 1",
                    (event_type,),
                )
                rule = cur.fetchone()
                if not rule:
                    return 0
                cur.execute("SELECT id FROM users WHERE discord_id=%s LIMIT 1", (discord_id,))
                user = cur.fetchone()
                if not user:
                    return 0
                uid, delta = user["id"], int(rule["karma_amount"])
                cur.execute(
                    "INSERT INTO user_karma (user_id, balance) VALUES (%s,%s) "
                    "ON DUPLICATE KEY UPDATE balance=balance+VALUES(balance)",
                    (uid, delta),
                )
                cur.execute(
                    "INSERT INTO karma_ledger (user_id, temple_id, delta, reason, source) "
                    "VALUES (%s,NULL,%s,%s,'discord')",
                    (uid, delta, reason or event_type),
                )
                return delta
        finally:
            conn.close()
    except Exception as e:
        print(f"[DEBUG][KARMA] award_karma error: {e}")
        return 0

async def post_temple_intro_by_slug(guild: discord.Guild, god_slug: str) -> int | None:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM temples WHERE god_slug=%s LIMIT 1", (god_slug,))
            temple = cur.fetchone()
    finally:
        conn.close()

    if not temple:
        return None
    if temple.get("discord_thread_id"):
        return int(temple["discord_thread_id"])

    forum = guild.get_channel(TEMPLE_FORUM_ID)
    if forum is None:
        try:
            forum = await guild.fetch_channel(TEMPLE_FORUM_ID)
        except Exception:
            return None

    banner_path = temple.get("banner_image_path")
    files = [discord.File(banner_path)] if banner_path and os.path.isfile(banner_path) else []
    temple_url = f"{TEMPLE_BASE_URL}{temple['god_slug']}"
    content = (
        f"**Temple of {temple['god_name']}**\n"
        f"{(temple.get('summary') or '')[:1500]}\n\n"
        f"Online Temple: {temple_url}\n"
        f"Wikipedia: {temple['wikipedia_url']}"
    )
    created = await forum.create_thread(
        name=f"Temple of {temple['god_name']}",
        content=content,
        files=files,
    )
    thread_id = created.thread.id

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("UPDATE temples SET discord_thread_id=%s WHERE id=%s", (thread_id, temple["id"]))
    finally:
        conn.close()
    return thread_id

@bot.command(name="temple_intro")
async def temple_intro_cmd(ctx, god_slug: str):
    tid = await post_temple_intro_by_slug(ctx.guild, god_slug.strip().lower())
    if tid:
        await send_cmd_reply(ctx, f"✅ Posted temple introduction thread: <#{tid}>")
    else:
        await send_cmd_reply(ctx, f"❌ Could not post intro thread for `{god_slug}`.")

# -----------------------------
# On-demand Private 1:1 Chat Channels
# -----------------------------
def _get_private_owner_id(channel: discord.TextChannel) -> int | None:
    if channel.category_id != PRIVATE_CATEGORY_ID or not channel.topic:
        return None
    m = re.search(r"owner:(\d+)", channel.topic)
    return int(m.group(1)) if m else None

@bot.command(name="privCreate", aliases=["private"])
async def priv_create(ctx, *, name: str = None):
    guild = ctx.guild
    category = guild.get_channel(PRIVATE_CATEGORY_ID)
    if not isinstance(category, discord.CategoryChannel):
        await send_cmd_reply(ctx, f"❌ Private category `{PRIVATE_CATEGORY_ID}` not found.")
        return

    for ch in category.text_channels:
        if _get_private_owner_id(ch) == ctx.author.id:
            await send_cmd_reply(ctx, f"You already have a private channel: {ch.mention}")
            return

    slug = (
        re.sub(r"[^a-z0-9-]+", "-", (name or f"priv-{ctx.author.display_name}").lower()).strip("-")[:50]
        or f"priv-{ctx.author.id}"
    )
    overwrites = {
        guild.default_role: discord.PermissionOverwrite(view_channel=False),
        ctx.author: discord.PermissionOverwrite(
            view_channel=True,
            send_messages=True,
            read_message_history=True,
            attach_files=True,
            embed_links=True,
        ),
        guild.me: discord.PermissionOverwrite(
            view_channel=True,
            send_messages=True,
            manage_channels=True,
            read_message_history=True,
        ),
    }

    channel = await guild.create_text_channel(
        name=slug,
        category=category,
        overwrites=overwrites,
        topic=f"owner:{ctx.author.id} | On-demand private chat",
        reason=f"Private channel created by {ctx.author}",
    )
    await channel.send(
        f"🔒 Private channel ready for {ctx.author.mention}.\n"
        f"• `!privInvite @user` — invite someone\n"
        f"• `!privKick @user` — remove someone\n"
        f"• `!privDestroy` — delete this channel\n"
        f"• Mention `@aurum` to talk here."
    )
    if ctx.channel.id != channel.id:
        await send_cmd_reply(ctx, f"✅ Created your private channel: {channel.mention}")

@bot.command(name="privInvite")
async def priv_invite(ctx, member: discord.Member):
    owner_id = _get_private_owner_id(ctx.channel)
    if owner_id is None:
        await send_cmd_reply(ctx, "❌ Run this inside your private channel.")
        return
    if ctx.author.id != owner_id:
        await ctx.send("🚫 Only the channel owner can invite users.")
        return
    await ctx.channel.set_permissions(
        member,
        view_channel=True,
        send_messages=True,
        read_message_history=True,
        attach_files=True,
        embed_links=True,
        reason=f"Invited by {ctx.author}",
    )
    await ctx.send(f"✅ Invited {member.mention} to this private channel.")

@bot.command(name="privKick")
async def priv_kick(ctx, member: discord.Member):
    owner_id = _get_private_owner_id(ctx.channel)
    if owner_id is None:
        await send_cmd_reply(ctx, "❌ Run this inside your private channel.")
        return
    if ctx.author.id != owner_id:
        await ctx.send("🚫 Only the channel owner can remove users.")
        return
    if member.id == owner_id:
        await ctx.send("You can't remove yourself—use `!privDestroy` to delete the channel.")
        return
    await ctx.channel.set_permissions(member, overwrite=None, reason=f"Removed by {ctx.author}")
    await ctx.send(f"👋 Removed {member.mention} from this private channel.")

@bot.command(name="privDestroy")
async def priv_destroy(ctx):
    owner_id = _get_private_owner_id(ctx.channel)
    if owner_id is None:
        await send_cmd_reply(ctx, "❌ Run this inside your private channel.")
        return
    if ctx.author.id != owner_id:
        await ctx.send("🚫 Only the channel owner can destroy this channel.")
        return
    await ctx.send("💥 Destroying channel in 3 seconds...")
    await asyncio.sleep(3)
    await ctx.channel.delete(reason=f"Destroyed by owner {ctx.author}")

# -----------------------------
# Gnostic Question Status Reactions (❓ unanswered / ✅ answered)
# -----------------------------
async def sync_gnostic_question_reactions():
    if not GNOSTIC_QUESTION_CHANNEL_ID:
        return
    channel = bot.get_channel(GNOSTIC_QUESTION_CHANNEL_ID)
    if channel is None:
        try:
            channel = await bot.fetch_channel(GNOSTIC_QUESTION_CHANNEL_ID)
        except Exception as e:
            print(f"[DEBUG][GNOSTIC] Could not fetch channel {GNOSTIC_QUESTION_CHANNEL_ID}: {e}")
            return

    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, discord_message_id, status
                    FROM aurum_thoughts
                    WHERE origin_kind='question'
                      AND discord_message_id IS NOT NULL
                      AND discord_message_id != ''
                    """
                )
                rows = cur.fetchall()
        finally:
            conn.close()
    except Exception as e:
        print(f"[DEBUG][GNOSTIC] Failed to query aurum_thoughts for reactions: {e}")
        return

    updated = 0
    for row in rows:
        try:
            msg_id = int(row["discord_message_id"])
            msg = await channel.fetch_message(msg_id)
        except (ValueError, discord.NotFound):
            continue
        except Exception as e:
            print(f"[DEBUG][GNOSTIC] fetch_message failed for {row['discord_message_id']}: {e}")
            continue

        answered = (row.get("status") or "").lower() == "completed"
        target_emoji = "✅" if answered else "❓"
        remove_emoji = "❓" if answered else "✅"

        try:
            existing = {str(r.emoji) for r in msg.reactions if r.me}
            if remove_emoji in existing:
                await msg.remove_reaction(remove_emoji, bot.user)
            if target_emoji not in existing:
                await msg.add_reaction(target_emoji)
                updated += 1
        except Exception as e:
            print(f"[DEBUG][GNOSTIC] Reaction update failed for {msg_id}: {e}")

    print(f"[DEBUG][GNOSTIC] Reaction sync complete: {len(rows)} question(s) checked, {updated} updated.")

# -----------------------------
# On ready & Run
# -----------------------------
@bot.event
async def on_ready():
    guilds = [(g.name, g.id) for g in bot.guilds]
    print(f"[DEBUG] {bot.user} (id={bot.user.id}) connected! Guilds: {guilds}")
    if not rotate_status.is_running():
        rotate_status.start()
    if not bluesky_inbox_loop.is_running():
        bluesky_inbox_loop.start()
    #if not mothbook_mirror_loop.is_running():
    #    mothbook_mirror_loop.start()
    #if not mothbook_full_sync_loop.is_running():
    #    mothbook_full_sync_loop.start()
    if not song_delivery_loop.is_running():
        song_delivery_loop.start()
    await sync_gnostic_question_reactions()

    guild = bot.get_guild(TARGET_GUILD_ID)
    if guild:
        missing = [
            m for m in guild.members
            if not m.bot
            and any(r.name == AURUM_ROLE_NAME for r in m.roles)
            and m.id not in _user_thread_ids
        ]
        print(f"[DEBUG][WELCOME] Startup check: {len(missing)} member(s) with '{AURUM_ROLE_NAME}' missing from {THREADS_FILE}.")
        for member in missing:
            await welcome_user(member)

        try:
            conn = get_db_connection()
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT god_slug FROM temples WHERE discord_thread_id IS NULL OR discord_thread_id = 0")
                    missing_temples = cur.fetchall()
            finally:
                conn.close()
            print(f"[DEBUG][TEMPLE] Startup check: {len(missing_temples)} temple(s) missing a Discord thread.")
            for row in missing_temples:
                await post_temple_intro_by_slug(guild, row["god_slug"])
        except Exception as e:
            print(f"[DEBUG][TEMPLE] Startup check failed: {e}")

if __name__ == "__main__":
    if not TOKEN:
        print("[ERROR] DISCORD_TOKEN not set.")
        sys.exit(1)
    print("[DEBUG] Starting Discord bot...")
    bot.run(TOKEN)

