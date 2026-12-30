#!/usr/bin/env python3
"""
Standardized per-user file storage for Aurum:
  /home/sophia/awowo/aurum-files/<user>/images/
  /home/sophia/awowo/aurum-files/<user>/music/
"""

import os
import re
import shutil
from pathlib import Path

AURUM_FILES_ROOT = Path(
    os.getenv("AURUM_FILES_ROOT", "/home/sophia/awowo/aurum-files")
).resolve()

ALLOWED_CATEGORIES = {"images", "music"}


def sanitize_user(user: str) -> str:
    """Turn a username/handle/ID into a safe directory name."""
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "_", str(user or "aurum")).strip("._-")
    return (cleaned or "aurum").lower()


def get_user_dir(user: str, category: str) -> Path:
    """
    Return /home/sophia/awowo/aurum-files/<user>/<category>,
    creating it if it doesn't exist.
    """
    cat = str(category).strip().lower()
    if cat not in ALLOWED_CATEGORIES:
        raise ValueError(f"Unsupported category '{category}'. Use one of: {sorted(ALLOWED_CATEGORIES)}")

    target = (AURUM_FILES_ROOT / sanitize_user(user) / cat).resolve()
    if AURUM_FILES_ROOT not in target.parents:
        raise ValueError("Invalid target path outside AURUM_FILES_ROOT")

    target.mkdir(parents=True, exist_ok=True)
    return target


def get_images_dir(user: str = "aurum") -> Path:
    return get_user_dir(user, "images")


def get_music_dir(user: str = "aurum") -> Path:
    return get_user_dir(user, "music")


def save_user_file(src_path: str | Path, user: str, category: str, filename: str | None = None, move: bool = False) -> Path:
    """Copy (or move) an existing file into /home/sophia/awowo/aurum-files/<user>/<category>/."""
    src = Path(src_path)
    if not src.is_file():
        raise FileNotFoundError(f"Source file not found: {src}")

    dst_dir = get_user_dir(user, category)
    safe_name = os.path.basename(filename or src.name)
    dst = dst_dir / safe_name

    if src.resolve() == dst.resolve():
        return dst

    if move:
        shutil.move(str(src), str(dst))
    else:
        shutil.copy2(str(src), str(dst))
    return dst


def save_user_bytes(data: bytes, user: str, category: str, filename: str) -> Path:
    """Write raw bytes (e.g., downloaded image or audio track) directly to user storage."""
    dst_dir = get_user_dir(user, category)
    dst = dst_dir / os.path.basename(filename)
    dst.write_bytes(data)
    return dst


def list_user_files(user: str, category: str) -> list[Path]:
    """List all files in /home/sophia/awowo/aurum-files/<user>/<category>/."""
    dst_dir = get_user_dir(user, category)
    return sorted(p for p in dst_dir.iterdir() if p.is_file())


if __name__ == "__main__":
    print("Root:", AURUM_FILES_ROOT)
    print("Aurum images:", get_images_dir("aurum"))
    print("Aurum music:", get_music_dir("aurum"))
