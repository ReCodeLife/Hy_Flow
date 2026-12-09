"""示例节点库：load → transform → save。"""

from __future__ import annotations

from pathlib import Path


def load_text(path: str) -> str:
    return Path(path).read_text(encoding="utf-8")


def uppercase(text: str) -> str:
    return text.upper()


def save_text(text: str, path: str) -> str:
    Path(path).write_text(text, encoding="utf-8")
    return path
