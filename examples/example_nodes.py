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


def is_short(text: str, limit: int = 5) -> bool:
    """条件节点：输出 truthy/falsy，供 ``_when_`` 求值。"""
    return len(text) < limit


def uppercase_until(text: str, limit: int = 5) -> dict:
    """返回值断路演示：文本长度达到 ``limit`` 时在返回值中携带 ``_stop_``。"""
    cleaned = text.strip()
    return {"_res_": cleaned.upper(), "_stop_": len(cleaned) >= limit}
