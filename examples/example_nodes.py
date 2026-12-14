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


def make_numbers(count: int = 8) -> list[int]:
    """并行区域示例：生成待切分的输入列表。"""
    return list(range(count))


def scale_values(part: list[int], factor: int = 2) -> list[int]:
    """并行区域示例：body 节点，对当前分区的每个数值乘 ``factor``。"""
    return [value * factor for value in part]


def flatten_batches(results: dict[str, list]) -> list:
    """并行区域示例：gather 的 reducer，接收 ``{形参名: 各分区结果}`` 并拼平。"""
    return [item for batches in results.values() for batch in batches for item in batch]
