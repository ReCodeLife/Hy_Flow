"""con_dag.ops：内置胶水算子。

约定：
- 算子都是模块级 callable，YAML 以 ``_target_: con_dag.ops.<name>`` 引用
- 返回值为映射（``collections.abc.Mapping``）时返回 ``{"_res_": <数据>}`` 信封，
  否则直接返回原值；避免数据里的 ``_res_`` / ``_stop_`` 被引擎误判
- 文件类算子的相对路径以构建期注入的 ``base_dir`` 解析（缺省为 ``Path.cwd()``），
  绝对路径仅做 ``resolve()`` 规范化；``save_*`` 返回解析后的绝对路径字符串
- 算子不捕获原生异常，由执行引擎统一包装为 ``NodeExecutionError``
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from jsonpath_ng.ext import parse as _parse_jsonpath
from omegaconf import OmegaConf

logger = logging.getLogger("con_dag")

#: 区分"未提供默认值"与"默认值为 None"的哨兵
_MISSING = object()

__all__ = [
    "load_yaml",
    "load_json",
    "load_text",
    "jsonpath",
    "jsonpath_all",
    "pack",
    "merge_dicts",
    "concat_lists",
    "cli_args",
    "save_yaml",
    "save_json",
    "save_text",
    "echo",
]


def _resolve_path(path: str | Path, base_dir: str | Path | None) -> Path:
    """解析文件路径：绝对路径仅规范化，相对路径以基准目录拼接。"""
    p = Path(path).expanduser()
    if not p.is_absolute():
        p = Path(base_dir) if base_dir is not None else Path.cwd()
        p = p / Path(path).expanduser()
    return p.resolve()


def _envelope(value: Any) -> Any:
    """映射套 ``{"_res_": ...}`` 信封，非映射原样返回。"""
    if isinstance(value, Mapping):
        return {"_res_": value}
    return value


def load_yaml(
    path: str | Path,
    resolve: bool = False,
    base_dir: str | Path | None = None,
) -> Any:
    """读取 YAML 文件。

    ``resolve=False``（默认）把文件当纯数据，``${...}`` 插值保留字面量；
    ``resolve=True`` 时解析插值。
    """
    p = _resolve_path(path, base_dir)
    cfg = OmegaConf.load(str(p))
    data = OmegaConf.to_container(cfg, resolve=resolve)
    return _envelope(data)


def load_json(
    path: str | Path,
    encoding: str = "utf-8",
    base_dir: str | Path | None = None,
) -> Any:
    """读取 JSON 文件（stdlib，UTF-8 默认）。"""
    p = _resolve_path(path, base_dir)
    data = json.loads(p.read_text(encoding=encoding))
    return _envelope(data)


def load_text(
    path: str | Path,
    encoding: str = "utf-8",
    base_dir: str | Path | None = None,
) -> str:
    """读取文本文件，返回裸字符串。"""
    p = _resolve_path(path, base_dir)
    return p.read_text(encoding=encoding)


def jsonpath(data: Any, expr: str, default: Any = _MISSING) -> Any:
    """JSONPath 取单值：要求 0 或 1 个匹配。

    - 恰好 1 个匹配：返回该值（映射套信封）
    - 0 个匹配：提供 ``default`` 则返回它，否则抛 ``KeyError``
    - ≥2 个匹配：抛 ``ValueError``，提示改用 ``jsonpath_all``
    """
    matches = _parse_jsonpath(expr).find(data)
    if len(matches) == 1:
        return _envelope(matches[0].value)
    if not matches:
        if default is not _MISSING:
            return _envelope(default)
        raise KeyError(f"JSONPath 表达式 {expr!r} 未匹配到任何值")
    raise ValueError(
        f"JSONPath 表达式 {expr!r} 匹配到 {len(matches)} 个值，"
        f"请改用 jsonpath_all"
    )


def jsonpath_all(data: Any, expr: str) -> list[Any]:
    """JSONPath 取全部匹配值，返回列表（零匹配为空列表）。"""
    return [match.value for match in _parse_jsonpath(expr).find(data)]


def pack(**kwargs: Any) -> dict[str, Any]:
    """把命名输入打包为 dict。"""
    return {"_res_": dict(kwargs)}


def merge_dicts(**dicts: Any) -> dict[str, Any]:
    """按 ``_input_`` 键顺序浅合并若干映射，后者覆盖同名键；零输入返回空 dict。"""
    merged: dict[str, Any] = {}
    for key, value in dicts.items():
        if not isinstance(value, Mapping):
            raise TypeError(
                f"merge_dicts 的输入 '{key}' 必须是映射，实际为 {type(value).__name__}"
            )
        merged.update(value)
    return {"_res_": merged}


def concat_lists(**lists: Any) -> list[Any]:
    """按 ``_input_`` 键顺序拼接若干序列（排除字符串/字节串）；零输入返回空 list。"""
    result: list[Any] = []
    for key, value in lists.items():
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
            raise TypeError(
                f"concat_lists 的输入 '{key}' 必须是序列（排除字符串/字节串），"
                f"实际为 {type(value).__name__}"
            )
        result.extend(value)
    return result


def cli_args(
    argv: list[str] | None = None,
    typed: bool = False,
    prefix: str | None = None,
) -> dict[str, Any]:
    """把 ``--`` 长选项解析为 dict。

    - ``argv=None`` 时读取 ``sys.argv[1:]``
    - 支持 ``--key=value``、``--key value``、无值开关 ``--flag``（值为 ``True``）
    - 位置参数一律忽略
    - ``typed=False``（默认）时所有值保持字符串；``typed=True`` 时尝试 JSON 解析
    - ``prefix`` 非空时只保留带该前缀的键，并在结果键中剥离前缀
    - 重复键后者覆盖
    """
    if argv is None:
        argv = sys.argv[1:]

    parsed: dict[str, Any] = {}
    index = 0
    while index < len(argv):
        token = argv[index]
        if not token.startswith("--"):
            index += 1
            continue

        body = token[2:]
        if "=" in body:
            key, value = body.split("=", 1)
            index += 1
        else:
            key = body
            if index + 1 < len(argv) and not argv[index + 1].startswith("--"):
                value = argv[index + 1]
                index += 2
            else:
                value = True
                index += 1

        if prefix:
            if not key.startswith(prefix):
                continue
            key = key[len(prefix):]

        if typed and isinstance(value, str):
            try:
                value = json.loads(value)
            except (TypeError, ValueError):
                pass

        parsed[key] = value

    return {"_res_": parsed}


def save_yaml(
    data: Any,
    path: str | Path,
    base_dir: str | Path | None = None,
) -> str:
    """把数据序列化为 YAML 并写入文件，返回绝对路径字符串。"""
    p = _resolve_path(path, base_dir)
    text = OmegaConf.to_yaml(OmegaConf.create(data))
    p.write_text(text, encoding="utf-8")
    return str(p)


def save_json(
    data: Any,
    path: str | Path,
    indent: int = 2,
    base_dir: str | Path | None = None,
) -> str:
    """把数据序列化为 JSON 并以 UTF-8 写入（保留非 ASCII），返回绝对路径字符串。"""
    p = _resolve_path(path, base_dir)
    text = json.dumps(data, ensure_ascii=False, indent=indent)
    p.write_text(text, encoding="utf-8")
    return str(p)


def save_text(
    text: str,
    path: str | Path,
    encoding: str = "utf-8",
    base_dir: str | Path | None = None,
) -> str:
    """把文本写入文件，返回绝对路径字符串。"""
    p = _resolve_path(path, base_dir)
    p.write_text(text, encoding=encoding)
    return str(p)


def echo(value: Any, label: str | None = None) -> Any:
    """原值透传，并在 ``con_dag`` logger 上记一条 INFO。"""
    if label is None:
        logger.info("%r", value)
    else:
        logger.info("%s: %r", label, value)
    return value
