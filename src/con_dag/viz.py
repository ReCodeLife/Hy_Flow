"""结构图导出：把已构建的工作流导出为 mermaid 文本，并按后缀落盘或渲染。

职责边界：
- ``to_mermaid`` 只做纯文本生成，零新增运行时依赖，同一输入输出逐字符相同
- ``render_diagram`` 按目标后缀分流：文本后缀直接写入，其余交给可选依赖 ``mermaidx``
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Iterable

from .errors import ConfigError, VizDependencyError

if TYPE_CHECKING:  # 仅类型检查期使用，避免运行期循环导入
    from . import Workflow
    from .config import Node

#: 合法布局方向
DIRECTIONS = ("TD", "BT", "LR", "RL")

#: 边类型 → 线条颜色（公开常量，不提供任何运行期配置入口）
EDGE_COLORS = {
    "input": "#3b82f6",
    "when": "#f59e0b",
    "require": "#94a3b8",
}

#: 边在文本中的固定分组顺序
_EDGE_KINDS = ("input", "when", "require")

#: 纯文本落盘后缀，不需要任何渲染依赖
_TEXT_SUFFIXES = frozenset({".mmd", ".mermaid"})

#: 需要渲染的后缀：栅格与矢量
_RASTER_SUFFIXES = frozenset({".png", ".jpg", ".jpeg"})
_VECTOR_SUFFIXES = frozenset({".svg", ".pdf"})
_RENDER_SUFFIXES = _RASTER_SUFFIXES | _VECTOR_SUFFIXES

#: 全部支持的后缀（错误信息用）
_SUPPORTED_SUFFIXES = _TEXT_SUFFIXES | _RENDER_SUFFIXES

#: 标签转义表：``#`` 必须最先处理，否则后续生成的实体里的 ``#`` 会被二次转义
_ESCAPE_MAP = {
    "#": "#35;",
    "&": "#amp;",
    "<": "#lt;",
    ">": "#gt;",
    '"': "#quot;",
}


def to_mermaid(workflow: "Workflow", *, direction: str = "TD") -> str:
    """把已构建、已校验的工作流导出为 mermaid ``flowchart`` 文本。"""
    if direction not in DIRECTIONS:
        raise ConfigError(
            f"非法的 direction: {direction!r}，合法取值为 {', '.join(DIRECTIONS)}"
        )

    order = workflow.topological_order
    ids = {name: f"n{index}" for index, name in enumerate(order)}
    short_names = _short_names(workflow.nodes)

    lines = [f"flowchart {direction}"]
    lines.extend(
        f'    {ids[name]}["{_label(workflow.nodes[name], short_names[name])}"]'
        for name in order
    )

    grouped = _grouped_edges(workflow.nodes, order)
    edge_lines: list[str] = []
    style_lines: list[str] = []
    edge_index = 0
    for kind in _EDGE_KINDS:
        edges = grouped[kind]
        if not edges:
            continue
        edge_lines.extend(
            f"    {ids[upstream]} --> {ids[target]}" for upstream, target in edges
        )
        indices = ",".join(
            str(index) for index in range(edge_index, edge_index + len(edges))
        )
        style_lines.append(
            f"    linkStyle {indices} stroke:{EDGE_COLORS[kind]},stroke-width:2px"
        )
        edge_index += len(edges)

    if edge_lines:
        lines.append("")
        lines.extend(edge_lines)

    if style_lines:
        lines.append("")
        lines.extend(style_lines)

    outputs = set(workflow.outputs or ())
    output_ids = [ids[name] for name in order if name in outputs]
    if output_ids:
        lines.append("")
        lines.append("    classDef output stroke-width:3px")
        lines.extend(f"    class {node_id} output" for node_id in output_ids)

    return "\n".join(lines) + "\n"


def render_diagram(
    source: str,
    path: str | Path,
    *,
    theme: str | None = None,
    scale: float | None = None,
) -> str:
    """把 mermaid 源文本写入 ``path``，返回解析后的绝对路径字符串。

    - ``.mmd`` / ``.mermaid``：UTF-8 纯文本写入，不导入 ``mermaidx``
    - ``.svg`` / ``.png`` / ``.jpg`` / ``.jpeg`` / ``.pdf``：经可选依赖 ``mermaidx`` 渲染
    - ``scale`` 仅适用于栅格格式（``.png`` / ``.jpg`` / ``.jpeg``）
    """
    target = Path(path).expanduser()
    suffix = target.suffix.lower()

    if suffix in _TEXT_SUFFIXES:
        _ensure_scale_not_used(scale, suffix)
        target.write_text(source, encoding="utf-8")
        return str(target.resolve())

    if suffix not in _RENDER_SUFFIXES:
        raise ConfigError(
            f"不支持的导出后缀: {suffix or '（无后缀）'}；"
            f"支持: {_suffix_text(_SUPPORTED_SUFFIXES)}"
        )

    _ensure_scale_not_used(scale, suffix)

    try:
        import mermaidx
    except ImportError as exc:
        raise VizDependencyError(
            '渲染结构图需要可选依赖 mermaidx，请先安装：pip install "con_dag[viz]"'
        ) from exc

    diagram = mermaidx.render(source, theme=theme)
    absolute = str(target.resolve())
    if scale is None:
        diagram.save(absolute)
    else:
        diagram.save(absolute, scale=scale)
    return absolute


def _ensure_scale_not_used(scale: float | None, suffix: str) -> None:
    """``scale`` 只允许与栅格后缀组合，其余组合显式报错而不是静默忽略。"""
    if scale is None or suffix in _RASTER_SUFFIXES:
        return
    raise ConfigError(
        f"scale 仅适用于栅格格式（{_suffix_text(_RASTER_SUFFIXES)}），"
        f"不能与 {suffix or '（无后缀）'} 组合"
    )


def _suffix_text(suffixes: Iterable[str]) -> str:
    return " / ".join(sorted(suffixes))


def _label(node: "Node", short_name: str) -> str:
    """节点标签：``节点名[ [stop]]<br/>短名``，两段均做 HTML 实体转义。"""
    name = _escape(node.name)
    if node.stop_fn is not None:
        name += " [stop]"
    return f"{name}<br/>{_escape(short_name)}"


def _escape(text: str) -> str:
    """转义 mermaid 标签中的特殊字符，并把换行替换为空格。"""
    for char, entity in _ESCAPE_MAP.items():
        text = text.replace(char, entity)
    return text.replace("\r\n", " ").replace("\r", " ").replace("\n", " ")


def _short_names(nodes: dict[str, "Node"]) -> dict[str, str]:
    """按「末一段 → 末两段 → 完整路径」逐级升级派生短名。

    结果只依赖全体 ``_target_`` 的集合，与节点书写顺序无关。
    """
    targets = {name: node.target for name, node in nodes.items()}
    result: dict[str, str] = {}
    pending = dict(targets)

    for parts_count in (1, 2):
        if not pending:
            break
        candidate = {
            name: _tail(target, parts_count) for name, target in pending.items()
        }
        counts = Counter(candidate.values())
        for name, short in candidate.items():
            if counts[short] == 1:
                result[name] = short
        pending = {
            name: target for name, target in pending.items() if name not in result
        }

    # 两级升级后仍冲突的节点退回完整路径
    result.update(pending)
    return result


def _tail(target: str, parts_count: int) -> str:
    return ".".join(target.split(".")[-parts_count:])


def _grouped_edges(
    nodes: dict[str, "Node"],
    order: list[str],
) -> dict[str, list[tuple[str, str]]]:
    """按 ``input`` / ``when`` / ``require`` 分组收集边，组内按拓扑序排序。

    边数据取自 ``Node`` 字段而非遍历 ``MultiDiGraph``：``inputs.values()`` 去重后
    与建图规则一一对应，同上游同 kind 只产生一条边。
    """
    position = {name: index for index, name in enumerate(order)}
    grouped: dict[str, list[tuple[str, str]]] = {
        "input": [],
        "when": [],
        "require": [],
    }

    for name in order:
        node = nodes[name]
        for upstream in dict.fromkeys(node.inputs.values()):
            grouped["input"].append((upstream, name))
        if node.when is not None:
            grouped["when"].append((node.when, name))
        for upstream in node.requires:
            grouped["require"].append((upstream, name))

    for edges in grouped.values():
        edges.sort(key=lambda edge: (position[edge[1]], position[edge[0]]))
    return grouped
