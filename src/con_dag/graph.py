"""dag-construction：从节点配置构建 networkx DAG，并在构图阶段完成静态校验。

构图阶段一次性暴露所有静态错误（引用不存在、同名冲突、依赖环、outputs 未知），
进入执行前不再做静态检查。
"""

from __future__ import annotations

from typing import Iterable

import networkx as nx

from .config import Node
from .errors import ConfigError, GraphError


def build_graph(nodes: dict[str, Node]) -> nx.MultiDiGraph:
    """以节点名为顶点建图，三类边来源（上游 → 当前节点）。

    - ``_input_`` 映射条目：``kind="input"``
    - ``_when_`` 引用：``kind="when"``
    - ``_require_`` 依赖：``kind="require"``

    同一 ``(上游, kind)`` 只保留一条边（``key=kind`` 天然覆盖）；不同来源形成平行边。
    """
    graph = nx.MultiDiGraph()
    graph.add_nodes_from(nodes)
    for name, node in nodes.items():
        for upstream in node.inputs.values():
            graph.add_edge(upstream, name, key="input", kind="input")
        if node.when is not None:
            graph.add_edge(node.when, name, key="when", kind="when")
        for upstream in node.requires:
            graph.add_edge(upstream, name, key="require", kind="require")
    return graph


def validate_graph(
    graph: nx.MultiDiGraph,
    nodes: dict[str, Node],
    outputs: Iterable[str] | None = None,
) -> None:
    """构图期校验：_input_ / _when_ / _require_ 引用存在性、同名冲突、环检测、outputs 引用存在性。"""
    _validate_input_references(nodes)
    _validate_when_references(nodes)
    _validate_require_references(nodes)
    _validate_name_conflicts(nodes)
    _validate_acyclic(graph)
    _validate_outputs(nodes, outputs)


def topological_order(graph: nx.MultiDiGraph) -> list[str]:
    """返回满足依赖约束的节点名序列。"""
    return list(nx.topological_sort(graph))


def _validate_input_references(nodes: dict[str, Node]) -> None:
    for name, node in nodes.items():
        for param, upstream in node.inputs.items():
            if upstream not in nodes:
                raise GraphError(
                    f"节点 '{name}' 的 _input_ 形参 '{param}' 引用了不存在的节点 '{upstream}'"
                )


def _validate_when_references(nodes: dict[str, Node]) -> None:
    for name, node in nodes.items():
        if node.when is not None and node.when not in nodes:
            raise GraphError(
                f"节点 '{name}' 的 _when_ 引用了不存在的节点 '{node.when}'"
            )


def _validate_require_references(nodes: dict[str, Node]) -> None:
    for name, node in nodes.items():
        for upstream in node.requires:
            if upstream not in nodes:
                raise GraphError(
                    f"节点 '{name}' 的 _require_ 引用了不存在的节点 '{upstream}'"
                )


def _validate_name_conflicts(nodes: dict[str, Node]) -> None:
    for name, node in nodes.items():
        conflicts = sorted(set(node.static_kwargs) & set(node.inputs))
        if conflicts:
            conflict_text = ", ".join(f"'{key}'" for key in conflicts)
            raise ConfigError(
                f"节点 '{name}' 的静态参数与 _input_ 形参同名冲突: {conflict_text}"
            )


def _validate_acyclic(graph: nx.MultiDiGraph) -> None:
    try:
        cycle = nx.find_cycle(graph)
    except nx.NetworkXNoCycle:
        return
    involved = sorted({u for u, _, _ in cycle} | {v for _, v, _ in cycle})
    raise GraphError(f"检测到依赖环，涉及节点: {', '.join(involved)}")


def _validate_outputs(nodes: dict[str, Node], outputs: Iterable[str] | None) -> None:
    if outputs is None:
        return
    unknown = [name for name in outputs if name not in nodes]
    if unknown:
        unknown_text = ", ".join(f"'{name}'" for name in unknown)
        raise GraphError(f"outputs 引用了不存在的节点: {unknown_text}")
