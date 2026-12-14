"""dag-construction：从节点配置构建 networkx DAG，并在构图阶段完成静态校验。

构图阶段一次性暴露所有静态错误（引用不存在、同名冲突、依赖环、outputs 未知、
并行区域不收敛/不闭合/嵌套/重叠），进入执行前不再做静态检查。
"""

from __future__ import annotations

from typing import Iterable

import networkx as nx

from .config import Node
from .errors import ConfigError, GraphError, ParallelRegionError
from .parallel import RegionPlan, RegionSpec, is_gather, is_parallel_start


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


def find_parallel_regions(
    nodes: dict[str, Node],
    graph: nx.MultiDiGraph,
    outputs: Iterable[str] | None = None,
    base_dir: str | None = None,
) -> dict[str, RegionPlan]:
    """识别全部并行区域并返回 ``起点名 → RegionPlan``。

    每个区域用双向截断差集校验收敛：

    ``F = descendants(S) - descendants(G) - {G}``、
    ``B = ancestors(G) - ancestors(S) - {S}``、
    ``R = F ∩ B``；``F - B`` / ``B - F`` 非空即拒绝。同时对区域做结构约束
    （禁嵌套、终点单一认领、区域两两不重叠）并校验 ``outputs`` 引用限制。
    """
    starts = [
        name for name in topological_order(graph) if is_parallel_start(nodes[name])
    ]
    plans: dict[str, RegionPlan] = {}
    claimed_ends: dict[str, str] = {}
    body_owners: dict[str, str] = {}

    for start in starts:
        plan = _build_region_plan(start, nodes, graph, base_dir)

        owner = claimed_ends.get(plan.end_name)
        if owner is not None:
            raise ParallelRegionError(
                f"并行区域终点 '{plan.end_name}' 已被起点 '{owner}' 认领，"
                f"起点 '{start}' 不能重复认领"
            )
        claimed_ends[plan.end_name] = start

        overlap = sorted(set(plan.body_names) & set(body_owners))
        if overlap:
            raise ParallelRegionError(
                f"并行区域 '{start}' 与 '{body_owners[overlap[0]]}' 的 body 重叠，"
                "涉及节点: " + ", ".join(f"'{name}'" for name in overlap)
            )
        for body_name in plan.body_names:
            body_owners[body_name] = start

        plans[start] = plan

    if outputs is not None:
        _validate_region_outputs(plans, outputs)
    return plans


def _build_region_plan(
    start: str,
    nodes: dict[str, Node],
    graph: nx.MultiDiGraph,
    base_dir: str | None,
) -> RegionPlan:
    end = nodes[start].region_end
    if not isinstance(end, str) or end not in nodes:
        raise ParallelRegionError(
            f"并行区域起点 '{start}' 的 'end' 指向不存在的节点 {end!r}"
        )
    if not is_gather(nodes[end]):
        raise ParallelRegionError(
            f"并行区域起点 '{start}' 的 'end' 必须指向 gather 节点，'{end}' 不是"
        )

    gather_node = nodes[end]
    for param, upstream in gather_node.inputs.items():
        if upstream == start:
            raise ConfigError(
                f"并行区域终点 '{end}' 不得直接以起点 '{start}' 为输入"
                f"（形参 '{param}'）；请引用 body 节点"
            )

    descendants_start = nx.descendants(graph, start)
    if end not in descendants_start:
        raise ParallelRegionError(
            f"并行区域终点 '{end}' 从起点 '{start}' 不可达"
        )

    forward = descendants_start - nx.descendants(graph, end) - {end}
    backward = nx.ancestors(graph, end) - nx.ancestors(graph, start) - {start}
    forward_only = forward - backward
    backward_only = backward - forward

    if forward_only:
        raise ParallelRegionError(
            f"并行区域 '{start}' → '{end}' 存在发散分支（起点可达但不通向终点）: "
            + ", ".join(f"'{name}'" for name in sorted(forward_only))
        )
    if backward_only:
        raise ParallelRegionError(
            f"并行区域 '{start}' → '{end}' 存在外部注入节点（通向终点但不从起点可达）: "
            + ", ".join(f"'{name}'" for name in sorted(backward_only))
        )

    body = forward & backward
    if not body:
        raise ParallelRegionError(
            f"并行区域 '{start}' → '{end}' 的 body 为空（起点与终点之间没有节点）"
        )

    nested = sorted(
        name
        for name in body
        if is_parallel_start(nodes[name]) or is_gather(nodes[name])
    )
    if nested:
        raise ParallelRegionError(
            f"不支持嵌套并行区域：区域 '{start}' 的 body 中出现端点节点 "
            + ", ".join(f"'{name}'" for name in nested)
        )

    body_names = tuple(name for name in topological_order(graph) if name in body)
    egress_names = tuple(dict.fromkeys(gather_node.inputs.values()))
    region_spec = RegionSpec(
        start_name=start,
        egress_names=egress_names,
        body=tuple(nodes[name].to_spec() for name in body_names),
        base_dir=base_dir,
    )
    return RegionPlan(
        start_name=start,
        end_name=end,
        body_names=body_names,
        egress_names=egress_names,
        region_spec=region_spec,
        executor=nodes[start].executor,
    )


def _validate_region_outputs(
    plans: dict[str, RegionPlan],
    outputs: Iterable[str],
) -> None:
    for plan in plans.values():
        forbidden = {plan.start_name, *plan.body_names}
        bad = [name for name in outputs if name in forbidden]
        if bad:
            raise ParallelRegionError(
                f"outputs 只能引用区域外节点或 gather 终点 '{plan.end_name}'，"
                f"不能引用并行区域 '{plan.start_name}' 的起点或 body 节点: "
                + ", ".join(f"'{name}'" for name in bad)
            )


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
