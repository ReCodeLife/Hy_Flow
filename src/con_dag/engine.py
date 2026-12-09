"""dag-execution：串行拓扑序执行引擎。

- 按拓扑序遍历，未声明 ``when`` 的节点只调用一次；声明 ``when`` 的节点仅在条件为真时执行
- ``inputs`` 命名映射注入上游输出；静态参数已在构建期由 partial 绑定
- 跳过语义：``when`` 为假或上游被跳过 → 当前节点不调用、不写入 context，沿 ``inputs`` 级联
- fail-fast：任一节点抛异常立即终止，包装为 ``NodeExecutionError`` 后向上抛出，无重试
- ``when`` 求值（``bool(value)``）抛异常时包装为 ``WhenEvaluationError``
- 日志只 emit、不配置：库内不调用 ``basicConfig``、不加 handler、不设级别
"""

from __future__ import annotations

import logging
from typing import Any, Iterable

import networkx as nx

from .config import Node
from .errors import NodeExecutionError, WhenEvaluationError
from .graph import topological_order

logger = logging.getLogger("con_dag")


def execute(
    nodes: dict[str, Node],
    graph: nx.DiGraph,
    outputs: Iterable[str] | None = None,
) -> dict[str, Any]:
    """串行执行全部节点，返回结果上下文（或 outputs 声明的子集）。"""
    context: dict[str, Any] = {}
    skipped: set[str] = set()

    for name in topological_order(graph):
        node = nodes[name]

        # 1) 级联跳过：任一 inputs 上游被跳过
        skipped_upstreams = [up for up in node.inputs.values() if up in skipped]
        if skipped_upstreams:
            skipped.add(name)
            logger.debug(
                "节点 '%s' 因上游节点 %s 被跳过而级联跳过",
                name,
                ", ".join(f"'{up}'" for up in skipped_upstreams),
            )
            continue

        # 2) 条件评估：先确认引用节点已执行（缺失视为 False），再求 truthy
        referenced = node.when
        if referenced is not None:
            if referenced not in context:
                skipped.add(name)
                logger.debug(
                    "节点 '%s' 因 when 引用的节点 '%s' 未执行（被跳过）而被跳过",
                    name,
                    referenced,
                )
                continue
            try:
                condition = bool(context[referenced])
            except Exception as exc:  # noqa: BLE001 - fail-fast，包装后原样抛出
                raise WhenEvaluationError(name, referenced, exc) from exc
            if not condition:
                skipped.add(name)
                logger.debug(
                    "节点 '%s' 的 when 条件为假（引用节点 '%s'），跳过",
                    name,
                    referenced,
                )
                continue

        kwargs = {param: context[upstream] for param, upstream in node.inputs.items()}
        try:
            context[name] = node.fn(**kwargs)
        except Exception as exc:  # noqa: BLE001 - fail-fast，统一包装后原样抛出
            raise NodeExecutionError(name, exc) from exc

    if outputs is None:
        return context

    missing = [name for name in outputs if name not in context]
    if missing:
        logger.warning(
            "以下输出节点未执行（可能被跳过）: %s",
            ", ".join(f"'{name}'" for name in missing),
        )
    return {name: context[name] for name in outputs if name in context}
