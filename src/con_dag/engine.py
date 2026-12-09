"""dag-execution：串行拓扑序执行引擎。

- 按拓扑序遍历，每个节点只调用一次
- ``inputs`` 命名映射注入上游输出；静态参数已在构建期由 partial 绑定
- fail-fast：任一节点抛异常立即终止，包装为 ``NodeExecutionError`` 后向上抛出，无重试
"""

from __future__ import annotations

from typing import Any, Iterable

import networkx as nx

from .config import Node
from .errors import NodeExecutionError
from .graph import topological_order


def execute(
    nodes: dict[str, Node],
    graph: nx.DiGraph,
    outputs: Iterable[str] | None = None,
) -> dict[str, Any]:
    """串行执行全部节点，返回结果上下文（或 outputs 声明的子集）。"""
    context: dict[str, Any] = {}

    for name in topological_order(graph):
        node = nodes[name]
        kwargs = {param: context[upstream] for param, upstream in node.inputs.items()}
        try:
            context[name] = node.fn(**kwargs)
        except Exception as exc:  # noqa: BLE001 - fail-fast，统一包装后原样抛出
            raise NodeExecutionError(name, exc) from exc

    if outputs is None:
        return context
    return {name: context[name] for name in outputs}
