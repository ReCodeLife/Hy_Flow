"""con_dag：轻量进程内 YAML 工作流库。

用法::

    import con_dag

    result = con_dag.run("workflow.yaml")

分层 API::

    wf = con_dag.Workflow.load("workflow.yaml")   # 解析 / 实例化 / 构图校验
    wf.graph                                      # networkx MultiDiGraph
    wf.topological_order                          # 节点名序列
    result = wf.run()                             # 执行

结构图导出::

    wf.to_mermaid()                               # mermaid 文本（零依赖）
    wf.export_diagram("dag.mmd")                  # 纯文本落盘
    wf.export_diagram("dag.svg")                  # 需要 con_dag[viz]
"""

from __future__ import annotations

from pathlib import Path

import networkx as nx

from . import viz
from .config import Node, load_workflow
from .engine import execute
from .errors import (
    ConfigError,
    ConDagError,
    GraphError,
    NodeExecutionError,
    NodeOutputError,
    StopEvaluationError,
    VizDependencyError,
    WhenEvaluationError,
)
from .graph import build_graph, topological_order, validate_graph
from .spec import NodeSpec

__all__ = [
    "Workflow",
    "run",
    "viz",
    "Node",
    "NodeSpec",
    "ConDagError",
    "ConfigError",
    "GraphError",
    "NodeExecutionError",
    "NodeOutputError",
    "StopEvaluationError",
    "VizDependencyError",
    "WhenEvaluationError",
]


class Workflow:
    """已完成构建的工作流。

    ``Workflow.load()`` 完成 YAML 解析 → 节点实例化 → 构图 → 构图校验，
    不执行任何节点逻辑；``Workflow.run()`` 才按拓扑序执行。
    """

    def __init__(
        self,
        nodes: dict[str, Node],
        graph: nx.MultiDiGraph,
        outputs: list[str] | None = None,
    ) -> None:
        self.nodes = nodes
        self.graph = graph
        self.outputs = outputs

    @classmethod
    def load(
        cls,
        yaml_path: str | Path,
        base_dir: str | Path | None = None,
    ) -> "Workflow":
        """加载 YAML 并完成构建与校验。

        ``base_dir`` 为可选基准目录：显式提供时解析为绝对路径，否则取
        ``Path.cwd()``；仅注入给签名中显式声明 ``base_dir`` 的节点。
        """
        nodes, outputs = load_workflow(str(yaml_path), base_dir=base_dir)
        graph = build_graph(nodes)
        validate_graph(graph, nodes, outputs)
        return cls(nodes, graph, outputs)

    @property
    def topological_order(self) -> list[str]:
        """满足依赖约束的节点名序列。"""
        return topological_order(self.graph)

    def run(self) -> dict:
        """按拓扑序执行全部节点，返回结果上下文（或 outputs 声明的子集）。"""
        return execute(self.nodes, self.graph, self.outputs)

    def to_mermaid(self, direction: str = "TD") -> str:
        """导出结构图 mermaid 文本，零新增运行时依赖。"""
        return viz.to_mermaid(self, direction=direction)

    def export_diagram(
        self,
        path: str | Path,
        direction: str = "TD",
        theme: str | None = None,
        scale: float | None = None,
    ) -> str:
        """导出结构图并按 ``path`` 后缀落盘，返回解析后的绝对路径字符串。"""
        source = self.to_mermaid(direction=direction)
        return viz.render_diagram(source, path, theme=theme, scale=scale)


def run(yaml_path: str | Path, base_dir: str | Path | None = None) -> dict:
    """便捷入口：``Workflow.load(yaml_path, base_dir=base_dir).run()``。"""
    return Workflow.load(yaml_path, base_dir=base_dir).run()
