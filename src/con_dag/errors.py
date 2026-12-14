"""con_dag 异常类型。

分层原则：
- ``ConfigError``：YAML 配置结构、节点实例化、节点签名校验相关错误
- ``GraphError``：构图与构图期静态校验（环、引用、outputs）相关错误
- ``ParallelRegionError``：并行区域配对、闭合性、嵌套/重叠与 outputs 限制相关错误
- ``NodeExecutionError``：执行期节点抛出的异常，包装后携带节点名
- ``WhenEvaluationError``：_when_ 条件求值失败，携带引用方与被引用节点名
- ``NodeOutputError``：节点返回值违反输出契约（``_stop_`` 非布尔），携带节点名与非法值
- ``StopEvaluationError``：配置级 _stop_ 条件函数调用失败或返回非布尔，携带断路声明节点名
- ``VizDependencyError``：结构图渲染缺少可选依赖 mermaidx
"""

from __future__ import annotations

from typing import Any

#: 区分"未提供"与"提供 None"的哨兵
_UNSET = object()


class ConDagError(Exception):
    """con_dag 所有异常的基类。"""


class ConfigError(ConDagError):
    """配置解析、节点实例化或签名校验失败。"""


class GraphError(ConDagError):
    """DAG 构图或构图期校验失败。"""


class ParallelRegionError(GraphError):
    """并行区域构建期校验失败（配对、收敛、嵌套、重叠、outputs 限制）。"""


class NodeExecutionError(ConDagError):
    """节点执行期抛出的异常，携带出错节点名与原始异常。"""

    def __init__(self, node_name: str, original: BaseException) -> None:
        self.node_name = node_name
        self.original = original
        super().__init__(f"节点 '{node_name}' 执行失败: {original}")


class WhenEvaluationError(ConDagError):
    """_when_ 条件求值失败，携带引用方节点名、被引用节点名与原始异常。"""

    def __init__(
        self,
        node_name: str,
        referenced_node: str,
        original: BaseException,
    ) -> None:
        self.node_name = node_name
        self.referenced_node = referenced_node
        self.original = original
        super().__init__(
            f"节点 '{node_name}' 的 _when_ 条件评估失败"
            f"（引用节点 '{referenced_node}'）: {original}"
        )


class NodeOutputError(ConDagError):
    """节点返回值违反输出契约，携带节点名与非法值。

    目前用于返回值中的 ``_stop_`` 不是 ``bool`` 实例的情况。
    """

    def __init__(self, node_name: str, value: Any) -> None:
        self.node_name = node_name
        self.value = value
        super().__init__(
            f"节点 '{node_name}' 的返回值 '_stop_' 必须为布尔，实际为 {value!r}"
        )


class VizDependencyError(ConDagError):
    """渲染结构图需要可选依赖 mermaidx，但当前环境未安装。"""


class StopEvaluationError(ConDagError):
    """配置级 _stop_ 条件函数调用失败，或返回非布尔。

    - 调用失败：``original`` 为原始异常，``from exc`` 保留链路
    - 返回非布尔：``result`` 为实际返回值，错误信息注明实际值
    """

    def __init__(
        self,
        node_name: str,
        original: BaseException | None = None,
        *,
        result: Any = _UNSET,
    ) -> None:
        self.node_name = node_name
        self.original = original
        self.result = None if result is _UNSET else result
        if original is not None:
            message = f"节点 '{node_name}' 的 _stop_ 条件评估失败: {original}"
        else:
            message = (
                f"节点 '{node_name}' 的 _stop_ 条件返回值必须为布尔，"
                f"实际为 {result!r}"
            )
        super().__init__(message)
