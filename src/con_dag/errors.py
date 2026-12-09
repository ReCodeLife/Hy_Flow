"""con_dag 异常类型。

分层原则：
- ``ConfigError``：YAML 配置结构、节点实例化、节点签名校验相关错误
- ``GraphError``：构图与构图期静态校验（环、引用、outputs）相关错误
- ``NodeExecutionError``：执行期节点抛出的异常，包装后携带节点名
- ``WhenEvaluationError``：_when_ 条件求值失败，携带引用方与被引用节点名
- ``StopEvaluationError``：_stop_ 条件求值失败，携带断路声明节点名
"""

from __future__ import annotations


class ConDagError(Exception):
    """con_dag 所有异常的基类。"""


class ConfigError(ConDagError):
    """配置解析、节点实例化或签名校验失败。"""


class GraphError(ConDagError):
    """DAG 构图或构图期校验失败。"""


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


class StopEvaluationError(ConDagError):
    """_stop_ 条件求值失败，携带断路声明节点名与原始异常。"""

    def __init__(self, node_name: str, original: BaseException) -> None:
        self.node_name = node_name
        self.original = original
        super().__init__(
            f"节点 '{node_name}' 的 _stop_ 条件评估失败: {original}"
        )
