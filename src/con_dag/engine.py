"""dag-execution：串行拓扑序执行引擎。

- 按拓扑序遍历，未声明 ``_when_`` 的节点只调用一次；声明 ``_when_`` 的节点仅在条件为真时执行
- ``_input_`` 命名映射注入上游**归一化载荷**；静态参数已在构建期由 partial 绑定
- ``_require_`` 为**硬依赖**：被引用节点被跳过（``_when_`` 为假或级联跳过）或已断路（terminated）时，
  当前节点级联跳过；它不注入任何数据，仅消费 ``node.inputs`` 作为调用实参
- ``_require_`` 与 ``_when_`` 正交：前者只看依赖节点的执行状态，不改变 ``_when_`` 的 truthy 求值
- 输出归一化（``normalize_output``）：节点返回值被归一化为 ``(payload, stop)``
  * 映射含 ``_res_`` → payload 为 ``_res_`` 的值；``_res_``/``_stop_`` 外的多余键忽略并 WARNING
  * 映射不含 ``_res_`` → payload 为移除 ``_stop_`` 后的映射
  * 非映射 → payload 为返回值本身，stop 为 false（等价于内部 ``_res_`` 承载）
  * ``_stop_`` 仅在顶层识别且 MUST 为 ``bool``，否则抛 ``NodeOutputError``
- 上下文只存 payload：``_input_`` 注入、``_when_`` 求值、``outputs`` 返回一律只看纯数据，
  ``_res_`` / ``_stop_`` 不泄漏
- 双源断路（OR，后者短路）：① 返回值 ``_stop_`` 为 true；② 配置级 ``_stop_`` 条件函数
  对 payload 返回 true。返回值信号为 true 时 MUST NOT 调用配置级条件函数
- 断路语义：该节点"已终止"（执行过、payload 保留在 context），其 ``_input_`` 或 ``_require_``
  边下游沿级联跳过；``_when_`` 边不受断路影响（正交，只看 payload 的 truthy）；无逃生门
- ``terminated`` 与 ``skipped`` 区分：前者已执行、有输出；后者未执行、无输出
- fail-fast：任一节点抛异常立即终止，包装为 ``NodeExecutionError`` 后向上抛出，无重试
- ``_when_`` 求值（``bool(value)``）抛异常时包装为 ``WhenEvaluationError``
- 配置级 ``_stop_`` 条件函数调用抛异常或返回非布尔时包装为 ``StopEvaluationError``
- 日志只 emit、不配置：库内不调用 ``basicConfig``、不加 handler、不设级别
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any, Iterable

import networkx as nx

from .config import Node
from .errors import (
    NodeExecutionError,
    NodeOutputError,
    StopEvaluationError,
    WhenEvaluationError,
)
from .graph import topological_order

logger = logging.getLogger("con_dag")

#: 载荷槽：映射中出现时以其值为节点值
RESULT_KEY = "_res_"

#: 停止信号：映射中出现时其值 MUST 为 bool
STOP_KEY = "_stop_"


def normalize_output(raw: Any, node_name: str = "<unknown>") -> tuple[Any, bool]:
    """把节点返回值归一化为 ``(payload, stop)``，不修改 ``raw``。

    - 映射含 ``_res_``：payload 为其值；``_res_``/``_stop_`` 外的键忽略并 WARNING
    - 映射不含 ``_res_``：payload 为移除 ``_stop_`` 后的副本
    - 非映射：payload 为原值，stop 为 false
    - ``_stop_`` 存在时 MUST 为 ``bool``，否则抛 ``NodeOutputError``（先于多余键告警）
    """
    if not isinstance(raw, Mapping):
        return raw, False

    stop = False
    if STOP_KEY in raw:
        value = raw[STOP_KEY]
        if not isinstance(value, bool):
            raise NodeOutputError(node_name, value)
        stop = value

    if RESULT_KEY in raw:
        extras = [
            key for key in raw if key not in (RESULT_KEY, STOP_KEY)
        ]
        if extras:
            logger.warning(
                "节点 '%s' 的返回值含 '_res_'，同时出现多余键 %s，已忽略",
                node_name,
                ", ".join(f"'{key}'" for key in extras),
            )
        return raw[RESULT_KEY], stop

    payload = {key: value for key, value in raw.items() if key != STOP_KEY}
    return payload, stop


def execute(
    nodes: dict[str, Node],
    graph: nx.MultiDiGraph,
    outputs: Iterable[str] | None = None,
) -> dict[str, Any]:
    """串行执行全部节点，返回结果上下文（或 outputs 声明的子集）。"""
    context: dict[str, Any] = {}
    skipped: set[str] = set()
    terminated: set[str] = set()

    for name in topological_order(graph):
        node = nodes[name]

        # 1) 级联跳过：任一 _input_ 或 _require_ 上游被跳过或被终止（断路）
        dependencies = dict.fromkeys((*node.inputs.values(), *node.requires))
        blocked_upstreams = [
            up for up in dependencies if up in skipped or up in terminated
        ]
        if blocked_upstreams:
            skipped.add(name)
            logger.debug(
                "节点 '%s' 因上游节点 %s 被跳过或断路而级联跳过",
                name,
                ", ".join(f"'{up}'" for up in blocked_upstreams),
            )
            continue

        # 2) 条件评估：先确认引用节点已执行（缺失视为 False），再对纯数据载荷求 truthy
        referenced = node.when
        if referenced is not None:
            if referenced not in context:
                skipped.add(name)
                logger.debug(
                    "节点 '%s' 因 _when_ 引用的节点 '%s' 未执行（被跳过）而被跳过",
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
                    "节点 '%s' 的 _when_ 条件为假（引用节点 '%s'），跳过",
                    name,
                    referenced,
                )
                continue

        kwargs = {param: context[upstream] for param, upstream in node.inputs.items()}
        try:
            raw = node.fn(**kwargs)
        except Exception as exc:  # noqa: BLE001 - fail-fast，统一包装后原样抛出
            raise NodeExecutionError(name, exc) from exc

        payload, stop = normalize_output(raw, name)
        context[name] = payload

        # 3) 双源断路：返回值信号优先；为 true 时短路配置级条件函数
        stop_source: str | None = None
        if stop:
            stop_source = "返回值 _stop_ 信号"
        elif node.stop_fn is not None:
            try:
                result = node.stop_fn(payload)
            except Exception as exc:  # noqa: BLE001 - fail-fast，包装后原样抛出
                raise StopEvaluationError(name, exc) from exc
            if not isinstance(result, bool):
                raise StopEvaluationError(name, result=result)
            if result:
                stop_source = "配置级 _stop_ 条件函数"

        if stop_source is not None:
            terminated.add(name)
            logger.debug(
                "节点 '%s' 因 %s 成立而终止：其 _input_ 或 _require_ 下游将级联跳过",
                name,
                stop_source,
            )

    if outputs is None:
        return context

    missing = [name for name in outputs if name not in context]
    if missing:
        logger.warning(
            "以下输出节点未执行（可能被跳过）: %s",
            ", ".join(f"'{name}'" for name in missing),
        )
    return {name: context[name] for name in outputs if name in context}
