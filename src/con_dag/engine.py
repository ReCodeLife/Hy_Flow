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
- 并行区域：拓扑序走到 ``con_dag.parallel.parallel`` 起点时整体下沉执行（划分 →
  并发 body → 按分区序收集 → ``gather``），body 与终点不在外层重复执行；
  区域内 ``_stop_`` 收窄为任务局部，任务异常按执行器策略 fail-fast
"""

from __future__ import annotations

import functools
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
from .parallel import SKIPPED, PartitionError, RegionPlan, body_task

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
    region_plans: dict[str, RegionPlan] | None = None,
) -> dict[str, Any]:
    """串行执行全部节点，返回结果上下文（或 outputs 声明的子集）。

    拓扑序走到并行区域起点时，该区域被整体下沉执行（划分 → 并发 body →
    按分区序收集 → 终点 gather），body 节点与终点不会在外层被逐节点重复执行。
    """
    plans: dict[str, RegionPlan] = dict(region_plans or {})
    context: dict[str, Any] = {}
    skipped: set[str] = set()
    terminated: set[str] = set()
    handled: set[str] = set()

    for name in topological_order(graph):
        if name in handled:
            continue

        node = nodes[name]
        skip_reason = _run_node(node, context, skipped, terminated)

        plan = plans.get(name)
        if plan is None:
            continue

        region_nodes = (*plan.body_names, plan.end_name)
        if skip_reason is not None or name in terminated:
            reason = skip_reason or "起点的 _stop_ 信号生效"
            skipped.update(region_nodes)
            handled.update(region_nodes)
            logger.debug(
                "并行区域起点 '%s' 未执行（%s），区域节点 %s 沿级联跳过",
                name,
                reason,
                ", ".join(f"'{inner}'" for inner in region_nodes),
            )
            continue

        _execute_region(plan, context[name], nodes, context, skipped, terminated)
        handled.update(region_nodes)

    if outputs is None:
        return context

    missing = [name for name in outputs if name not in context]
    if missing:
        logger.warning(
            "以下输出节点未执行（可能被跳过）: %s",
            ", ".join(f"'{name}'" for name in missing),
        )
    return {name: context[name] for name in outputs if name in context}


def _run_node(
    node: Node,
    context: dict[str, Any],
    skipped: set[str],
    terminated: set[str],
    kwargs: dict[str, Any] | None = None,
) -> str | None:
    """执行单个节点：返回 ``None`` 表示已执行，否则返回跳过原因（并已记录 DEBUG）。"""
    # 1) 级联跳过：任一 _input_ 或 _require_ 上游被跳过或被终止（断路）
    dependencies = dict.fromkeys((*node.inputs.values(), *node.requires))
    blocked_upstreams = [
        up for up in dependencies if up in skipped or up in terminated
    ]
    if blocked_upstreams:
        skipped.add(node.name)
        logger.debug(
            "节点 '%s' 因上游节点 %s 被跳过或断路而级联跳过",
            node.name,
            ", ".join(f"'{up}'" for up in blocked_upstreams),
        )
        return "上游节点 %s 被跳过或断路" % ", ".join(
            f"'{up}'" for up in blocked_upstreams
        )

    # 2) 条件评估：先确认引用节点已执行（缺失视为 False），再对纯数据载荷求 truthy
    referenced = node.when
    if referenced is not None:
        if referenced not in context:
            skipped.add(node.name)
            logger.debug(
                "节点 '%s' 因 _when_ 引用的节点 '%s' 未执行（被跳过）而被跳过",
                node.name,
                referenced,
            )
            return f"_when_ 引用的节点 '{referenced}' 未执行（被跳过）"
        try:
            condition = bool(context[referenced])
        except Exception as exc:  # noqa: BLE001 - fail-fast，包装后原样抛出
            raise WhenEvaluationError(node.name, referenced, exc) from exc
        if not condition:
            skipped.add(node.name)
            logger.debug(
                "节点 '%s' 的 _when_ 条件为假（引用节点 '%s'），跳过",
                node.name,
                referenced,
            )
            return f"_when_ 条件为假（引用节点 '{referenced}'）"

    if kwargs is None:
        kwargs = {param: context[upstream] for param, upstream in node.inputs.items()}
    try:
        raw = node.fn(**kwargs)
    except Exception as exc:  # noqa: BLE001 - fail-fast，统一包装后原样抛出
        raise NodeExecutionError(node.name, exc) from exc

    payload, stop = normalize_output(raw, node.name)
    context[node.name] = payload

    # 3) 双源断路：返回值信号优先；为 true 时短路配置级条件函数
    stop_source: str | None = None
    if stop:
        stop_source = "返回值 _stop_ 信号"
    elif node.stop_fn is not None:
        try:
            result = node.stop_fn(payload)
        except Exception as exc:  # noqa: BLE001 - fail-fast，包装后原样抛出
            raise StopEvaluationError(node.name, exc) from exc
        if not isinstance(result, bool):
            raise StopEvaluationError(node.name, result=result)
        if result:
            stop_source = "配置级 _stop_ 条件函数"

    if stop_source is not None:
        terminated.add(node.name)
        logger.debug(
            "节点 '%s' 因 %s 成立而终止：其 _input_ 或 _require_ 下游将级联跳过",
            node.name,
            stop_source,
        )
    return None


def _execute_region(
    plan: RegionPlan,
    partitions: Any,
    nodes: dict[str, Node],
    context: dict[str, Any],
    skipped: set[str],
    terminated: set[str],
) -> None:
    """下沉执行一个并行区域：并发跑 body，再按分区序收集并执行 gather。"""
    items = partitions if isinstance(partitions, list) else []
    if items:
        task = functools.partial(body_task, plan.region_spec)
        try:
            task_results = plan.executor.map(task, items)
        except PartitionError as exc:
            inner = exc.original
            node_name = (
                inner.node_name
                if isinstance(inner, NodeExecutionError)
                else plan.start_name
            )
            raise NodeExecutionError(node_name, exc) from exc
    else:
        task_results = []

    gather_node = nodes[plan.end_name]
    kwargs = {
        param: [result.get(egress, SKIPPED) for result in task_results]
        for param, egress in gather_node.inputs.items()
    }
    _run_node(gather_node, context, skipped, terminated, kwargs=kwargs)
