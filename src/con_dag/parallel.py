"""parallel-region / parallel-executor：并行区域端点、执行器与任务协议。

端点算子（YAML ``_target_``，固定内置、不可插拔）::

    con_dag.parallel.parallel    # 区域起点：把输入 list 切成连续分区
    con_dag.parallel.gather      # 区域终点：按 _input_ 形参名收集各分区结果

执行协议：区域 body 由纯数据 ``RegionSpec`` 描述，交给模块级顶层 ``body_task``
在任务内重建并执行；``TaskExecutor`` 只认 ``map(fn, items)``，不感知 DAG 语义。
"""

from __future__ import annotations

import functools
import logging
import os
from abc import ABC, abstractmethod
from concurrent.futures import (
    FIRST_COMPLETED,
    ProcessPoolExecutor,
    ThreadPoolExecutor,
    wait,
)
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Callable, Sequence

from .errors import (
    NodeExecutionError,
    StopEvaluationError,
    WhenEvaluationError,
)
from .spec import NodeSpec, resolve_callable, resolve_stop

logger = logging.getLogger("con_dag")

__all__ = [
    "SKIPPED",
    "PartitionError",
    "RegionSpec",
    "RegionPlan",
    "TaskExecutor",
    "SerialExecutor",
    "ThreadExecutor",
    "ProcessExecutor",
    "body_task",
    "parallel",
    "gather",
]


class _SkippedSentinel:
    """gather 缺位哨兵：某任务未产出该 egress 时的占位值。"""

    __slots__ = ()

    def __repr__(self) -> str:
        return "SKIPPED"

    def __reduce__(self):
        return (_skipped_sentinel, ())


def _skipped_sentinel() -> "_SkippedSentinel":
    """pickle 重建入口：始终返回模块级单例。"""
    return SKIPPED


#: 缺位哨兵单例；pickle 往返后仍 ``is SKIPPED``
SKIPPED = _SkippedSentinel()


class PartitionError(Exception):
    """分区任务失败：携带分区序号与原始异常，由引擎包装为 ``NodeExecutionError``。"""

    def __init__(self, index: int, original: BaseException) -> None:
        self.index = index
        self.original = original
        super().__init__(f"分区 {index} 执行失败: {original}")


@dataclass(frozen=True)
class RegionSpec:
    """并行区域 body 的纯数据描述，可 pickle 后跨进程传递。

    - ``start_name``：区域起点名，body 中以它为上游的 ``_input_`` 注入当前分区
    - ``egress_names``：需要收集的 egress 节点名（按 ``gather`` 的 ``_input_`` 顺序去重）
    - ``body``：body 节点的 ``NodeSpec``，已按拓扑序排列
    - ``base_dir``：构建期基准目录（纯信息字段，便于任务侧诊断）
    """

    start_name: str
    egress_names: tuple[str, ...]
    body: tuple[NodeSpec, ...]
    base_dir: str | None = None


@dataclass(frozen=True)
class RegionPlan:
    """构建期缓存的一个并行区域执行计划。"""

    start_name: str
    end_name: str
    body_names: tuple[str, ...]
    egress_names: tuple[str, ...]
    region_spec: RegionSpec
    executor: "TaskExecutor"


def body_task(region_spec: RegionSpec, partition: Any) -> dict[str, Any]:
    """在任务本地跑一遍区域 body，返回 ``{egress: payload | SKIPPED}``。

    入口先 ``deepcopy(partition)``，保证任务间数据互不干扰；随后在每个任务内用
    ``resolve_callable()`` / ``resolve_stop()`` 重建 callable，不跨任务共享 runtime。
    ``_stop_`` 只作用于本任务的上下文，不取消兄弟任务、不算失败。
    """
    # 延迟导入：engine 依赖 parallel 的区域计划，顶层导入会形成循环
    from .engine import normalize_output

    try:
        local = deepcopy(partition)
    except Exception as exc:  # noqa: BLE001 - 统一包装，分区序号由执行器补充
        raise NodeExecutionError(region_spec.start_name, exc) from exc

    context: dict[str, Any] = {}
    skipped: set[str] = set()
    terminated: set[str] = set()

    for spec in region_spec.body:
        dependencies = dict.fromkeys((*spec.inputs.values(), *spec.requires))
        blocked = [up for up in dependencies if up in skipped or up in terminated]
        if blocked:
            skipped.add(spec.name)
            logger.debug(
                "区域任务内节点 '%s' 因上游节点 %s 被跳过或断路而级联跳过",
                spec.name,
                ", ".join(f"'{up}'" for up in blocked),
            )
            continue

        referenced = spec.when
        if referenced is not None:
            if referenced not in context:
                skipped.add(spec.name)
                logger.debug(
                    "区域任务内节点 '%s' 因 _when_ 引用的节点 '%s' 未执行（被跳过）而被跳过",
                    spec.name,
                    referenced,
                )
                continue
            try:
                condition = bool(context[referenced])
            except Exception as exc:  # noqa: BLE001 - fail-fast，包装后原样抛出
                raise WhenEvaluationError(spec.name, referenced, exc) from exc
            if not condition:
                skipped.add(spec.name)
                logger.debug(
                    "区域任务内节点 '%s' 的 _when_ 条件为假（引用节点 '%s'），跳过",
                    spec.name,
                    referenced,
                )
                continue

        kwargs: dict[str, Any] = {}
        for param, upstream in spec.inputs.items():
            if upstream == region_spec.start_name:
                kwargs[param] = local
            elif upstream in context:
                kwargs[param] = context[upstream]
            else:
                raise NodeExecutionError(
                    spec.name,
                    KeyError(
                        f"区域 body 节点 '{spec.name}' 依赖的区域外节点 '{upstream}' 无数据"
                    ),
                )

        fn = resolve_callable(spec)
        try:
            raw = fn(**kwargs)
        except Exception as exc:  # noqa: BLE001 - fail-fast，统一包装后原样抛出
            raise NodeExecutionError(spec.name, exc) from exc

        payload, stop = normalize_output(raw, spec.name)
        context[spec.name] = payload

        stop_source: str | None = None
        if stop:
            stop_source = "返回值 _stop_ 信号"
        else:
            stop_fn = resolve_stop(spec)
            if stop_fn is not None:
                try:
                    result = stop_fn(payload)
                except Exception as exc:  # noqa: BLE001 - fail-fast，包装后原样抛出
                    raise StopEvaluationError(spec.name, exc) from exc
                if not isinstance(result, bool):
                    raise StopEvaluationError(spec.name, result=result)
                if result:
                    stop_source = "配置级 _stop_ 条件函数"

        if stop_source is not None:
            terminated.add(spec.name)
            logger.debug(
                "区域任务内节点 '%s' 因 %s 成立而终止：本任务下游将级联跳过",
                spec.name,
                stop_source,
            )

    return {name: context.get(name, SKIPPED) for name in region_spec.egress_names}


class TaskExecutor(ABC):
    """任务执行器抽象：只认 ``map(fn, items)``，不感知 DAG 语义。"""

    @abstractmethod
    def map(self, fn: Callable[[Any], Any], items: Sequence[Any]) -> list[Any]:
        """对 ``items`` 每个元素调用 ``fn``，返回等长、顺序一致的结果列表。"""


class SerialExecutor(TaskExecutor):
    """当前进程顺序执行分区任务。"""

    def map(self, fn: Callable[[Any], Any], items: Sequence[Any]) -> list[Any]:
        results: list[Any] = []
        for index, item in enumerate(items):
            try:
                results.append(fn(item))
            except Exception as exc:  # noqa: BLE001 - 统一携带分区序号
                raise PartitionError(index, exc) from exc
        return results


class ThreadExecutor(TaskExecutor):
    """线程池执行分区任务。

    失败语义：停止派发新任务，无法取消在飞线程故等其自然结束，最后抛出
    分区序号最小的失败异常。
    """

    def __init__(self, max_workers: int | None = None) -> None:
        self.max_workers = max_workers

    def map(self, fn: Callable[[Any], Any], items: Sequence[Any]) -> list[Any]:
        items = list(items)
        if not items:
            return []

        concurrency = self.max_workers or min(32, (os.cpu_count() or 1) + 4)
        results: list[Any] = [None] * len(items)
        failures: dict[int, BaseException] = {}

        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            futures = {}
            next_index = 0
            while next_index < min(concurrency, len(items)):
                futures[pool.submit(fn, items[next_index])] = next_index
                next_index += 1

            while futures:
                done, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in done:
                    index = futures.pop(future)
                    try:
                        results[index] = future.result()
                    except Exception as exc:  # noqa: BLE001 - 收集后统一抛出
                        failures[index] = exc
                if failures:
                    # 停止派发；在飞线程随 with 退出自然结束
                    continue
                while next_index < len(items) and len(futures) < concurrency:
                    futures[pool.submit(fn, items[next_index])] = next_index
                    next_index += 1

        if failures:
            index = min(failures)
            raise PartitionError(index, failures[index])
        return results


class ProcessExecutor(TaskExecutor):
    """进程池执行分区任务（每个任务在 worker 内自行重建 runtime）。

    失败语义：停止派发并 ``terminate`` 在飞进程，最后抛出分区序号最小的失败异常；
    不使用 ``initializer`` 预建 runtime；不可序列化时显式失败，不降级为串行。
    """

    def __init__(self, max_workers: int | None = None) -> None:
        self.max_workers = max_workers

    def map(self, fn: Callable[[Any], Any], items: Sequence[Any]) -> list[Any]:
        items = list(items)
        if not items:
            return []

        concurrency = self.max_workers or (os.cpu_count() or 1)
        results: list[Any] = [None] * len(items)
        failures: dict[int, BaseException] = {}
        aborted = False

        pool = ProcessPoolExecutor(max_workers=self.max_workers)
        try:
            futures = {}
            next_index = 0
            while next_index < min(concurrency, len(items)):
                futures[pool.submit(fn, items[next_index])] = next_index
                next_index += 1

            while futures:
                done, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in done:
                    index = futures.pop(future)
                    try:
                        results[index] = future.result()
                    except Exception as exc:  # noqa: BLE001 - 收集后统一抛出
                        failures[index] = exc
                if failures:
                    aborted = True
                    break
                while next_index < len(items) and len(futures) < concurrency:
                    futures[pool.submit(fn, items[next_index])] = next_index
                    next_index += 1

            if failures:
                index = min(failures)
                raise PartitionError(index, failures[index])
        finally:
            if aborted:
                for process in list(getattr(pool, "_processes", {}).values()):
                    process.terminate()
                pool.shutdown(wait=False, cancel_futures=True)
            else:
                pool.shutdown(wait=True)

        return results


def _require_positive_int(value: Any, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"并行区域划分参数 '{name}' 必须是正整数，实际为 {value!r}")


def parallel(
    data: Any,
    *,
    num_parts: int | None = None,
    n_per_part: int | None = None,
) -> list[list[Any]]:
    """区域起点 splitter：按连续块把 ``list`` 切分为分区。

    - ``num_parts=N``：切成至多 N 个近似等长的连续块（拼接后与原顺序一致）
    - ``n_per_part=K``：每块 K 个元素，末尾可不足 K
    - 二者必须恰好提供一个；空 list 返回 0 个分区
    """
    if not isinstance(data, list):
        raise TypeError(f"并行区域起点输入必须是 list，实际为 {type(data).__name__}")
    if (num_parts is None) == (n_per_part is None):
        raise ValueError("并行区域起点必须且只能提供 'num_parts' 或 'n_per_part' 之一")

    if not data:
        return []

    if num_parts is not None:
        _require_positive_int(num_parts, "num_parts")
        size = -(-len(data) // num_parts)
    else:
        _require_positive_int(n_per_part, "n_per_part")
        size = n_per_part

    return [data[offset : offset + size] for offset in range(0, len(data), size)]


def gather(
    reducer: Callable[[dict[str, list[Any]]], Any] | None = None,
    **parts: Any,
) -> dict[str, Any]:
    """区域终点：按 ``_input_`` 形参名收集各分区结果。

    每个形参收到长度为分区数、按分区序排列的列表，缺位为 ``SKIPPED``；
    提供 ``reducer`` 时以 ``{形参名: 列表}`` 调用它并返回其结果，否则原样返回该映射。
    """
    results = dict(parts)
    value = reducer(results) if reducer is not None else results
    return {"_res_": value}


def is_parallel_start(node: Any) -> bool:
    """节点 callable 是否为内置区域起点 ``con_dag.parallel.parallel``。"""
    fn = getattr(node, "fn", None)
    return isinstance(fn, functools.partial) and fn.func is parallel


def is_gather(node: Any) -> bool:
    """节点 callable 是否为内置区域终点 ``con_dag.parallel.gather``。"""
    fn = getattr(node, "fn", None)
    return isinstance(fn, functools.partial) and fn.func is gather
