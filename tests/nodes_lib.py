"""测试用节点库：所有节点都是模块级 callable，供 YAML ``_target_`` 引用。"""

from __future__ import annotations

import time
from typing import Any

#: ``tracked`` 的调用记录，用于验证构建阶段不执行节点
CALLS: list[str] = []

#: 节点执行顺序记录
EXEC_ORDER: list[str] = []

#: ``fail`` 的调用记录，用于验证无重试
FAIL_CALLS: list[str] = []

#: ``tracked_stop`` 的调用记录，用于验证构建阶段不执行 stop 条件
STOP_CALLS: list[str] = []

#: 节点返回的原始映射引用，用于验证引擎不原地修改
RETURNED_MAPPINGS: list[dict[str, Any]] = []

#: 配置级 stop 条件函数收到的实参，用于验证入参为归一化载荷
STOP_ARGS: list[Any] = []

#: 并行区域源节点返回的原始桶列表（按引用切分，用于验证边界深拷贝）
BUCKETS: list[list[Any]] = []

#: 并行执行器测试：任务派发记录（线程模式共享，进程模式不可见）
TASK_LOG: list[Any] = []


def identity(value):
    return value


def add_const(value, k=1):
    return value + k


def sum2(left, right):
    return left + right


def apply_strategy(values, strategy="raw"):
    return {"values": values, "strategy": strategy}


def apply_multiplier(multiplier, value):
    return multiplier(value)


def collect(**kwargs) -> dict[str, Any]:
    return kwargs


def report_base_dir(base_dir=None):
    """显式声明 ``base_dir``，用于验证构建期基准目录注入。"""
    return base_dir


def tracked(value):
    CALLS.append("tracked")
    return value


class Multiplier:
    """类节点：调用即构造，``__init__`` 被 partial 推迟到执行期。"""

    constructed = 0

    def __init__(self, factor=2):
        Multiplier.constructed += 1
        self.factor = factor

    def __call__(self, value):
        return value * self.factor


class RequiredInit:
    """类节点：``__init__`` 有必填参数，必须由静态参数或 ``_input_`` 提供。"""

    def __init__(self, factor):
        self.factor = factor

    def __call__(self, value):
        return value * self.factor


class UnreadableSignature:
    """签名不可读的 callable，用于验证校验跳过放行。"""

    __signature__ = "not a signature"

    def __call__(self, value):
        return value


class Unboolable:
    """``bool()`` 抛异常的对象，用于验证 when 求值失败包装。"""

    def __bool__(self):
        raise ValueError("truth value is ambiguous")


def make_unboolable():
    return Unboolable()


class Box:
    """类节点：构造参数来自上游输出。"""

    constructed = 0

    def __init__(self, value):
        Box.constructed += 1
        self.value = value


def unwrap(box):
    return box.value


def tracked_stop(value):
    STOP_CALLS.append("stop")
    return False


def is_falsy(value):
    return not value


def below(value, threshold=0):
    return value < threshold


def no_arg_condition():
    return True


def stop_raises(value):
    raise ValueError("stop boom")


def stop_unboolable(value):
    return make_unboolable()


def stop_nonbool(value):
    return 1


def stop_true(value):
    return True


def stop_numpy_bool(value):
    import numpy as np

    return np.bool_(True)


def track_stop(value):
    """记录收到的实参并返回 False，用于验证条件函数入参。"""
    STOP_ARGS.append(value)
    return False


def emit_res(value=None):
    """返回值信封：仅 ``_res_`` 载荷槽。"""
    return {"_res_": value}


def emit_res_and_stop(value=None, stop=False):
    """返回值信封：``_res_`` 载荷槽 + ``_stop_`` 布尔信号。"""
    return {"_res_": value, "_stop_": stop}


def emit_stop_and_rows(value=None, stop=False):
    """返回值信封：``_stop_`` 布尔信号 + 普通键（无 ``_res_``）。"""
    return {"_stop_": stop, "rows": value}


def emit_stop_only():
    return {"_stop_": True}


def emit_stop_false_only():
    return {"_stop_": False}


def emit_nested_stop():
    return {"data": {"_stop_": True}}


def emit_res_with_extra():
    return {"_res_": 0, "_stop_": True, "reason": "empty"}


def emit_nonbool_stop_string():
    return {"_stop_": "false"}


def emit_nonbool_stop_number():
    return {"_stop_": 1}


def emit_nonbool_stop_null():
    return {"_stop_": None}


def emit_stop_mapping(value=None):
    """返回含 ``_stop_`` 的映射并保留引用，用于验证原对象不被修改。"""
    result = {"_stop_": False, "rows": value}
    RETURNED_MAPPINGS.append(result)
    return result


UNREADABLE = UnreadableSignature()


def source():
    EXEC_ORDER.append("a")
    return 1


def middle(value):
    EXEC_ORDER.append("b")
    return value + 1


def sink(value):
    EXEC_ORDER.append("c")
    return value * 10


def fail(value):
    FAIL_CALLS.append("fail")
    raise ValueError("boom")


def never(value):
    EXEC_ORDER.append("never")
    return value


# --------------------------------------------------------------------------- #
# 并行区域 / 并行执行器辅助节点
# --------------------------------------------------------------------------- #


def load_buckets():
    """返回模块级原始桶列表（同一引用），用于验证边界深拷贝隔离。"""
    BUCKETS.clear()
    BUCKETS.extend([[0, 1], [2, 3], [4, 5], [6, 7]])
    return BUCKETS


def range_list(count=0):
    """返回长度为 ``count`` 的普通 list（避免 YAML 静态列表的 ListConfig）。"""
    return list(range(count))


def scale_partition(part, factor=2):
    """对分区内的数值或一层嵌套数值列表逐元素乘 ``factor``。"""

    def scale(value):
        if isinstance(value, list):
            return [item * factor for item in value]
        return value * factor

    return [scale(value) for value in part]


def mutate_partition(part):
    part.append("touched")
    return part


def scale_slow_first(part):
    """第一个分区慢返回，用于验证 gather 按分区序而非完成序收集。"""
    if part and part[0][0] == 0:
        time.sleep(0.05)
    return scale_partition(part, factor=10)


def stop_on_two(part):
    """分区内含数值 2 时在返回值中携带 ``_stop_``（支持一层嵌套桶）。"""
    has_two = any(
        2 in bucket if isinstance(bucket, list) else bucket == 2 for bucket in part
    )
    return {"_res_": part, "_stop_": has_two}


def flat_rows(results):
    return [item for rows in results["rows"] for item in rows]


def count_rows(results):
    return sum(len(rows) for rows in results["rows"])


def delayed_double(value, delay=0.0):
    time.sleep(delay)
    return value * 2


def record_task(value, fail_at=None):
    TASK_LOG.append(value)
    if fail_at is not None and value == fail_at:
        raise ValueError(f"boom {value}")
    return value


def slow_fail(value, delay=0.0):
    time.sleep(delay)
    raise ValueError(f"boom {value}")


def sleep_or_fail(value, fail_at=None, sleep=0.0):
    if fail_at is not None and value == fail_at:
        raise ValueError(f"boom {value}")
    time.sleep(sleep)
    return value
