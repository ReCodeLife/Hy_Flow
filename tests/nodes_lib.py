"""测试用节点库：所有节点都是模块级 callable，供 YAML ``_target_`` 引用。"""

from __future__ import annotations

from typing import Any

#: ``tracked`` 的调用记录，用于验证构建阶段不执行节点
CALLS: list[str] = []

#: 节点执行顺序记录
EXEC_ORDER: list[str] = []

#: ``fail`` 的调用记录，用于验证无重试
FAIL_CALLS: list[str] = []

#: ``tracked_stop`` 的调用记录，用于验证构建阶段不执行 stop 条件
STOP_CALLS: list[str] = []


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
    """类节点：``__init__`` 有必填参数，必须由静态参数或 inputs 提供。"""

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
