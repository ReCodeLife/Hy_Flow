"""node-spec：节点的纯数据描述与惰性重建。

``NodeSpec`` 只承载重建一个节点所需的数据（``_target_`` 字符串与静态参数等），
不持有任何活 callable、``functools.partial``、闭包或已绑定实例，因此可被序列化、
可跨进程传递。真正绑定静态参数发生在 ``resolve_callable()`` / ``resolve_stop()``，
二者均使用与构建期一致的 ``instantiate({..., "_target_": target, "_partial_": True})``
形态，且不在解析阶段执行任何节点逻辑。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from hydra.utils import instantiate

from .errors import ConfigError


@dataclass
class NodeSpec:
    """一个已完成解析的节点的纯数据描述。

    - ``name``：节点名
    - ``target``：``_target_`` 原始字符串（函数或类的点路径）
    - ``static_kwargs``：构建期的静态参数（不含任何保留字段）
    - ``inputs``：形参名 → 上游节点名（``_input_``）
    - ``requires``：无数据注入的顺序依赖（``_require_``）
    - ``when``：可选的运行期条件引用（``_when_``，值为上游节点名）
    - ``stop_target``：``_stop_`` 条件函数的原始字符串；``None`` 表示未声明
    - ``stop_static_kwargs``：``_stop_`` 静态参数（映射形式绑定）

    字段为纯数据：``target`` / ``stop_target`` 均为字符串或 ``None``，
    其余为 ``dict`` / ``tuple`` / 字符串等普通容器。
    """

    name: str
    target: str
    static_kwargs: dict[str, Any] = field(default_factory=dict)
    inputs: dict[str, str] = field(default_factory=dict)
    requires: tuple[str, ...] = ()
    when: str | None = None
    stop_target: str | None = None
    stop_static_kwargs: dict[str, Any] = field(default_factory=dict)


def resolve_callable(spec: NodeSpec) -> Callable[..., Any]:
    """把 ``NodeSpec`` 等价重建为绑定了静态参数的 ``functools.partial``。

    与构建期 ``_build_node`` 使用完全相同的 ``instantiate`` 形态，保证重建结果
    与构建期 ``fn`` 等价；解析阶段不执行任何节点逻辑。
    """
    node_cfg = {**spec.static_kwargs, "_target_": spec.target, "_partial_": True}
    try:
        return instantiate(node_cfg)
    except Exception as exc:  # noqa: BLE001 - 统一收敛为 ConfigError
        raise ConfigError(
            f"节点 '{spec.name}' 的 '_target_' 无法重建为 '{spec.target}': {exc}"
        ) from exc


def resolve_stop(spec: NodeSpec) -> Callable[..., Any] | None:
    """把 ``NodeSpec`` 的停止条件重建为 ``functools.partial``。

    ``stop_target`` 为 ``None`` 时返回 ``None``；构建期已校验签名，此处仅做等价重建。
    """
    if spec.stop_target is None:
        return None

    stop_cfg = {
        **spec.stop_static_kwargs,
        "_target_": spec.stop_target,
        "_partial_": True,
    }
    try:
        return instantiate(stop_cfg)
    except Exception as exc:  # noqa: BLE001 - 统一收敛为 ConfigError
        raise ConfigError(
            f"节点 '{spec.name}' 的 '_stop_' 无法重建为 '{spec.stop_target}': {exc}"
        ) from exc
