"""workflow-config：YAML 加载、节点解析、实例化与签名校验。

职责边界：
- 用 ``OmegaConf.load`` 读取 YAML（不使用 Hydra compose/initialize，避免全局状态）
- 用 ``hydra.utils.instantiate`` 解析 ``_target_``，库内自动注入 ``_partial_: true``
- 构建阶段只获取 callable 与绑定静态参数，绝不执行节点逻辑
"""

from __future__ import annotations

import functools
import inspect
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from hydra.utils import instantiate
from omegaconf import OmegaConf

from .errors import ConfigError
from .parallel import TaskExecutor, gather, parallel
from .spec import NodeSpec

logger = logging.getLogger("con_dag")

#: 节点配置中的保留键，其余键一律视为静态参数
RESERVED_KEYS = frozenset({"_target_", "_input_", "_when_", "_stop_", "_require_"})

#: 可作为关键字传入的形参种类
_KEYWORD_KINDS = (
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
    inspect.Parameter.KEYWORD_ONLY,
)


@dataclass
class Node:
    """一个已完成实例化的节点。

    - ``fn``：绑定了静态参数的 callable（``functools.partial``），构建期未执行
    - ``target``：已校验的 ``_target_`` 原始字符串（结构图导出用于生成标签）
    - ``inputs``：形参名 → 上游节点名（YAML 键 ``_input_``）
    - ``requires``：无数据注入的顺序依赖（YAML 键 ``_require_``），解析为有序去重元组
    - ``static_kwargs``：节点配置中除保留键外的所有键
    - ``when``：可选的运行期条件引用（YAML 键 ``_when_``，值为上游节点名）
    - ``stop_fn``：可选的生产者侧断路条件（YAML 键 ``_stop_``），以节点输出为唯一位置实参
    - ``stop_target`` / ``stop_static_kwargs``：``stop_fn`` 的纯数据视图（与 ``stop_fn`` 同源），
      供 ``to_spec()`` 无损导出；``stop_target`` 为 ``None`` 表示未声明 ``_stop_``
    - ``region_end`` / ``executor``：并行区域起点才有的区域元数据（配对 ``gather`` 节点名与
      执行器实例）；二者在 config 阶段被截流，不绑定进 splitter 的 ``partial``
    """

    name: str
    fn: Callable[..., Any]
    target: str
    inputs: dict[str, str] = field(default_factory=dict)
    requires: tuple[str, ...] = ()
    static_kwargs: dict[str, Any] = field(default_factory=dict)
    when: str | None = None
    stop_fn: Callable[..., Any] | None = None
    stop_target: str | None = None
    stop_static_kwargs: dict[str, Any] = field(default_factory=dict)
    region_end: str | None = None
    executor: TaskExecutor | None = None

    def to_spec(self) -> NodeSpec:
        """无损导出为纯数据 ``NodeSpec``，不修改源节点。

        映射字段做浅拷贝，避免 ``NodeSpec`` 与 ``Node`` 共享同一份可变结构；
        源节点的 ``fn`` / ``stop_fn`` 不进入 ``NodeSpec``。
        """
        return NodeSpec(
            name=self.name,
            target=self.target,
            static_kwargs=dict(self.static_kwargs),
            inputs=dict(self.inputs),
            requires=tuple(self.requires),
            when=self.when,
            stop_target=self.stop_target,
            stop_static_kwargs=dict(self.stop_static_kwargs),
        )


def load_workflow(
    yaml_path: str,
    base_dir: str | Path | None = None,
) -> tuple[dict[str, Node], list[str] | None]:
    """读取 YAML，解析全部节点，返回 ``(nodes, outputs)``。

    ``outputs`` 为 ``None`` 表示 YAML 未声明（返回全量上下文）。
    ``base_dir`` 为构建期基准目录：显式提供时取 ``expanduser().resolve()``，
    未提供时取调用时的 ``Path.cwd()``；仅注入给显式声明该形参的节点。
    """
    effective_base_dir = (
        Path(base_dir).expanduser().resolve() if base_dir is not None else Path.cwd()
    )

    try:
        cfg = OmegaConf.load(yaml_path)
    except Exception as exc:  # noqa: BLE001 - 统一收敛为 ConfigError
        raise ConfigError(f"无法加载 YAML 文件 '{yaml_path}': {exc}") from exc

    if not OmegaConf.is_dict(cfg):
        raise ConfigError(f"YAML 顶层必须是映射，实际为 {type(cfg).__name__}")

    try:
        raw = OmegaConf.to_container(cfg, resolve=True)
    except Exception as exc:  # noqa: BLE001 - 未解析插值等
        raise ConfigError(f"解析 YAML 配置失败（可能存在未解析插值）: {exc}") from exc

    if not isinstance(raw, dict):
        raise ConfigError("YAML 顶层必须是映射")

    raw_nodes = raw.get("nodes")
    if not isinstance(raw_nodes, dict) or not raw_nodes:
        raise ConfigError("YAML 顶层缺少非空的 'nodes' 映射")

    nodes = {
        name: _build_node(str(name), node_cfg, effective_base_dir)
        for name, node_cfg in raw_nodes.items()
    }
    outputs = _parse_outputs(raw.get("outputs"))
    return nodes, outputs


def _parse_outputs(raw_outputs: Any) -> list[str] | None:
    if raw_outputs is None:
        return None
    if not isinstance(raw_outputs, list) or not all(isinstance(item, str) for item in raw_outputs):
        raise ConfigError("顶层 'outputs' 必须是节点名（字符串）列表")
    return list(raw_outputs)


def _build_node(name: str, raw: Any, base_dir: Path) -> Node:
    if not isinstance(raw, dict):
        raise ConfigError(f"节点 '{name}' 的配置必须是映射")

    if "_target_" not in raw:
        raise ConfigError(f"节点 '{name}' 缺少必填字段 '_target_'")
    target = raw["_target_"]
    if not isinstance(target, str) or not target:
        raise ConfigError(f"节点 '{name}' 的 '_target_' 必须是非空字符串")

    inputs = _parse_inputs(name, raw.get("_input_"))
    requires = _parse_require(name, raw.get("_require_"))
    when = _parse_when(name, raw.get("_when_"))
    stop_target, stop_static_kwargs, stop_fn = _parse_stop(name, raw.get("_stop_"))
    static_kwargs = {key: value for key, value in raw.items() if key not in RESERVED_KEYS}

    raw_callable = _resolve_callable(name, target)
    region_end: str | None = None
    executor: TaskExecutor | None = None
    if raw_callable is parallel:
        region_end, executor = _extract_region_metadata(name, static_kwargs)
    elif raw_callable is gather:
        static_kwargs = _resolve_gather_reducer(name, static_kwargs)

    static_kwargs = _inject_base_dir(name, raw_callable, static_kwargs, base_dir)
    _validate_signature(name, raw_callable, inputs, static_kwargs)

    # 静态参数由 partial 绑定；``_partial_`` 放在最后，保证用户的写法不会覆盖库的注入
    node_cfg = {**static_kwargs, "_target_": target, "_partial_": True}
    try:
        bound = instantiate(node_cfg)
    except Exception as exc:  # noqa: BLE001
        raise ConfigError(f"节点 '{name}' 实例化失败: {exc}") from exc

    return Node(
        name=name,
        fn=bound,
        target=target,
        inputs=inputs,
        requires=requires,
        static_kwargs=static_kwargs,
        when=when,
        stop_fn=stop_fn,
        stop_target=stop_target,
        stop_static_kwargs=stop_static_kwargs,
        region_end=region_end,
        executor=executor,
    )


def _extract_region_metadata(
    name: str,
    static_kwargs: dict[str, Any],
) -> tuple[str, TaskExecutor]:
    """把并行区域起点的 ``end`` / ``executor`` 截流为区域元数据。

    二者 MUST NOT 进入 splitter 的 ``partial``；``num_parts`` / ``n_per_part``
    保留为 splitter 静态参数，并校验恰好提供一个正整数。返回
    ``(配对 gather 节点名, 执行器实例)``。
    """
    end = static_kwargs.pop("end", None)
    if not isinstance(end, str) or not end:
        raise ConfigError(
            f"并行区域起点 '{name}' 缺少必填的 'end'（配对 gather 节点名）"
        )

    raw_executor = static_kwargs.pop("executor", None)
    if isinstance(raw_executor, str):
        executor_cfg: dict[str, Any] = {"_target_": raw_executor}
    elif isinstance(raw_executor, dict):
        executor_cfg = dict(raw_executor)
    else:
        raise ConfigError(
            f"并行区域起点 '{name}' 缺少必填的 'executor'"
            f"（如 {{_target_: con_dag.parallel.ThreadExecutor}}）"
        )
    try:
        executor = instantiate(executor_cfg)
    except Exception as exc:  # noqa: BLE001
        raise ConfigError(
            f"并行区域起点 '{name}' 的 'executor' 实例化失败: {exc}"
        ) from exc
    if not callable(getattr(executor, "map", None)):
        raise ConfigError(
            f"并行区域起点 '{name}' 的 'executor' 必须实现 map(fn, items)，"
            f"实际为 {type(executor).__name__}"
        )

    has_num_parts = "num_parts" in static_kwargs
    has_n_per_part = "n_per_part" in static_kwargs
    if has_num_parts == has_n_per_part:
        raise ConfigError(
            f"并行区域起点 '{name}' 的 'num_parts' 与 'n_per_part' 必须恰好提供一个"
        )
    key = "num_parts" if has_num_parts else "n_per_part"
    value = static_kwargs[key]
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ConfigError(
            f"并行区域起点 '{name}' 的 '{key}' 必须是正整数，实际为 {value!r}"
        )
    return end, executor


def _resolve_gather_reducer(
    name: str,
    static_kwargs: dict[str, Any],
) -> dict[str, Any]:
    """把 gather 的 ``reducer`` 规范化为内嵌 ``_partial_: true`` 的纯数据配置。

    支持字符串路径或含 ``_target_`` 的映射；库内自动注入 ``_partial_``，用户无需
    书写 Hydra 内部键。返回值仍是纯数据，``Node.to_spec()`` 可无损导出并重建。
    未声明 ``reducer`` 时原样返回。
    """
    raw_reducer = static_kwargs.get("reducer")
    if raw_reducer is None:
        return static_kwargs

    if isinstance(raw_reducer, str):
        reducer_cfg: dict[str, Any] = {"_target_": raw_reducer}
    elif isinstance(raw_reducer, dict):
        reducer_cfg = dict(raw_reducer)
    else:
        raise ConfigError(
            f"节点 '{name}' 的 'reducer' 必须是 callable 路径字符串或含 '_target_' 的映射，"
            f"实际为 {raw_reducer!r}"
        )
    reducer_cfg["_partial_"] = True
    try:
        instantiate(reducer_cfg)
    except Exception as exc:  # noqa: BLE001
        raise ConfigError(
            f"节点 '{name}' 的 'reducer' 无法解析为 '{reducer_cfg.get('_target_')}': {exc}"
        ) from exc

    return {**static_kwargs, "reducer": reducer_cfg}


def _parse_when(name: str, raw_when: Any) -> str | None:
    if raw_when is None:
        return None
    if not isinstance(raw_when, str) or not raw_when:
        raise ConfigError(
            f"节点 '{name}' 的 '_when_' 必须是非空字符串（上游节点名），"
            f"实际为 {raw_when!r}"
        )
    return raw_when


def _parse_stop(
    name: str, raw_stop: Any
) -> tuple[str | None, dict[str, Any], Callable[..., Any] | None]:
    """解析 ``_stop_`` 为纯数据与其绑定后的 partial 条件 callable（构建期不执行）。

    合法形式：① 非空字符串（条件函数路径）；② 含 ``_target_`` 的映射（可附带静态参数）。
    返回 ``(stop_target, stop_static_kwargs, stop_fn)``；未声明时三者分别为
    ``None`` / ``{}`` / ``None``。数据与绑定同源产出，保证 ``Node.to_spec()`` 无损。
    """
    if raw_stop is None:
        return None, {}, None

    if isinstance(raw_stop, str):
        stop_target: Any = raw_stop
        stop_static_kwargs: dict[str, Any] = {}
    elif isinstance(raw_stop, dict):
        stop_target = raw_stop.get("_target_")
        stop_static_kwargs = {
            key: value for key, value in raw_stop.items() if key != "_target_"
        }
    else:
        stop_target = None
        stop_static_kwargs = {}

    if not isinstance(stop_target, str) or not stop_target:
        raise ConfigError(
            f"节点 '{name}' 的 '_stop_' 必须是非空字符串（条件函数路径）"
            f"或含 '_target_' 的映射，实际为 {raw_stop!r}"
        )

    try:
        stop_fn = instantiate(
            {**stop_static_kwargs, "_target_": stop_target, "_partial_": True}
        )
    except Exception as exc:  # noqa: BLE001
        raise ConfigError(
            f"节点 '{name}' 的 '_stop_' 无法解析为 '{stop_target}': {exc}"
        ) from exc

    _validate_stop_signature(name, stop_fn, stop_target)
    return stop_target, stop_static_kwargs, stop_fn


def _validate_stop_signature(
    name: str,
    stop_fn: Callable[..., Any],
    target: str,
) -> None:
    """校验 stop 条件函数能否以节点输出作为唯一位置实参完成调用；签名不可读时跳过。"""
    sig = _signature_or_none(stop_fn)
    if sig is None:
        return
    try:
        sig.bind(object())
    except TypeError as exc:
        raise ConfigError(
            f"节点 '{name}' 的 '_stop_' 条件函数 '{target}' 无法以节点输出"
            f"作为第一个位置实参调用（签名: {sig}）: {exc}"
        ) from exc


def _parse_inputs(name: str, raw_inputs: Any) -> dict[str, str]:
    if raw_inputs is None:
        return {}
    if not isinstance(raw_inputs, dict):
        raise ConfigError(f"节点 '{name}' 的 '_input_' 必须是 形参名 → 上游节点名 的映射")
    for param, upstream in raw_inputs.items():
        if not isinstance(param, str) or not isinstance(upstream, str):
            raise ConfigError(
                f"节点 '{name}' 的 '_input_' 必须是字符串到字符串的映射，"
                f"实际出现 {param!r}: {upstream!r}"
            )
    return dict(raw_inputs)


def _parse_require(name: str, raw_require: Any) -> tuple[str, ...]:
    """解析 ``_require_`` 为有序去重的上游节点名元组。

    合法形式：① 非空字符串（单个上游节点名）；② 字符串列表（元素均为非空字符串）。
    空列表等价于未声明。自引用在解析阶段直接报错。
    """
    if raw_require is None:
        return ()

    if isinstance(raw_require, str):
        items = [raw_require]
    elif isinstance(raw_require, list):
        items = raw_require
    else:
        raise ConfigError(
            f"节点 '{name}' 的 '_require_' 必须是上游节点名字符串或字符串列表，"
            f"实际为 {raw_require!r}"
        )

    result: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item:
            raise ConfigError(
                f"节点 '{name}' 的 '_require_' 元素必须是非空字符串（上游节点名），"
                f"实际为 {item!r}"
            )
        if item == name:
            raise ConfigError(f"节点 '{name}' 的 '_require_' 不能引用自身")
        if item not in result:
            result.append(item)
    return tuple(result)


def _resolve_callable(name: str, target: str) -> Callable[..., Any]:
    """仅用于签名校验：以 partial 方式拿到原始 callable，不执行任何节点逻辑。"""
    try:
        pointer = instantiate({"_target_": target, "_partial_": True})
    except Exception as exc:  # noqa: BLE001
        raise ConfigError(f"节点 '{name}' 的 '_target_' 无法解析为 '{target}': {exc}") from exc
    return pointer.func if isinstance(pointer, functools.partial) else pointer


def _signature_or_none(obj: Any) -> inspect.Signature | None:
    try:
        return inspect.signature(obj)
    except (TypeError, ValueError):
        return None


def _inject_base_dir(
    name: str,
    fn: Callable[..., Any],
    static_kwargs: dict[str, Any],
    base_dir: Path,
) -> dict[str, Any]:
    """把构建期基准目录注入显式声明 ``base_dir`` 形参的节点。

    仅当签名可读、签名中存在名为 ``base_dir`` 且种类可关键字传入的形参、
    且静态参数未显式提供该键时注入。``**kwargs`` 节点（如 ``pack``）不被注入，
    避免把基准目录混入命名输入；签名不可读时跳过，由节点自行回退。
    """
    if "base_dir" in static_kwargs:
        return static_kwargs

    sig = _signature_or_none(fn)
    if sig is None:
        return static_kwargs

    param = sig.parameters.get("base_dir")
    if param is None or param.kind not in _KEYWORD_KINDS:
        return static_kwargs

    value = str(base_dir)
    logger.debug("节点 '%s' 注入 base_dir=%s", name, value)
    return {**static_kwargs, "base_dir": value}


def _validate_signature(
    name: str,
    fn: Callable[..., Any],
    inputs: dict[str, str],
    static_kwargs: dict[str, Any],
) -> None:
    """构建期签名校验；签名不可读时跳过放行。

    函数节点与类节点统一处理：类节点的调用即构造，``inspect.signature(cls)``
    给出的正是 ``__init__`` 可接受的参数，静态参数与 ``_input_`` 都进入该签名。
    ``_require_`` 不参与校验：它既不绑定亦不注入任何数据。
    """
    sig = _signature_or_none(fn)
    if sig is None:
        return
    _check_bindings(name, sig, set(static_kwargs) | set(inputs), "参数")


def _check_bindings(
    name: str,
    sig: inspect.Signature,
    provided: Any,
    label: str,
) -> None:
    """校验 ``provided`` 中的键能否全部作为关键字传入 ``sig``，以及必填参数是否覆盖。"""
    params = sig.parameters
    has_var_keyword = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    provided = list(provided)

    if not has_var_keyword:
        unknown = [
            key
            for key in provided
            if key not in params or params[key].kind not in _KEYWORD_KINDS
        ]
        if unknown:
            unknown_text = ", ".join(f"'{key}'" for key in unknown)
            raise ConfigError(
                f"节点 '{name}' 的 {label} 中包含签名不接受的参数: {unknown_text}"
                f"（签名: {sig}）"
            )

    missing = [
        pname
        for pname, param in params.items()
        if param.kind in _KEYWORD_KINDS
        and param.default is inspect.Parameter.empty
        and pname not in provided
    ]
    if missing:
        missing_text = ", ".join(f"'{pname}'" for pname in missing)
        raise ConfigError(
            f"节点 '{name}' 缺少必填参数: {missing_text}（签名: {sig}）"
        )
