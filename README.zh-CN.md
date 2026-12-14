# con_dag

[English](README.md) | 简体中文

一个由纯 YAML 驱动的**轻量进程内**工作流引擎。用普通 Python callable 定义节点，通过命名依赖把它们连成 DAG，一行调用完成执行——没有分布式调度器、没有序列化层、没有框架托管的中间产物。

```python
import con_dag

result = con_dag.run("workflow.yaml")
```

## 为什么需要 con_dag

常见的工作流编排器（Prefect、Dagster、Airflow 等）面向分布式、持久化、重试密集的流水线。这类设计带来额外负担：节点产物必须经过框架自己的存储/序列化机制，执行往往跨进程，YAML 语法里还会出现框架内部概念。

`con_dag` 面向相反的极端场景：

- **进程内对象直传**——节点输出以普通 Python 对象直接交给下游节点，不做任何序列化。
- **纯 YAML + 自定义 Python 算子**——工作流文件只包含节点名、`_target_` 指针、静态参数和依赖关系。
- **Hydra 负责构建、networkx 负责图逻辑、自研引擎负责执行**——各司其职。

## 特性

- **单一入口**：`con_dag.run("workflow.yaml")` 完成解析、构建、校验与执行。
- **分层 API**：`Workflow.load(path)` 完成构建并暴露 `.graph`、`.nodes`、`.topological_order`；`Workflow.run()` 执行。
- **自动注入 `_partial_`**：用户永远不需要书写 Hydra 内部键；静态参数在构建期绑定到 callable，绝不提前执行。
- **命名依赖映射**：`_input_: {形参名: 上游节点名}`，语义显式，上游签名重排不影响下游。
- **仅排序依赖 `_require_`**：`_require_: [prep]` 只排序、不传数据；它是硬依赖，上游被跳过或断路时当前节点级联跳过。
- **构建期校验**：`_target_` 缺失、形参名拼错、签名不接受的参数、必填参数缺失、引用不存在的 `_input_` / `_when_` / `_require_` 节点、同名冲突、依赖环、未知 `outputs`，全部在任何节点执行前报错。
- **确定性执行**：按拓扑序串行执行，每个节点至多执行一次。
- **fail-fast**：任一节点抛异常立即终止（无重试、无部分结果），异常携带出错节点名。
- **`_when_` 条件节点**：节点可引用某个上游节点，其输出为 falsy 时跳过该节点；跳过会沿 `_input_` 与 `_require_` 级联到所有下游。
- **`_stop_` 生产者侧断路，双源并存**：节点可在返回值中携带 `_stop_: true`，也可在 YAML 中声明 `_stop_` 条件函数；任一成立即终止其 `_input_` / `_require_` 下游，而 `_when_` 引用不受影响。
- **输出信封（`_res_` / `_stop_`）**：返回 `{"_res_": 值, "_stop_": true}` 即可让标量结果与停止信号并存；非映射输出保持原有行为不变。
- **并行区域**：两个内置节点（`con_dag.parallel.parallel` / `con_dag.parallel.gather`）把严格闭合的子 DAG 变成「同一子流程跑多份数据分片」，可选串行、线程或进程执行；结果按分区序收集，缺位以 `SKIPPED` 占位。
- **可选 `outputs` 声明**：YAML 可声明 `run()` 对外暴露哪些节点的结果。
- **内置胶水算子**：`con_dag.ops` 覆盖 YAML/JSON/文本读写、JSONPath 查询、dict/list 组装、`argv` 解析、文件落盘与调试打点。

## 环境要求

- Python 3.12
- [pixi](https://pixi.sh)（本仓库推荐的环境管理工具）
- 运行时依赖：`hydra-core >=1.3.8,<2`、`jsonpath-ng >=1.6,<2`、`networkx >=3.7,<4`

## 安装

从 PyPI 安装（标准 wheel）：

```bash
pip install con_dag
```

开发时使用 pixi（以 editable 方式安装包及其依赖）：

```bash
pixi install
```

或使用 pip：

```bash
pip install -e ".[dev]"
```

## 快速开始

创建 `nodes.py`：

```python
from pathlib import Path


def load_text(path: str) -> str:
    return Path(path).read_text(encoding="utf-8")


def uppercase(text: str) -> str:
    return text.upper()


def save_text(text: str, path: str) -> str:
    Path(path).write_text(text, encoding="utf-8")
    return path
```

创建 `workflow.yaml`：

```yaml
nodes:
  load:
    _target_: nodes.load_text
    path: input.txt
  transform:
    _target_: nodes.uppercase
    _input_:
      text: load          # 把 load 的输出作为 text 实参传入
  save:
    _target_: nodes.save_text
    _input_:
      text: transform
    path: output.txt      # 静态参数

outputs: [save]           # 返回值只暴露 save
```

运行：

```python
import con_dag

result = con_dag.run("workflow.yaml")
print(result)  # {'save': 'output.txt'}
```

分层用法：

```python
import con_dag

wf = con_dag.Workflow.load("workflow.yaml")  # 解析 → 实例化 → 构图 → 校验
print(wf.topological_order)                  # ['load', 'transform', 'save']
print(wf.graph)                              # networkx.MultiDiGraph
print(wf.run())
```

可直接运行的示例见 [examples/](examples/)。

## 结构图导出

`Workflow.to_mermaid()` 把校验后的图导出为确定性的 mermaid `flowchart` 文本——零额外依赖，可直接入库、做 diff、贴进 PR：

```python
import con_dag

wf = con_dag.Workflow.load("workflow.yaml")
print(wf.to_mermaid())                  # mermaid 文本
print(wf.to_mermaid(direction="LR"))    # 横向布局，大图更易读
```

节点标签显示「节点名 + `_target_` 短名」：短名默认取最后一段；多个节点短名相同时，冲突组整体升级为末两段，仍冲突则退回完整路径。YAML 中声明了 `_stop_` 的节点带 ` [stop]` 标记——该标记只反映配置声明，节点运行时返回的 `_stop_: true` 无法从静态文本预知。`outputs` 声明的节点使用更粗的描边。

边上**不写任何文字**，边类型只由颜色区分：

| 边类型 | 声明来源 | 颜色 |
|---|---|---|
| `input` | `_input_` | `#3b82f6`（蓝） |
| `when` | `_when_` | `#f59e0b`（橙） |
| `require` | `_require_` | `#94a3b8`（灰） |

`Workflow.export_diagram(path)` 写入文本，并按后缀选择后端：

| 后缀 | 行为 |
|---|---|
| `.mmd` / `.mermaid` | UTF-8 纯文本，无需额外依赖。 |
| `.svg` / `.png` / `.jpg` / `.jpeg` / `.pdf` | 经可选依赖 `mermaidx` 渲染。 |

```bash
pip install "con_dag[viz]"   # 可选渲染器
```

```python
wf.export_diagram("dag.mmd")                 # 纯文本
wf.export_diagram("dag.svg", theme="dark")   # 渲染，需要 con_dag[viz]
wf.export_diagram("dag.png", scale=2.0)      # 栅格放大：仅 .png / .jpg / .jpeg
```

未知后缀与无后缀抛 `ConfigError`；未安装 `mermaidx` 时渲染后缀抛 `VizDependencyError`，而 `.mmd` 仍可正常导出。返回值为解析后的绝对路径字符串，父目录不存在时不会隐式创建。模块函数 `con_dag.viz.to_mermaid(wf)` 与 `con_dag.viz.render_diagram(source, path)` 暴露同样的两步。

## 并行区域

**并行区域**把一段子 DAG 跑在多份数据分片上，可选线程或进程。区域由两个内置节点声明，不需要任何新 YAML 语法：

```yaml
nodes:
  docs:
    _target_: mylib.load_docs
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: docs                  # 必须是普通 Python list
    end: merge                    # 配对的 gather 节点
    executor:
      _target_: con_dag.parallel.ThreadExecutor
      max_workers: 4
    num_parts: 4                  # 或 n_per_part: 256
  infer:
    _target_: mylib.infer
    _input_:
      part: start                 # 隐式 scatter：当前任务的分区
  merge:
    _target_: con_dag.parallel.gather
    _input_:
      rows: infer                 # 隐式 gather：按分区序排列的列表
outputs: [merge]
```

规则：

- 起点的 `_target_` MUST 为 `con_dag.parallel.parallel`。splitter 固定内置、不可插拔，只把 `list` 切成连续块：`num_parts=N` 切成至多 N 个近似等长块，`n_per_part=K` 每块 K 个；二者必须恰好提供一个。空 list 得到 0 个分区。
- `end` 与 `executor` 是**区域元数据**：构建期被截流，绝不绑进 splitter。`executor` 必填，指向 `SerialExecutor`、`ThreadExecutor(max_workers=...)` 或 `ProcessExecutor(max_workers=...)`。
- 区域 body 是严格夹在 `start` 与 `end` 之间的全部节点，且必须**严格闭合**：body 节点只能读 `start` 与其他 body 节点。任何发散分支（从起点可达但不通向终点）或外部注入（通向终点但不从起点可达，含 `_when_` / `_require_` 外部引用）都会在构建期抛 `ParallelRegionError`；终点必须从起点可达，且 `gather` 不得直接以起点为输入。
- 不支持嵌套区域；一个 `gather` 只能被一个 `start` 认领；两个区域不得重叠。
- `outputs` 可引用 `gather` 终点或区域外节点，绝不能引用起点或 body 节点。
- 每个任务在区域边界对自己的分区 `deepcopy`，随后在任务内重建所有 body callable。静态参数跨任务共享、不拷贝；body 内部数据传递沿用既有的「同一引用」语义。
- `gather` 的每个 `_input_` 形参收到一个列表：长度等于分区数、按**分区序号**（而非完成顺序）排列、以**形参名**出键。某任务没有产出时该位置为 `con_dag.SKIPPED` 哨兵（pickle 往返仍是同一对象）。可选 `reducer: pkg.reducer`（字符串）或 `_target_` 映射：它以 `{形参名: 列表}` 为唯一实参调用，返回值即节点载荷。
- 任务内 `_stop_` 只在该任务内级联：不算区域失败，也不取消兄弟任务；其 egress 在 `gather` 中表现为 `SKIPPED`。
- 失败保持 fail-fast，包装为含失败节点名与分区序号的 `NodeExecutionError`。`ThreadExecutor` 停止派发新任务、等在飞线程自然结束、抛分区序号最小的失败；`ProcessExecutor` 停止派发并 `terminate` 在飞进程。

执行器选型：线程共享同一解释器，受 GIL 限制，`ThreadExecutor` 只对 IO-bound 有收益；CPU-bound 请用 `ProcessExecutor`。在 `spawn` 启动方式（Windows/macOS 默认）下，工作流必须运行在 `if __name__ == "__main__":` 守卫内，所有 `_target_` 都必须可导入（定义在 `__main__` 里的函数不可用），分区数据与静态参数必须可 pickle。序列化失败会显式报错并注明分区序号，绝不静默降级为串行。

并行区域**尚未**纳入 `Workflow.to_mermaid()` / `export_diagram()` 的可视化：结构图把区域节点当作普通节点绘制，不做区域分组。

## YAML 参考

### 顶层字段

| 字段 | 必填 | 说明 |
|---|---|---|
| `nodes` | 是 | 节点名 → 节点配置的映射，不能为空。 |
| `outputs` | 否 | 节点名列表。省略时 `run()` 返回全部节点结果；声明时只返回列表中的子集。 |

### 节点配置

| 字段 | 必填 | 说明 |
|---|---|---|
| `_target_` | 是 | 指向可导入 Python callable（函数或类）的点分路径。 |
| `_input_` | 否 | `形参名 → 上游节点名` 映射，上游结果作为关键字实参注入。 |
| `_require_` | 否 | 仅排序依赖：上游节点名字符串或字符串列表。只建边、不注入数据；属硬依赖——被引用节点被跳过或断路时，当前节点级联跳过。见[仅排序依赖](#仅排序依赖-_require_)。 |
| `_when_` | 否 | 上游节点名，作为运行期条件。仅当该节点输出为 truthy 时执行当前节点，见[条件跳过](#条件跳过-_when_)。 |
| `_stop_` | 否 | 生产者侧断路条件：条件函数路径（字符串）或含 `_target_` 与静态参数的映射。以本节点归一化载荷为唯一位置实参调用；MUST 返回 `bool`；`true` 时终止其 `_input_` / `_require_` 下游。节点返回值中的 `_stop_: true` 是等价且优先级更高的另一来源，见[生产者侧断路](#生产者侧断路-_stop_)。 |
| *其余字段* | 否 | 全部作为静态参数，在构建期绑定到 callable。 |

```yaml
nodes:
  node_name:
    _target_: pkg.module.function
    _input_:
      parameter_name: upstream_node_name
    static_parameter: value
```

### 依赖语义

- 一条 `_input_` 记录 `形参: 上游节点` 生成一条边 `上游 → 当前节点`，`kind="input"`。
- 一条 `_when_: 上游节点` 引用生成一条边 `上游 → 当前节点`，`kind="when"`。
- 一条 `_require_: 上游节点` 依赖生成一条边 `上游 → 当前节点`，`kind="require"`。
- 图对象为 `networkx.MultiDiGraph`。不同来源的边是**平行边**（绝不合并）；同一来源（同一 `kind`）下同一上游至多一条边——`_input_` 中多个形参指向同一上游时合并为一条 `input` 边。
- `_stop_` 声明**不生成任何图边**：它是生产者侧控制流声明，不是依赖。
- `_input_` 是节点间**唯一**的运行时数据传递方式；`_require_` 只排序、不传数据。
- OmegaConf 插值（`${...}`）可用于同文件静态配置复用，但运行时值必须通过 `_input_` 流动。

### 仅排序依赖（`_require_`）

有些步骤必须先完成、但无需消费其输出——建目录、建表、下载资产。这类依赖用 `_require_` 声明，而不必伪造一个 `_input_` 形参：

```yaml
nodes:
  init_db:
    _target_: nodes.init_db
  train:
    _target_: nodes.train
    _require_: [init_db]   # 只排序：不注入任何数据
```

- 值可以是单个节点名字符串或字符串列表；重复项保序去重，空列表等价于未声明。
- 每条依赖生成一条 `kind="require"` 的图边，参与拓扑排序与环检测。
- **硬依赖**：任一被引用节点被跳过（`_when_` 为假或级联跳过）或断路（`_stop_`）时，当前节点级联跳过——不调用 callable、不抛异常，与 `_input_` 的级联语义一致。
- 不传数据：上游输出绝不注入当前节点，`_require_` 也不参与签名校验。
- 与 `_when_` 正交：只看依赖节点的执行状态，不改变 `_when_` 求值，`_when_` 边也不因 `_require_` 门控而级联。
- 自引用在解析期抛 `ConfigError`；引用不存在的节点在构图期抛 `GraphError`。

### 条件跳过（`_when_`）

任意节点都可声明 `_when_: 上游节点`。执行到达该节点时，会对被引用节点的输出做 `bool(value)` 求值：

| 被引用节点状态 | 结果 |
|---|---|
| 已执行且输出 truthy | 当前节点执行 |
| 已执行且输出 falsy | 当前节点跳过 |
| 已被跳过（无输出） | 视为 falsy → 当前节点跳过 |

被跳过的节点不会被调用、不会写入结果上下文；所有在 `_input_` 或 `_require_` 中依赖它的节点也会被跳过（级联）。跳过是合法路径而非失败：不抛 `NodeExecutionError`，也不破坏 fail-fast。

```yaml
nodes:
  check:
    _target_: nodes.is_ready
  train:
    _target_: nodes.train
    _when_: check          # 仅当 check 返回 truthy 时执行
  report:
    _target_: nodes.report
    _input_:
      value: train       # train 被跳过时自动级联跳过
```

说明：

- 条件逻辑留在 Python：写一个返回 truthy/falsy 的 callable 即可，库不提供表达式 DSL。
- 精确语义是对被引用节点的**归一化载荷**做 `bool(value)`；`_res_` 与 `_stop_` 对 `_when_` 永远不可见，已终止节点也只暴露其载荷。若 `None` / `0` / `""` 等存在歧义，请在条件节点里返回显式 `bool`。若 `bool(value)` 抛异常（如 numpy 数组），会抛 `WhenEvaluationError` 并终止执行。
- `_when_` 引用参与环检测，且必须指向已定义节点；两者均在构建期校验。
- 日志：库只在名为 `con_dag` 的 logger 上 emit，绝不配置 handler 或级别。每个被跳过的节点记一条 `DEBUG`；当声明的 `outputs` 引用了被跳过的节点时，以单条 `WARNING` 列出缺失项，`run()` 仍返回其余键。

### 输出信封（`_res_` / `_stop_`）

节点可以返回普通值（字符串、数字、DataFrame 等），也可以在顶层返回**映射信封**：

```python
def fetch():
    if rows == 0:
        return {"_res_": None, "_stop_": True}
    return {"_res_": rows, "_stop_": False}
```

| 键 | 含义 |
|---|---|
| `_res_` | 载荷槽：节点值即该键的值 |
| `_stop_` | 停止信号：MUST 为 `bool`；`true` 时终止其 `_input_` / `_require_` 下游 |

规则：

- 含 `_res_`：payload 为 `raw["_res_"]`；除 `_res_`/`_stop_` 外的其他键被忽略，并通过 `con_dag` logger 记一条 `WARNING`（含节点名与被忽略的键）。
- 不含 `_res_`：payload 为移除 `_stop_` 后的映射本身。因此只返回 `{"_stop_": True}` 时 payload 为空 `{}`；需要保留数据请用 `_res_` 承载。
- 非映射输出：payload 为返回值本身、stop 为 `false`（内部等价于自动 `_res_` 承载），行为与变更前一致。
- 信封**只在顶层识别**，嵌套映射不会被扫描。
- 库绝不原地修改节点返回的对象；payload 通过复制构造。
- `_res_` 与 `_stop_` 是框架保留键：引擎把每个结果归一化为 `(payload, stop)` 并只存 payload。它们不进入上下文、不注入下游参数、不参与 `_when_`、不出现在 `run()` 返回值中。

### 生产者侧断路（`_stop_`）

`_when_` 是消费者侧门控：下游节点询问上游输出是否允许自己运行。`_stop_` 是对偶的生产者侧声明：节点宣布自己的输出是这条路的终点。

断路有**两个来源**，OR 合并：

1. **返回值信号**——节点返回的映射顶层含 `_stop_`。
2. **配置级条件函数**——节点在 YAML 中声明 `_stop_`。

```yaml
nodes:
  fetch:
    _target_: nodes.fetch
    _stop_: nodes.is_empty        # 字符串形式：无静态参数
  fetch_below:
    _target_: nodes.fetch
    _stop_:                      # 映射形式：绑定静态参数
      _target_: nodes.below
      threshold: 3
```

```python
# 返回值来源：节点根据完整内部状态自行决定
def fetch():
    if rows == 0:
        return {"_res_": None, "_stop_": True}
    return {"_res_": rows, "_stop_": False}
```

求值顺序：先读返回值信号；其为 `true` 时节点终止且**不再调用**配置级条件函数；为 `false` 或缺省时才调用配置级条件函数（若已声明）。

| 条件结果 | 行为 |
|---|---|
| `True`（任一来源） | 该节点**已终止**：它确实执行过、payload 保留在上下文；所有经 `_input_` 或 `_require_` 连接的下游节点级联跳过，无逃生门 |
| `False` / 缺省（两来源皆非真） | 该节点行为与未声明 `_stop_` 完全一致 |

- **严格布尔**：两个来源 MUST 返回真正的 `bool`。返回值 `_stop_` 非布尔抛 `NodeOutputError`；配置级结果非布尔抛 `StopEvaluationError`。`numpy.bool_` 不是 `bool`，请自行 `bool(...)` 转换。
- 配置级条件函数以**本节点归一化载荷作为唯一位置实参**（不是原始信封），在节点执行成功后求值。
- 契约：`def condition(payload) -> bool`。映射形式下可附带静态参数；它们在构建期以 partial 绑定，`Workflow.load()` 期间绝不执行。
- `_stop_` 是保留键：不进入静态参数，不传给节点 callable。
- `_stop_` 不产生图边，不参与环检测与引用校验。
- `_when_` 边正交且只看纯数据：被终止节点的 payload 仍在上下文，任何经 `_when_` 引用它的节点照常对 `bool(payload)` 求值——停止信号与配置级条件都不参与。
- 日志：断路成立时通过 `con_dag` logger 记且仅记一条 `DEBUG`（含节点名与触发来源）；无停止发生时不记该类日志。
- 选择指引：纯函数、不感知框架协议的判定写在配置级条件函数里（`def is_empty(payload) -> bool`）；需要节点内部计算出的状态时，直接在返回值中携带 `_stop_`。
- 取舍：断路**刻意没有逃生门**。若需要对空/falsy 输出做兜底处理，请在消费者侧用 `_when_` 表达，而不要声明 `_stop_`。

## 内置算子（`con_dag.ops`）

`con_dag.ops` 提供可在 YAML 中以 `_target_: con_dag.ops.<name>` 直接引用的胶水算子：

| 算子 | 作用 | 返回值 |
|---|---|---|
| `load_yaml(path, resolve=False, base_dir=None)` | 通过 OmegaConf 读取 YAML；`resolve=False` 保留 `${...}` 字面量，`resolve=True` 解析插值。 | 信封（映射套 `{"_res_": ...}`） |
| `load_json(path, encoding="utf-8", base_dir=None)` | 用标准库读取 JSON。 | 信封 |
| `load_text(path, encoding="utf-8", base_dir=None)` | 读取文本文件。 | 裸字符串 |
| `jsonpath(data, expr, default=<未提供>)` | JSONPath 单值查询（0 或 1 个匹配）。 | 匹配值（映射套信封） |
| `jsonpath_all(data, expr)` | JSONPath 多值查询。 | 全部匹配值列表 |
| `pack(**kwargs)` | 把命名输入打包为 dict。 | `{"_res_": {...}}` |
| `merge_dicts(**dicts)` | 按 `_input_` 键顺序浅合并映射，后者覆盖同名键。 | `{"_res_": {...}}` |
| `concat_lists(**lists)` | 按 `_input_` 键顺序拼接序列。 | 新 list |
| `cli_args(argv=None, typed=False, prefix=None)` | 解析 `--` 长选项。 | `{"_res_": {...}}` |
| `save_yaml(data, path, base_dir=None)` | 以 UTF-8 写入 YAML。 | 解析后的绝对路径字符串 |
| `save_json(data, path, indent=2, base_dir=None)` | 以 `ensure_ascii=False` 写入 JSON。 | 解析后的绝对路径字符串 |
| `save_text(text, path, encoding="utf-8", base_dir=None)` | 以 UTF-8 写入文本。 | 解析后的绝对路径字符串 |
| `echo(value, label=None)` | 原值透传并记一条 INFO 日志。 | `value` |

### 返回信封规则

算子返回值为映射时一律返回 `{"_res_": 数据}`，非映射结果原值直出。引擎会把裸映射当作载荷并剥离 `_stop_`，因此数据 dict 中合法出现的 `_res_` / `_stop_` 会被误判；`pack` / `merge_dicts` 用于构造 dict 载荷，`jsonpath` 选中映射时也按同一规则套信封。

### `base_dir` 与相对路径

`Workflow.load(path, base_dir=None)` 与 `con_dag.run(path, base_dir=None)` 接受可选基准目录（省略时取 `Path.cwd()`）。基准目录在构建期被确定，并且**仅**注入给签名中显式声明 `base_dir` 形参的节点；`pack` 等 `**kwargs` 节点不会被注入。文件类算子的相对路径以 `base_dir` 解析，绝对路径仅做 `resolve()` 规范化；`save_*` 始终返回解析后的绝对路径字符串。`base_dir` 只能来自 API：YAML 顶层的 `base_dir` 字段会被忽略。

### `cli_args` 边界

只解析 `--` 长选项（`--key=value`、`--key value`、裸 `--flag` → `True`），位置参数一律忽略。默认 `typed=False` 时所有值保持字符串——前导零与版本号不被改写；`typed=True` 时才尝试 JSON 解析（`1` → `int`、`true` → `bool`、`null` → `None`），解析失败保留原字符串。`prefix` 只保留带该前缀的键并剥离前缀。库被嵌入 pytest/Jupyter 或被其他程序调用时，`sys.argv` 不是用户命令行，应显式传入 `argv=[...]`。

### JSONPath 语法

`jsonpath` / `jsonpath_all` 采用完整 `jsonpath-ng` 语法，含点/括号访问（`$['train.loss']`）、`[*]`、递归下降 `..` 与过滤器（如 `$.items[?(@.price > 10)].id`）。表达式在运行期解析：`jsonpath` 零匹配抛 `KeyError`（除非提供 `default`）、多匹配抛 `ValueError` 并提示改用 `jsonpath_all`；`jsonpath_all` 始终返回列表，零匹配为 `[]`。

## 节点契约

节点可以是任意 callable：

- **函数节点**——`_target_` 指向函数。静态参数与 `_input_` 合并为一次关键字调用。
- **类节点**——`_target_` 指向类。调用节点即构造实例：静态参数与 `_input_` 都传给 `__init__`。构造被推迟到执行期，`Workflow.load()` 期间不会创建任何对象。

```python
class Multiplier:
    def __init__(self, factor=2):
        self.factor = factor


def apply_multiplier(multiplier, value):
    return value * multiplier.factor
```

```yaml
nodes:
  a:
    _target_: nodes.load_value      # value: 4
  m:
    _target_: nodes.Multiplier      # 执行期才构造
    factor: 3
  out:
    _target_: nodes.apply_multiplier
    _input_:
      multiplier: m
      value: a
```

### 构建期签名校验

执行前，`Workflow.load()` 会用 `inspect.signature` 校验每个节点：

1. `_input_` 的每个形参名必须存在于签名中。
2. 每个静态参数必须被签名接受。
3. 无默认值的参数必须由 `_input_` 或静态参数提供。
4. 签名含 `**kwargs` 时，任意多余参数放行。
5. 签名不可读（如部分 C 扩展）时跳过校验，错误在执行期自然暴露。

校验失败抛出 `ConfigError`，并携带节点名。

### 节点描述（`NodeSpec`）

构建出的 `Node` 把静态参数绑定为 `functools.partial`（`node.fn`）。当需要把节点当作**纯数据**使用——检查、序列化、跨进程传递——`node.to_spec()` 返回一个 `NodeSpec` dataclass，恰好承载重建该节点所需的全部信息：

| 字段 | 含义 |
|---|---|
| `name` | 节点名 |
| `target` | 原始 `_target_` 字符串（永远不是 partial） |
| `static_kwargs` / `inputs` / `requires` / `when` | 与 `Node` 上解析结果一致的数据 |
| `stop_target` / `stop_static_kwargs` | `_stop_` 条件函数路径及其静态参数（未声明时为 `None` / `{}`） |

`NodeSpec` 不含任何活 callable、`functools.partial`、闭包或已绑定实例，因此可安全检查和（在下述边界内）序列化。导出时对映射字段做浅拷贝，修改 spec 不会影响源 `Node`。

`con_dag.spec.resolve_callable(spec)` 用与构建期完全一致的 `instantiate({..., "_target_": target, "_partial_": True})` 形态重建绑定后的 `partial`；`con_dag.spec.resolve_stop(spec)` 对停止条件做同样的事（`stop_target` 为 `None` 时返回 `None`）。二者都不执行节点逻辑，只重新绑定静态参数。

**序列化边界：** `NodeSpec` 可序列化**当且仅当**其静态参数（`static_kwargs` / `stop_static_kwargs`）可序列化。spec 自身是纯数据；静态参数中放入的对象（打开的文件、lambda、框架句柄等）仍由调用方负责。库自身不做任何序列化，执行引擎继续使用构建期的 `Node.fn`。

## API

| API | 说明 |
|---|---|
| `con_dag.run(yaml_path, base_dir=None) -> dict` | `Workflow.load(yaml_path, base_dir=base_dir).run()` 的便捷封装。 |
| `Workflow.load(yaml_path, base_dir=None) -> Workflow` | 解析、实例化并校验，不执行任何节点。 |
| `Workflow.run() -> dict` | 按拓扑序执行，返回全量上下文或 `outputs` 声明的子集。 |
| `Workflow.graph` | 构建完成的 `networkx.MultiDiGraph`；每条边携带 `kind`（`input` / `when` / `require`）。 |
| `Workflow.nodes` | 节点名 → `Node` 的映射。 |
| `Node.to_spec() -> NodeSpec` | 把节点导出为纯数据 `NodeSpec`（不含活 callable）；映射字段浅拷贝。 |
| `NodeSpec` | 描述节点的 dataclass：`name` / `target` / `static_kwargs` / `inputs` / `requires` / `when` / `stop_target` / `stop_static_kwargs`。 |
| `Workflow.topological_order` | 满足依赖约束的节点名序列。 |
| `Workflow.to_mermaid(direction="TD") -> str` | 把校验后的图导出为 mermaid `flowchart` 文本。 |
| `Workflow.export_diagram(path, direction="TD", theme=None, scale=None) -> str` | 导出结构图；`.mmd` 为纯文本，渲染后缀需要 `con_dag[viz]`。返回解析后的绝对路径。 |
| `Workflow.region_plans` | 并行区域的构建期缓存：起点名 → `RegionPlan`（`end_name` / `body_names` / `egress_names` / `region_spec` / `executor`）。 |
| `con_dag.parallel.parallel` / `con_dag.parallel.gather` | 内置区域端点；`gather` 同时以 `con_dag.gather` 导出。`con_dag.parallel` 是模块，因此 splitter 需写 `con_dag.parallel.parallel`。 |
| `con_dag.SKIPPED` | `gather` 输入列表中的缺位哨兵。 |

## 错误模型

| 异常 | 触发场景 |
|---|---|
| `ConfigError` | YAML 加载/解析、`_target_` 解析、实例化、签名校验、非法 `_when_` / `_stop_` / `_require_` 声明、静态参数与 `_input_` 同名冲突。 |
| `GraphError` | `_input_` / `_when_` / `_require_` 引用未知节点、依赖环、`outputs` 引用未知节点。 |
| `NodeExecutionError` | 执行期；携带 `node_name` 与原始异常（`__cause__`）。 |
| `WhenEvaluationError` | `_when_` 引用的输出 `bool(value)` 抛异常；携带 `node_name`、`referenced_node` 与原始异常（`__cause__`）。 |
| `NodeOutputError` | 节点返回的 `_stop_` 不是 `bool`；携带 `node_name` 与非法值。 |
| `StopEvaluationError` | `_stop_` 条件函数抛异常，或返回非 `bool`；携带 `node_name` 与原始异常（`__cause__`）或实际返回值。 |
| `ParallelRegionError` | 并行区域构建失败：配对错误、分支不收敛、外部注入、终点不可达、嵌套、区域重叠，或 `outputs` 引用了起点 / body 节点。 |
| `VizDependencyError` | 请求渲染后缀但未安装可选依赖 `mermaidx`；请安装 `con_dag[viz]`。 |

所有异常均继承自 `ConDagError`。

## 执行语义

- 节点按拓扑序串行执行。
- 未声明 `_when_` 的节点执行一次；声明 `_when_` 的节点仅在条件为真时执行，每个节点至多执行一次。
- 被跳过的节点不调用、不写入上下文，并沿 `_input_` 与 `_require_` 级联跳过；跳过不是失败，不触发 fail-fast。
- `_stop_` 任一来源成立的节点为**已终止**：执行过、payload 保留在上下文，但其 `_input_` / `_require_` 下游级联跳过（无逃生门）；`_when_` 引用不受影响。
- 每个节点结果都归一化为 `(payload, stop)`；`_res_`/`_stop_` 绝不泄漏到上下文、下游参数、`_when_` 或 `run()` 返回值。
- 外层遍历到达并行区域起点时，整个区域被下沉执行：起点执行一次，body 按分区各执行一次（串行 / 线程 / 进程），`gather` 为每个 `_input_` 形参收集一个列表，随后外层串行循环从 `gather` 继续。body 节点与终点绝不会被外层重复执行。
- 区域起点被跳过（`_when_` 为假、硬依赖被阻断或自身 `_stop_` 成立）时，整个区域级联跳过，记一条 `DEBUG`，不写上下文。
- 第一个执行异常会终止整个工作流（fail-fast）。无重试、无恢复、无部分结果。
- `run()` 返回 `{节点名: 结果}` 映射（被跳过的节点不在其中），或 YAML 中声明的 `outputs` 子集。

## 非目标

- 嵌套并行区域、自定义 splitter、跨区域并行（多个区域仍按顺序执行）
- 重试、超时、缓存、断点续跑
- 表达式 DSL、循环（for-each / while）、子工作流、单节点多输出
- CLI 与可视化界面

## 实现原理

```
YAML ──OmegaConf.load──▶ 节点配置 ──hydra.utils.instantiate (+_partial_)──▶ callable
                                                          │
                                                networkx MultiDiGraph + 构图校验
                                                          │
                                                  串行拓扑序执行引擎
```

| 模块 | 职责 |
|---|---|
| `config.py` | YAML 加载、节点解析、`_partial_: true` 注入、签名校验 |
| `graph.py` | DAG 构建、静态校验、拓扑序 |
| `engine.py` | 串行执行循环、`_input_` 注入、`_require_` 门控、条件跳过、生产者侧断路、并行区域下沉、fail-fast |
| `parallel.py` | 区域端点（`parallel` / `gather`）、`RegionSpec` + `body_task`、任务执行器、`SKIPPED` 哨兵 |
| `ops.py` | 内置胶水算子（`con_dag.ops`） |
| `viz.py` | mermaid 文本生成与可选结构图渲染 |
| `errors.py` | 异常类型 |

库刻意不使用 Hydra 的全局 `compose`/`initialize` API，而是采用 `OmegaConf.load` + `hydra.utils.instantiate`，因此可以嵌入到已经使用 Hydra 的应用中而不产生全局状态冲突。

## 项目结构

```
con_dag/
├── src/con_dag/       # 库源码
├── tests/             # pytest 测试
├── examples/          # 可运行示例流水线
├── openspec/          # 变更提案与规格
├── pixi.toml          # 环境与任务
└── pyproject.toml     # 包元数据
```

## 开发

```bash
pixi run test
```

## 构建与发布

项目采用标准 `src` 布局和符合 PEP 517/621 的 `pyproject.toml`（`setuptools` 后端），可构建为常规的
`sdist` + wheel 并发布到 PyPI。

```bash
# 1. 构建 dist/con_dag-<version>.tar.gz 与 dist/con_dag-<version>-py3-none-any.whl
pixi run -e build build

# 2. 校验元数据
pixi run -e build check-dist

# 3. 上传（凭据来自 ~/.pypirc 或 TWINE_USERNAME / TWINE_PASSWORD）
pixi run -e build publish-test   # 先发 TestPyPI
pixi run -e build publish        # 再发 PyPI
```

发布前请同时修改 `pyproject.toml` 与 `pixi.toml` 中的版本号。`build/`、`dist/`、`*.egg-info/` 已被 git 忽略。

## 许可证

尚未声明。
