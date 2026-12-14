# con_dag 示例

在项目根目录执行：

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/pipeline.yaml'))"
```

输出：

```
{'save': 'examples/output.txt'}
```

随后 `examples/output.txt` 的内容为 `HELLO CON_DAG`。

分层用法：

```python
import con_dag

wf = con_dag.Workflow.load("examples/pipeline.yaml")  # 解析 → 实例化 → 构图校验
print(wf.topological_order)                           # ['load', 'transform', 'save']
print(wf.graph)                                       # networkx.MultiDiGraph
print(wf.run())                                       # 执行
```

## 配置约定

- **节点 = callable**：`_target_` 指向可导入的 Python callable（函数，或类——类节点在调用时构造）。
- **保留键**：`_target_`、`_input_`、`_when_`、`_stop_`、`_require_`；其余键全部作为静态参数传给节点。
- **_input_ 命名映射**：`_input_: {形参名: 上游节点名}`，是节点间唯一的数据传递方式。
  例如 `text: load` 表示把 `load` 节点的输出作为 `text` 实参传入。
- **_require_ 仅排序依赖**：`_require_: [上游节点名]` 只建边、不传数据；上游被跳过或断路时当前节点级联跳过。
- **outputs**：YAML 顶层可选的节点名列表。声明后 `run()` 只返回该子集；不声明则返回全部节点结果。
- **插值**：OmegaConf 允许 `${...}` 复用同文件静态配置，但跨节点传值请一律走 `_input_`。

## 节点签名

构建期（`Workflow.load`）会校验：

- `_input_` 的形参名与静态参数名必须在节点签名中（签名含 `**kwargs` 时放行）；
- 无默认值的必填参数必须由 `_input_` 或静态参数提供。

校验失败抛 `ConfigError`，带节点名；执行期节点异常包装为 `NodeExecutionError`（fail-fast，无重试）。

## 条件跳过示例

`conditional.yaml` 演示 `_when_`：`check` 返回 False，`save` 被跳过（不写文件），并触发 `con_dag` logger 的 WARNING。

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/conditional.yaml'))"
# WARNING:con_dag:以下输出节点未执行（可能被跳过）: 'save'
# {}
```

打开 DEBUG 日志可看到跳过原因：

```powershell
pixi run python -c "import logging, con_dag; logging.basicConfig(level=logging.DEBUG); print(con_dag.run('examples/conditional.yaml'))"
# DEBUG:con_dag:节点 'save' 的 _when_ 条件为假（引用节点 'check'），跳过
```

## 生产者侧断路示例

`stop.yaml` 演示 `_stop_`：`transform` 声明条件（`is_short` 限长 100，对当前输入恒成立），
`transform` 照常执行、输出留在上下文，但其 `_input_` 下游 `save` 被级联跳过（不写文件）。
同时 `audit` 经 `_when_` 引用 `transform`（不依赖 `_input_`），照常执行——体现 `_stop_` 只剪 `_input_` / `_require_` 边的正交性。

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/stop.yaml'))"
# WARNING:con_dag:以下输出节点未执行（可能被跳过）: 'save'
# {'audit': False}
```

对比取舍：若希望「输出为空/不符合预期时仍走兜底逻辑」，应在消费者侧用 `_when_`；
`_stop_` 只剪 `_input_` / `_require_` 边，断路下游绝对死、无逃生门。

## 返回值断路示例（`_res_` + `_stop_`）

`stop_from_output.yaml` 演示返回值断路与配置级断路并存：

- `transform` 返回 `{"_res_": 大写文本, "_stop_": true}`（文本长度 ≥ `limit`）：自身 payload 保留，`_input_` 下游 `save` 被跳过；
- `audit` 仅经 `_when_` 引用 `transform`、数据取自 `load`，照常执行——体现断路只剪 `_input_` / `_require_` 边；
- `gate` 声明配置级 `_stop_`，其下游 `report` 被跳过。

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/stop_from_output.yaml'))"
# WARNING:con_dag:以下输出节点未执行（可能被跳过）: 'save', 'report'
# {'audit': False}
```

输出信封规则：`_res_` 是载荷槽（节点值取其值）；`_stop_` 是布尔停止信号（必须 `bool`）。
两者只在顶层识别、不进入上下文/下游参数/`_when_`/`run()` 返回值；非映射输出按原值自动承载。

## 仅排序依赖示例（`_require_`）

`require.yaml` 演示 `_require_`：`bootstrap` 先写就绪标记文件，`load` 声明 `_require_: [bootstrap]`
——它不消费 `bootstrap` 的任何输出，只保证在其成功后才执行；随后 `transform` / `save` 走常规 `_input_` 数据链。

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/require.yaml'))"
# {'save': 'examples/output_require.txt'}
```

`_require_` 是硬依赖：若 `bootstrap` 被 `_when_` 跳过或 `_stop_` 断路，`load` 及其下游会级联跳过。

## 内置算子示例（`con_dag.ops`）

`ops_pipeline.yaml` 只使用内置算子：`load_yaml` 读取 `ops_input.yaml`，`jsonpath` / `jsonpath_all`
查询项目名与用户列表（含过滤器），`concat_lists` 拼接列表，`pack` 组装 dict，`merge_dicts`
合并两份 dict，最后由 `save_json` 落盘：

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/ops_pipeline.yaml'))"
# {'saved': '.../examples/ops_output.json'}
```

生成的 `examples/ops_output.json`：

```json
{
  "project": "demo",
  "names": ["alice", "bob", "carol", "alice", "carol"],
  "source": "examples/ops_input.yaml"
}
```

要点：

- `_input_` 的键顺序决定 `merge_dicts` 的覆盖顺序与 `concat_lists` 的拼接顺序；
- `jsonpath` 要求 0 或 1 个匹配，多匹配请用 `jsonpath_all`；
- 文件路径的相对基准由 `Workflow.load(..., base_dir=...)` / `con_dag.run(..., base_dir=...)` 决定，
  默认是执行时的当前工作目录；
- 算子返回映射时统一使用 `{"_res_": ...}` 信封，非映射结果直出。

## 结构图导出

`export_diagram.py` 把 `pipeline.yaml` 导出为 mermaid 文本；安装 `[viz]` 后同时生成 SVG：

```powershell
pixi run -e viz python -m examples.export_diagram
```

产物 `examples/pipeline.mmd` 与 `examples/pipeline.svg` 已被 `.gitignore` 忽略。

## 并行区域示例

`parallel.yaml` 演示并行区域：`split` 把 `numbers` 切成 3 份连续分区（`num_parts: 3`），
`scale` 在线程池（`ThreadExecutor`，`max_workers: 4`）中按分区并发执行，`merge`（`gather`）
按分区序收集结果并用 `flatten_batches` reducer 拼平：

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/parallel.yaml'))"
# {'merge': [0, 10, 20, 30, 40, 50, 60, 70]}
```

要点：

- `split._target_` 固定为 `con_dag.parallel.parallel`，`end` / `executor` 是区域元数据，不绑进 splitter；
- `scale` 以 `_input_: {part: split}` 隐式拿到当前任务的分区，无需新语法；
- `merge` 的 `_input_: {rows: scale}` 形参名即结果键，缺位为 `con_dag.SKIPPED`（本例无缺位）；
- 区域 body 必须严格闭合：只能读起点与其他 body 节点，否则构建期抛 `ParallelRegionError`；
- 进程模式（`ProcessExecutor`）需 `__main__` 守卫与可 pickle 的分区/静态参数，详见根目录 README。

结构图导出暂不区分并行区域，区域节点按普通节点绘制。
