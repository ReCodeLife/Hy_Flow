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
print(wf.graph)                                       # networkx.DiGraph
print(wf.run())                                       # 执行
```

## 配置约定

- **节点 = callable**：`_target_` 指向可导入的 Python callable（函数，或类——类节点在调用时构造）。
- **保留键**：`_target_` 与 `inputs`；其余键全部作为静态参数传给节点。
- **inputs 命名映射**：`inputs: {形参名: 上游节点名}`，是节点间唯一的数据传递方式。
  例如 `text: load` 表示把 `load` 节点的输出作为 `text` 实参传入。
- **outputs**：YAML 顶层可选的节点名列表。声明后 `run()` 只返回该子集；不声明则返回全部节点结果。
- **插值**：OmegaConf 允许 `${...}` 复用同文件静态配置，但跨节点传值请一律走 `inputs`。

## 节点签名

构建期（`Workflow.load`）会校验：

- `inputs` 的形参名与静态参数名必须在节点签名中（签名含 `**kwargs` 时放行）；
- 无默认值的必填参数必须由 `inputs` 或静态参数提供。

校验失败抛 `ConfigError`，带节点名；执行期节点异常包装为 `NodeExecutionError`（fail-fast，无重试）。

## 条件跳过示例

`conditional.yaml` 演示 `when`：`check` 返回 False，`save` 被跳过（不写文件），并触发 `con_dag` logger 的 WARNING。

```powershell
pixi run python -c "import con_dag; print(con_dag.run('examples/conditional.yaml'))"
# WARNING:con_dag:以下输出节点未执行（可能被跳过）: 'save'
# {}
```

打开 DEBUG 日志可看到跳过原因：

```powershell
pixi run python -c "import logging, con_dag; logging.basicConfig(level=logging.DEBUG); print(con_dag.run('examples/conditional.yaml'))"
# DEBUG:con_dag:节点 'save' 的 when 条件为假（引用节点 'check'），跳过
```
