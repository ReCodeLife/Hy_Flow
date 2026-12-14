# con_dag

English | [简体中文](README.zh-CN.md)

A lightweight **in-process** workflow engine driven by plain YAML. Define nodes as ordinary Python callables, wire them with named dependencies, and run the DAG with a single call — no distributed scheduler, no serialization layer, no framework-managed artifacts.

```python
import con_dag

result = con_dag.run("workflow.yaml")
```

## Why con_dag

Most workflow orchestrators (Prefect, Dagster, Airflow, ...) are built for distributed, persistent, retry-heavy pipelines. That design carries weight: artifacts must pass through the framework's own storage/serialization, execution is often out-of-process, and the YAML surface leaks framework concepts.

`con_dag` targets the opposite end of the spectrum:

- **In-process objects, direct transfer** — node outputs are passed to downstream nodes as plain Python objects. Nothing is serialized.
- **Plain YAML + your own Python operators** — the workflow file only contains node names, `_target_` pointers, static parameters and dependencies.
- **Hydra for construction, networkx for graph logic, and a tiny execution engine** — each part does one job.

## Features

- **One entry point**: `con_dag.run("workflow.yaml")` parses, builds, validates and executes.
- **Layered API**: `Workflow.load(path)` builds and exposes `.graph`, `.nodes` and `.topological_order`; `Workflow.run()` executes.
- **Automatic `_partial_` injection**: users never write Hydra-internal keys; static parameters are bound to the callable at build time and never executed early.
- **Named dependency mapping**: `_input_: {param: upstream_node}` — explicit and stable against signature reordering.
- **Ordering-only dependencies with `_require_`**: `_require_: [prep]` orders execution without passing data; it is a hard dependency, so skip/terminate cascades to the current node.
- **Build-time validation**: `_target_` presence, parameter-name typos, unsupported parameters, missing required arguments, unknown `_input_` / `_when_` / `_require_` references, name conflicts, cycles and unknown `outputs` are all reported before any node runs.
- **Deterministic execution**: serial topological order, each node executed at most once.
- **Fail-fast**: the first node exception aborts the run (no retries, no partial results), wrapped with the failing node name.
- **Conditional nodes with `_when_`**: a node can reference an upstream node and is skipped when that output is falsy; skips cascade to downstream `_input_` and `_require_` dependencies.
- **Producer-side termination, two sources**: a node can return `_stop_: true` in its output envelope, or declare a `_stop_` condition function in YAML; either one terminates its `_input_` / `_require_` downstream while `_when_` references stay independent.
- **Output envelope (`_res_` / `_stop_`)**: return `{"_res_": value, "_stop_": true}` to carry a scalar payload alongside a stop signal. Non-mapping outputs keep working unchanged.
- **Parallel regions**: two built-in nodes (`con_dag.parallel.parallel` / `con_dag.parallel.gather`) turn a strictly closed sub-DAG into per-shard work executed serially, with threads or with processes; results are collected in partition order with `SKIPPED` placeholders.
- **Optional `outputs` declaration**: the YAML file can declare which node results are exposed by `run()`.
- **Built-in glue operators**: `con_dag.ops` covers YAML/JSON/text IO, JSONPath queries, dict/list assembly, `argv` parsing, file output and debug echo.

## Requirements

- Python 3.12
- [pixi](https://pixi.sh) (recommended environment manager for this repo)
- Runtime dependencies: `hydra-core >=1.3.8,<2`, `jsonpath-ng >=1.6,<2`, `networkx >=3.7,<4`

## Installation

From PyPI (standard wheel):

```bash
pip install con_dag
```

For development, using pixi (installs the package in editable mode together with its dependencies):

```bash
pixi install
```

Or with pip:

```bash
pip install -e ".[dev]"
```

## Quick start

Create `nodes.py`:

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

Create `workflow.yaml`:

```yaml
nodes:
  load:
    _target_: nodes.load_text
    path: input.txt
  transform:
    _target_: nodes.uppercase
    _input_:
      text: load          # pass the output of `load` as the `text` argument
  save:
    _target_: nodes.save_text
    _input_:
      text: transform
    path: output.txt      # static parameter

outputs: [save]           # only expose `save` in the return value
```

Run it:

```python
import con_dag

result = con_dag.run("workflow.yaml")
print(result)  # {'save': 'output.txt'}
```

Layered usage:

```python
import con_dag

wf = con_dag.Workflow.load("workflow.yaml")  # parse → instantiate → build → validate
print(wf.topological_order)                  # ['load', 'transform', 'save']
print(wf.graph)                              # networkx.MultiDiGraph
print(wf.run())
```

See [examples/](examples/) for a runnable pipeline.

## Diagram export

`Workflow.to_mermaid()` renders the validated graph as deterministic mermaid `flowchart` text — no extra dependency, safe to commit, diff and paste into a PR:

```python
import con_dag

wf = con_dag.Workflow.load("workflow.yaml")
print(wf.to_mermaid())                  # mermaid text
print(wf.to_mermaid(direction="LR"))    # horizontal layout, easier to read for large graphs
```

Node labels show the node name plus a short form of `_target_`: the last dotted segment by default; when several nodes share that segment, the whole conflicting group is upgraded to the last two segments, and to the full path if it still collides. Nodes that declare `_stop_` in YAML carry a ` [stop]` marker — the marker reflects the configuration only, a runtime `_stop_: true` returned by a node cannot be known from static text. Nodes listed in `outputs` get a thicker outline.

Edges carry **no text**; the edge type is conveyed by color only:

| Edge kind | Declared by | Color |
|---|---|---|
| `input` | `_input_` | `#3b82f6` (blue) |
| `when` | `_when_` | `#f59e0b` (orange) |
| `require` | `_require_` | `#94a3b8` (grey) |

`Workflow.export_diagram(path)` writes the text and picks the backend from the suffix:

| Suffix | Behavior |
|---|---|
| `.mmd` / `.mermaid` | Plain UTF-8 text, no extra dependency. |
| `.svg` / `.png` / `.jpg` / `.jpeg` / `.pdf` | Rendered through the optional `mermaidx` dependency. |

```bash
pip install "con_dag[viz]"   # optional renderer
```

```python
wf.export_diagram("dag.mmd")                 # text only
wf.export_diagram("dag.svg", theme="dark")   # rendered, needs con_dag[viz]
wf.export_diagram("dag.png", scale=2.0)      # raster scale: .png / .jpg / .jpeg only
```

Unknown or missing suffixes raise `ConfigError`; without `mermaidx`, rendered suffixes raise `VizDependencyError` while `.mmd` keeps working. The return value is the resolved absolute path string, and parent directories are never created implicitly. The module functions `con_dag.viz.to_mermaid(wf)` and `con_dag.viz.render_diagram(source, path)` expose the same two steps.

## Parallel regions

A **parallel region** runs one sub-DAG over several data shards, using threads or processes. Two built-in nodes declare the region; no new YAML syntax is needed:

```yaml
nodes:
  docs:
    _target_: mylib.load_docs
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: docs                  # must be a plain Python list
    end: merge                    # paired gather node
    executor:
      _target_: con_dag.parallel.ThreadExecutor
      max_workers: 4
    num_parts: 4                  # or n_per_part: 256
  infer:
    _target_: mylib.infer
    _input_:
      part: start                 # implicit scatter: this task's shard
  merge:
    _target_: con_dag.parallel.gather
    _input_:
      rows: infer                 # implicit gather: list ordered by partition
outputs: [merge]
```

Rules:

- `start._target_` MUST be `con_dag.parallel.parallel`. The splitter is fixed (not pluggable) and only slices a `list` into contiguous blocks: `num_parts=N` yields at most N near-equal blocks, `n_per_part=K` puts K items per block; exactly one of the two is required. An empty list yields zero partitions.
- `end` and `executor` are **region metadata**: they are stripped at build time and never bound into the splitter. `executor` is required and points to `SerialExecutor`, `ThreadExecutor(max_workers=...)` or `ProcessExecutor(max_workers=...)`.
- The region body is every node strictly between `start` and `end`. It must be **strictly closed**: body nodes may only read `start` and other body nodes. Any divergent branch (reachable from `start` but not leading to `end`) or external injection (leading to `end` but not reachable from `start`), including external `_when_` / `_require_` references, fails at build time with `ParallelRegionError`. The end node must be reachable from the start, and `gather` may not read `start` directly.
- Nesting is not supported, one `gather` can be claimed by a single `start`, and two regions may not overlap.
- `outputs` may reference the `gather` node or nodes outside the region — never the start or a body node.
- Each task `deepcopy`s its own partition at the region boundary, then rebuilds every body callable inside the task. Static parameters are shared, not copied; data passing inside the body keeps the usual same-reference semantics.
- `gather` receives, per `_input_` parameter, a list whose length equals the number of partitions, ordered by **partition index** (not completion order) and keyed by the **parameter name**. A partition that produced no value contributes the `con_dag.SKIPPED` sentinel (pickle round-trips preserve the singleton). Optionally set `reducer: pkg.reducer` (string) or a `_target_` mapping: it is called with `{parameter_name: list}` and its return value becomes the node payload.
- A task-local `_stop_` only cascades inside that task: it does not fail the region and does not cancel sibling tasks. Its egress shows up as `SKIPPED`.
- Failures are fail-fast and wrapped in `NodeExecutionError` carrying the failing node and the partition index. `ThreadExecutor` stops dispatching new tasks, lets in-flight threads finish and raises the smallest failing partition index; `ProcessExecutor` stops dispatching and terminates in-flight processes.

Executor choice: threads share one interpreter, so `ThreadExecutor` only helps IO-bound work (GIL); use `ProcessExecutor` for CPU-bound work. With the `spawn` start method (Windows/macOS default) the workflow must run under an `if __name__ == "__main__":` guard, every `_target_` must be importable (functions defined in `__main__` are not), and partitions plus static parameters must be picklable. A serialization failure is reported explicitly with the partition index; it never silently degrades to serial execution.

Parallel regions are **not** visualized by `Workflow.to_mermaid()` / `export_diagram()` yet: the diagram shows the region's nodes and edges like any other nodes, with no region grouping.

## YAML reference

### Top level

| Key | Required | Description |
|---|---|---|
| `nodes` | yes | Mapping of node name → node configuration (must be non-empty). |
| `outputs` | no | List of node names. If omitted, `run()` returns results for all nodes; if present, only the listed subset is returned. |

### Node configuration

| Key | Required | Description |
|---|---|---|
| `_target_` | yes | Dotted path to an importable Python callable (function, or class). |
| `_input_` | no | Mapping `parameter name → upstream node name`. The upstream result is injected as a keyword argument. |
| `_require_` | no | Ordering-only dependency: a node name string or a list of node names. Adds graph edges without injecting data. It is a hard dependency — if a referenced node is skipped or terminated, this node is skipped too. See [Ordering-only dependencies](#ordering-only-dependencies-_require_). |
| `_when_` | no | Upstream node name used as a runtime condition. The node runs only when that output is truthy; see [Conditional skip](#conditional-skip-_when_). |
| `_stop_` | no | Producer-side termination condition: a callable path (string) or a mapping with `_target_` and static parameters. Called with the node's normalized payload; it MUST return `bool`; `true` terminates downstream `_input_` / `_require_` paths. A `_stop_: true` in the node's return value is an equivalent, higher-priority source. See [Producer-side termination](#producer-side-termination-_stop_). |
| *other keys* | no | Every other key is a static parameter, bound to the callable at build time. |

```yaml
nodes:
  node_name:
    _target_: pkg.module.function
    _input_:
      parameter_name: upstream_node_name
    static_parameter: value
```

### Dependency semantics

- An `_input_` entry `parameter: upstream` creates an edge `upstream → current node` with `kind="input"`.
- A `_when_: upstream` reference creates an edge `upstream → current node` with `kind="when"`.
- A `_require_: upstream` dependency creates an edge `upstream → current node` with `kind="require"`.
- The graph is a `networkx.MultiDiGraph`. Edges from different sources are **parallel** (never merged); within one source (`kind`), the same upstream appears at most once — multiple `_input_` parameters pointing to the same upstream merge into a single `input` edge.
- A `_stop_` declaration creates **no** graph edge; it is a producer-side control-flow declaration, not a dependency.
- `_input_` is the **only** mechanism for passing data between nodes at runtime. `_require_` only orders execution and passes nothing.
- OmegaConf interpolations (`${...}`) work for reusing static configuration within the same file, but runtime values must flow through `_input_`.

### Ordering-only dependencies (`_require_`)

Some steps must happen before others without consuming their output — creating a directory, initializing a table, downloading assets. Declare them with `_require_` instead of faking an `_input_` parameter:

```yaml
nodes:
  init_db:
    _target_: nodes.init_db
  train:
    _target_: nodes.train
    _require_: [init_db]   # order only: no data is injected
```

- The value is either a node name string or a list of node names; duplicates are removed with order preserved, and an empty list means no dependency.
- Each entry adds a graph edge with `kind="require"`, participating in topological ordering and cycle detection.
- **Hard dependency**: if any referenced node is skipped (its `_when_` is falsy or it was cascaded) or terminated (`_stop_`), the current node is cascaded-skipped — no callable invocation and no exception. This mirrors `_input_` semantics.
- No data flows: upstream outputs are never injected into the current node, and `_require_` takes no part in signature validation.
- Orthogonal to `_when_`: it only inspects the referenced nodes' execution state; it does not change `_when_` evaluation, and `_when_` edges are not gated by `_require_`.
- Self reference raises `ConfigError` at parse time; an unknown reference raises `GraphError` at build time.

### Conditional skip (`_when_`)

Any node may declare `_when_: upstream_node`. When execution reaches the node, the referenced node's output is evaluated with `bool(value)`:

| Referenced node state | Result |
|---|---|
| Executed, output truthy | current node executes |
| Executed, output falsy | current node is skipped |
| Skipped (no output) | treated as falsy → current node is skipped |

A skipped node is never called and never enters the result context. Every node that lists it in `_input_` or `_require_` is skipped as well (cascade). Skipping is a legal path, not a failure: it does not raise `NodeExecutionError` and does not break fail-fast.

```yaml
nodes:
  check:
    _target_: nodes.is_ready
  train:
    _target_: nodes.train
    _when_: check          # run only when `check` returns a truthy value
  report:
    _target_: nodes.report
    _input_:
      value: train       # skipped automatically when `train` is skipped
```

Notes:

- Conditions live in Python: write a callable returning a truthy/falsy value. The library provides no expression DSL.
- The exact semantics is `bool(value)` on the referenced node's **normalized payload**. `_res_` and `_stop_` are never visible to `_when_`, and a stopped/terminated node still just exposes its payload. Return an explicit `bool` when `None` / `0` / `""` would be ambiguous. If `bool(value)` raises (for example a numpy array), `WhenEvaluationError` is raised and the run aborts.
- A `_when_` reference takes part in cycle detection and must point to a defined node; both are validated at build time.
- Logging: the library only emits on the logger named `con_dag` and never configures handlers or levels. Each skipped node emits a `DEBUG` line; when declared `outputs` reference skipped nodes, a single `WARNING` lists them and `run()` still returns the remaining keys.

### Output envelope (`_res_` / `_stop_`)

A node may return a plain value (string, number, DataFrame, ...). It may also return a **mapping envelope** at the top level:

```python
def fetch():
    if rows == 0:
        return {"_res_": None, "_stop_": True}
    return {"_res_": rows, "_stop_": False}
```

| Key | Meaning |
|---|---|
| `_res_` | payload slot: the node's value becomes this entry |
| `_stop_` | stop signal: MUST be `bool`; `true` terminates downstream `_input_` / `_require_` paths |

Rules:

- `_res_` present → payload is `raw["_res_"]`. Any other key besides `_res_`/`_stop_` is ignored, with a single `WARNING` on the `con_dag` logger listing the node name and the ignored keys.
- `_res_` absent → the mapping itself is the payload after removing `_stop_`. Returning only `{"_stop_": True}` therefore yields an empty payload `{}`; use `_res_` when you need to keep a value.
- Non-mapping output → payload is the value itself and stop is `false` (internally equivalent to an implicit `_res_` carrier).
- The envelope is recognized **only at the top level**; nested mappings are never scanned.
- The library never mutates the object your node returns; payloads are built by copying.
- `_res_` and `_stop_` are reserved framework keys: the engine normalizes every result to `(payload, stop)` and stores only the payload. They never enter the context, are never injected into downstream parameters, never take part in `_when_`, and never appear in `run()` results.

### Producer-side termination (`_stop_`)

`_when_` is consumer-side gating: a downstream node asks whether an upstream output lets it run. `_stop_` is the dual, producer-side declaration: a node announces that its own output marks the end of this path.

There are **two sources**, OR-combined:

1. **Return-value signal** — the node returns a mapping whose top level contains `_stop_`.
2. **Configuration condition function** — the node declares `_stop_` in YAML.

```yaml
nodes:
  fetch:
    _target_: nodes.fetch
    _stop_: nodes.is_empty        # string form: no static parameters
  fetch_below:
    _target_: nodes.fetch
    _stop_:                      # mapping form: bind static parameters
      _target_: nodes.below
      threshold: 3
```

```python
# return-value source: the node decides based on its full internal state
def fetch():
    if rows == 0:
        return {"_res_": None, "_stop_": True}
    return {"_res_": rows, "_stop_": False}
```

Evaluation order: the return-value signal is read first. If it is `true`, the node is terminated and the configuration condition function is **not called**. Otherwise (false or absent) the configuration function runs, if declared.

| Condition result | Behavior |
|---|---|
| `True` (from either source) | the node is **terminated**: it did run and its payload stays in the context; every downstream node connected through `_input_` or `_require_` is skipped (cascading), with no escape hatch |
| `False` / absent (from both sources) | the node behaves exactly as if `_stop_` were not declared |

- **Strict boolean**: both sources MUST return a real `bool`. A non-bool return-value `_stop_` raises `NodeOutputError`; a non-bool configuration result raises `StopEvaluationError`. `numpy.bool_` is not `bool` — convert with `bool(...)` on your side.
- The configuration condition receives **the node's normalized payload as its single positional argument** (not the raw envelope), evaluated after the node succeeds.
- Contract: `def condition(payload) -> bool`. Extra parameters may be bound as static parameters in the mapping form; they are partial-bound at build time and never executed during `Workflow.load()`.
- `_stop_` is a reserved key: it never enters static parameters and is never passed to the node callable.
- `_stop_` produces no graph edges and takes no part in cycle detection or reference validation.
- `_when_` edges are orthogonal and see only plain payload data: a terminated node still has its payload in the context, so any node referencing it through `_when_` evaluates `bool(payload)` normally — neither the stop signal nor the configuration condition takes part.
- Logging: a termination emits exactly one `DEBUG` line on the `con_dag` logger with the node name and the trigger source; no such line is emitted when nothing stops.
- Selection guidance: use the configuration function for pure, framework-agnostic predicates (`def is_empty(payload) -> bool`); return `_stop_` from the node when the decision needs state computed inside the node.
- Trade-off: termination intentionally has **no escape hatch**. If you need fallback handling for an empty/falsy output, express it on the consumer side with `_when_` instead of declaring `_stop_`.

## Built-in operators (`con_dag.ops`)

`con_dag.ops` ships glue operators that can be referenced directly from YAML with `_target_: con_dag.ops.<name>`:

| Operator | Purpose | Returns |
|---|---|---|
| `load_yaml(path, resolve=False, base_dir=None)` | Load YAML via OmegaConf. `resolve=False` keeps `${...}` as literals; `resolve=True` resolves interpolations. | envelope (mapping → `{"_res_": ...}`) |
| `load_json(path, encoding="utf-8", base_dir=None)` | Load JSON with the standard library. | envelope |
| `load_text(path, encoding="utf-8", base_dir=None)` | Load a text file. | bare string |
| `jsonpath(data, expr, default=<unset>)` | JSONPath single-value query (0 or 1 match). | matched value (mapping wrapped in envelope) |
| `jsonpath_all(data, expr)` | JSONPath multi-value query. | list of all matches |
| `pack(**kwargs)` | Build a dict from named inputs. | `{"_res_": {...}}` |
| `merge_dicts(**dicts)` | Shallow-merge mappings in `_input_` key order; later keys win. | `{"_res_": {...}}` |
| `concat_lists(**lists)` | Concatenate sequences in `_input_` key order. | new list |
| `cli_args(argv=None, typed=False, prefix=None)` | Parse `--` long options. | `{"_res_": {...}}` |
| `save_yaml(data, path, base_dir=None)` | Write YAML as UTF-8. | resolved absolute path string |
| `save_json(data, path, indent=2, base_dir=None)` | Write JSON with `ensure_ascii=False`. | resolved absolute path string |
| `save_text(text, path, encoding="utf-8", base_dir=None)` | Write text as UTF-8. | resolved absolute path string |
| `echo(value, label=None)` | Pass the value through and log one INFO line. | `value` |

### Envelope rule

Operators return `{"_res_": data}` whenever the data is a mapping; non-mapping results are returned as-is. The engine treats a bare mapping as the payload and strips `_stop_`, so a data dict that legitimately contains `_res_` / `_stop_` would otherwise be misinterpreted. Use `pack` / `merge_dicts` when you need a dict payload, and `jsonpath` on a selected mapping is wrapped for the same reason.

### `base_dir` and relative paths

`Workflow.load(path, base_dir=None)` and `con_dag.run(path, base_dir=None)` accept an optional base directory (`Path.cwd()` when omitted). It is captured at build time and injected **only** into nodes whose signature explicitly declares a `base_dir` parameter; `**kwargs` nodes such as `pack` are never injected. File operators resolve relative paths against `base_dir`, while absolute paths are only normalized with `resolve()`. `save_*` always returns the resolved absolute path string. `base_dir` is API-only: a top-level YAML `base_dir` field is ignored.

### `cli_args` boundaries

Only `--` long options are parsed (`--key=value`, `--key value`, bare `--flag` → `True`); positional arguments are ignored. With the default `typed=False`, every value stays a string — leading zeros and version numbers are preserved. Set `typed=True` to attempt JSON parsing (`1` → `int`, `true` → `bool`, `null` → `None`); parse failures keep the original string. `prefix` keeps only matching keys and strips the prefix. When the library is embedded in pytest/Jupyter or called by another program, `sys.argv` is not your command line; pass `argv=[...]` explicitly.

### JSONPath syntax

`jsonpath` / `jsonpath_all` accept full `jsonpath-ng` syntax, including dot and bracket access (`$['train.loss']`), `[*]`, recursive descent `..`, and filters such as `$.items[?(@.price > 10)].id`. Expressions are parsed at runtime. `jsonpath` raises `KeyError` on zero matches (unless `default` is provided) and `ValueError` on multiple matches (with a hint to use `jsonpath_all`); `jsonpath_all` always returns a list and `[]` when nothing matches.

## Node contract

A node is any callable:

- **Function node** — `_target_` points to a function. Static parameters and `_input_` values are merged into one keyword-argument call.
- **Class node** — `_target_` points to a class. Calling the node constructs an instance: static parameters and `_input_` values are both passed to `__init__`. Construction is deferred to execution time, so no object is created during `Workflow.load()`.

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
    _target_: nodes.Multiplier      # constructed at execution time
    factor: 3
  out:
    _target_: nodes.apply_multiplier
    _input_:
      multiplier: m
      value: a
```

### Build-time signature validation

Before execution, `Workflow.load()` validates each node with `inspect.signature`:

1. Every `_input_` parameter name must exist in the signature.
2. Every static parameter must be accepted by the signature.
3. Every parameter without a default must be provided by `_input_` or a static parameter.
4. A `**kwargs` signature accepts arbitrary extra parameters.
5. If the signature is not readable (e.g. some C extensions), validation is skipped and errors surface at call time.

Validation failures raise `ConfigError` with the node name.

### Node specs (`NodeSpec`)

Each built `Node` binds its static parameters into a `functools.partial` (`node.fn`). When the node is needed as **plain data** — inspection, serialization, cross-process hand-off — `node.to_spec()` returns a `NodeSpec` dataclass holding exactly what is required to rebuild it:

| Field | Meaning |
|---|---|
| `name` | node name |
| `target` | the original `_target_` string (never a partial) |
| `static_kwargs` / `inputs` / `requires` / `when` | the same parsed data as on `Node` |
| `stop_target` / `stop_static_kwargs` | the `_stop_` condition path and its static parameters (`None` / `{}` when absent) |

A `NodeSpec` contains no live callable, `functools.partial`, closure or bound instance, so it is safe to inspect and (within the boundary below) serialize. Mapping fields are shallow-copied on export, so mutating the spec never affects the source `Node`.

`con_dag.spec.resolve_callable(spec)` rebuilds the bound `partial` with the same `instantiate({..., "_target_": target, "_partial_": True})` form used at build time; `con_dag.spec.resolve_stop(spec)` does the same for the stop condition (`None` when `stop_target` is `None`). Neither executes node logic — they only rebind static parameters.

**Serialization boundary:** a `NodeSpec` is serializable **if and only if** its static parameters (`static_kwargs` / `stop_static_kwargs`) are serializable. The spec itself is plain data; objects placed inside static parameters (open files, lambdas, framework handles, ...) remain the caller's responsibility. The library performs no serialization itself, and the execution engine keeps using the build-time `Node.fn`.

## API

| API | Description |
|---|---|
| `con_dag.run(yaml_path, base_dir=None) -> dict` | Convenience wrapper for `Workflow.load(yaml_path, base_dir=base_dir).run()`. |
| `Workflow.load(yaml_path, base_dir=None) -> Workflow` | Parse, instantiate and validate; no node is executed. |
| `Workflow.run() -> dict` | Execute in topological order; return the full context or the declared `outputs` subset. |
| `Workflow.graph` | Built `networkx.MultiDiGraph`; every edge carries a `kind` (`input` / `when` / `require`). |
| `Workflow.nodes` | Mapping of node name → `Node`. |
| `Node.to_spec() -> NodeSpec` | Export the node as a plain-data `NodeSpec` (no live callable); mapping fields are shallow-copied. |
| `NodeSpec` | Dataclass describing a node: `name` / `target` / `static_kwargs` / `inputs` / `requires` / `when` / `stop_target` / `stop_static_kwargs`. |
| `Workflow.topological_order` | Node names in dependency order. |
| `Workflow.to_mermaid(direction="TD") -> str` | Export the validated graph as mermaid `flowchart` text. |
| `Workflow.export_diagram(path, direction="TD", theme=None, scale=None) -> str` | Write the diagram; `.mmd` is plain text, rendered suffixes need `con_dag[viz]`. Returns the resolved absolute path. |
| `Workflow.region_plans` | Build-time cache of parallel regions: region start name → `RegionPlan` (`end_name`, `body_names`, `egress_names`, `region_spec`, `executor`). |
| `con_dag.parallel.parallel` / `con_dag.parallel.gather` | Built-in region endpoints; also exported as `con_dag.gather`. `con_dag.parallel` is the module, so the splitter is referenced as `con_dag.parallel.parallel`. |
| `con_dag.SKIPPED` | Missing-egress sentinel used in `gather` input lists. |

## Error model

| Exception | Raised when |
|---|---|
| `ConfigError` | YAML loading/parsing, `_target_` resolution, instantiation, signature validation, invalid `_when_` / `_stop_` / `_require_` declarations, static/`_input_` name conflicts. |
| `GraphError` | Unknown `_input_` / `_when_` / `_require_` references, dependency cycles, unknown `outputs`. |
| `NodeExecutionError` | During execution; carries `node_name` and the original exception (`__cause__`). |
| `WhenEvaluationError` | `bool(value)` on a `_when_` reference raises; carries `node_name`, `referenced_node` and the original exception (`__cause__`). |
| `NodeOutputError` | A node returned `_stop_` that is not a `bool`; carries `node_name` and the offending value. |
| `StopEvaluationError` | The `_stop_` condition function raises, or returns a non-`bool`; carries `node_name` and the original exception (`__cause__`) or the offending result. |
| `ParallelRegionError` | Parallel-region build failures: pairing, non-convergent branches, external injection, unreachable end, nesting, overlap, or `outputs` referencing the start / body nodes. |
| `VizDependencyError` | A rendered diagram suffix was requested without the optional `mermaidx` dependency; install `con_dag[viz]`. |

All exceptions inherit from `ConDagError`.

## Execution semantics

- Nodes run serially in topological order.
- A node without `_when_` runs once; a node with `_when_` runs only when its condition holds. Each node runs at most once.
- Skipped nodes are not called and not added to the context; skips cascade to downstream `_input_` and `_require_` dependencies. Skipping is not a failure.
- A node terminated by either `_stop_` source is **terminated**: it has executed and its payload remains in the context, but its `_input_` / `_require_` downstream is skipped (cascading, no escape hatch). `_when_` references are unaffected.
- Every node result is normalized to `(payload, stop)`; `_res_`/`_stop_` never leak into the context, downstream parameters, `_when_`, or `run()` results.
- A parallel region is sunk as a whole when the outer loop reaches its `start`: the start runs once, the body is executed once per partition (serially, with threads or with processes), `gather` collects one list per `_input_` parameter and then the outer serial loop continues from `gather`. Body nodes and the end node are never executed a second time by the outer loop.
- If a region start is skipped (`_when_` falsy, hard dependency blocked or its own `_stop_` fired), the whole region cascades to skip, a single `DEBUG` line is logged, and nothing is written to the context.
- The first execution exception terminates the whole workflow (fail-fast). No retries, no recovery, no partial results.
- `run()` returns a `{node_name: result}` mapping (skipped nodes absent) — or the `outputs` subset declared in YAML.

## Non-goals

- Nested parallel regions, custom splitters, and parallelism across regions (regions still run one at a time)
- Retries, timeouts, caching, resumable runs
- Expression DSL, loops (for-each / while), sub-workflows, multiple outputs per node
- CLI and UI

## How it works

```
YAML ──OmegaConf.load──▶ node configs ──hydra.utils.instantiate (+_partial_)──▶ callables
                                                          │
                                             networkx MultiDiGraph + validation
                                                          │
                                          serial topological execution engine
```

| Module | Responsibility |
|---|---|
| `config.py` | YAML loading, node parsing, `_partial_: true` injection, signature validation |
| `graph.py` | DAG construction, static validation, topological order |
| `engine.py` | Serial execution loop, `_input_` injection, `_require_` gating, conditional skip, producer-side termination, parallel-region sinking, fail-fast |
| `parallel.py` | Region endpoints (`parallel` / `gather`), `RegionSpec` + `body_task`, task executors, `SKIPPED` sentinel |
| `ops.py` | Built-in glue operators (`con_dag.ops`) |
| `viz.py` | Mermaid text generation and optional diagram rendering |
| `errors.py` | Exception types |

The library deliberately avoids Hydra's global `compose`/`initialize` APIs: it uses `OmegaConf.load` and `hydra.utils.instantiate`, so it can be embedded in an application that already uses Hydra.

## Project layout

```
con_dag/
├── src/con_dag/       # library
├── tests/             # pytest suite
├── examples/          # runnable example pipeline
├── openspec/          # change proposals and specs
├── pixi.toml          # environment and tasks
└── pyproject.toml     # package metadata
```

## Development

```bash
pixi run test
```

## Building and publishing

The package uses a standard `src` layout with a PEP 517/621 `pyproject.toml` (`setuptools` backend), so it builds
into a regular `sdist` + wheel and can be uploaded to PyPI.

```bash
# 1. build dist/con_dag-<version>.tar.gz and dist/con_dag-<version>-py3-none-any.whl
pixi run -e build build

# 2. validate the metadata
pixi run -e build check-dist

# 3. upload (credentials from ~/.pypirc or TWINE_USERNAME / TWINE_PASSWORD)
pixi run -e build publish-test   # TestPyPI first
pixi run -e build publish        # PyPI
```

Bump the version in both `pyproject.toml` and `pixi.toml` before publishing. `build/`, `dist/` and `*.egg-info/`
are git-ignored.

## License

Not declared yet.
