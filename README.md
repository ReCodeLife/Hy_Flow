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
- **Named dependency mapping**: `inputs: {param: upstream_node}` — explicit and stable against signature reordering.
- **Build-time validation**: `_target_` presence, parameter-name typos, unsupported parameters, missing required arguments, unknown `inputs` / `_when_` references, name conflicts, cycles and unknown `outputs` are all reported before any node runs.
- **Deterministic execution**: serial topological order, each node executed at most once.
- **Fail-fast**: the first node exception aborts the run (no retries, no partial results), wrapped with the failing node name.
- **Conditional nodes with `_when_`**: a node can reference an upstream node and is skipped when that output is falsy; skips cascade to downstream `inputs` dependencies.
- **Producer-side termination with `_stop_`**: a node can declare that its own output ends the path; downstream `inputs` dependencies are skipped, while `_when_` references stay independent.
- **Optional `outputs` declaration**: the YAML file can declare which node results are exposed by `run()`.

## Requirements

- Python 3.12
- [pixi](https://pixi.sh) (recommended environment manager for this repo)
- Runtime dependencies: `hydra-core >=1.3.8,<2`, `networkx >=3.7,<4`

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
    inputs:
      text: load          # pass the output of `load` as the `text` argument
  save:
    _target_: nodes.save_text
    inputs:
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
print(wf.graph)                              # networkx.DiGraph
print(wf.run())
```

See [examples/](examples/) for a runnable pipeline.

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
| `inputs` | no | Mapping `parameter name → upstream node name`. The upstream result is injected as a keyword argument. |
| `_when_` | no | Upstream node name used as a runtime condition. The node runs only when that output is truthy; see [Conditional skip](#conditional-skip-_when_). |
| `_stop_` | no | Producer-side termination condition: a callable path (string) or a mapping with `_target_` and static parameters. Called with the node's own output; a truthy result terminates downstream `inputs` paths. See [Producer-side termination](#producer-side-termination-_stop_). |
| *other keys* | no | Every other key is a static parameter, bound to the callable at build time. |

```yaml
nodes:
  node_name:
    _target_: pkg.module.function
    inputs:
      parameter_name: upstream_node_name
    static_parameter: value
```

### Dependency semantics

- An entry `parameter: upstream` creates a directed edge `upstream → current node`.
- A `_when_: upstream` reference also creates an edge `upstream → current node` (deduplicated when the same node is already referenced through `inputs`).
- A `_stop_` declaration creates **no** graph edge; it is a producer-side control-flow declaration, not a dependency.
- `inputs` is the **only** mechanism for passing data between nodes at runtime.
- OmegaConf interpolations (`${...}`) work for reusing static configuration within the same file, but runtime values must flow through `inputs`.

### Conditional skip (`_when_`)

Any node may declare `_when_: upstream_node`. When execution reaches the node, the referenced node's output is evaluated with `bool(value)`:

| Referenced node state | Result |
|---|---|
| Executed, output truthy | current node executes |
| Executed, output falsy | current node is skipped |
| Skipped (no output) | treated as falsy → current node is skipped |

A skipped node is never called and never enters the result context. Every node that lists it in `inputs` is skipped as well (cascade). Skipping is a legal path, not a failure: it does not raise `NodeExecutionError` and does not break fail-fast.

```yaml
nodes:
  check:
    _target_: nodes.is_ready
  train:
    _target_: nodes.train
    _when_: check          # run only when `check` returns a truthy value
  report:
    _target_: nodes.report
    inputs:
      value: train       # skipped automatically when `train` is skipped
```

Notes:

- Conditions live in Python: write a callable returning a truthy/falsy value. The library provides no expression DSL.
- The exact semantics is `bool(value)`. Return an explicit `bool` when `None` / `0` / `""` would be ambiguous. If `bool(value)` raises (for example a numpy array), `WhenEvaluationError` is raised and the run aborts.
- A `_when_` reference takes part in cycle detection and must point to a defined node; both are validated at build time.
- Logging: the library only emits on the logger named `con_dag` and never configures handlers or levels. Each skipped node emits a `DEBUG` line; when declared `outputs` reference skipped nodes, a single `WARNING` lists them and `run()` still returns the remaining keys.

### Producer-side termination (`_stop_`)

`_when_` is consumer-side gating: a downstream node asks whether an upstream output lets it run. `_stop_` is the dual, producer-side declaration: a node announces that its own output marks the end of this path.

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

| Condition result | Behavior |
|---|---|
| truthy | the node is **terminated**: it did run and its output stays in the context; every downstream node connected through `inputs` is skipped (cascading), with no escape hatch |
| falsy | the node behaves exactly as if `_stop_` were not declared |

- The condition receives **the node's own output as its single positional argument** and is evaluated after the node succeeds.
- Contract: `def condition(output) -> bool`. Extra parameters may be bound as static parameters in the mapping form; they are partial-bound at build time and never executed during `Workflow.load()`.
- `_stop_` is a reserved key: it never enters static parameters and is never passed to the node callable.
- `_stop_` produces no graph edges and takes no part in cycle detection or reference validation.
- `_when_` edges are orthogonal: a terminated node still has its output in the context, so any node referencing it through `_when_` evaluates `bool(output)` normally.
- A run-time failure (the condition raises, or its result cannot be evaluated with `bool()`) raises `StopEvaluationError` and aborts the run.
- Trade-off: termination intentionally has **no escape hatch**. If you need fallback handling for an empty/falsy output, express it on the consumer side with `_when_` instead of declaring `_stop_`.

## Node contract

A node is any callable:

- **Function node** — `_target_` points to a function. Static parameters and `inputs` are merged into one keyword-argument call.
- **Class node** — `_target_` points to a class. Calling the node constructs an instance: static parameters and `inputs` are both passed to `__init__`. Construction is deferred to execution time, so no object is created during `Workflow.load()`.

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
    inputs:
      multiplier: m
      value: a
```

### Build-time signature validation

Before execution, `Workflow.load()` validates each node with `inspect.signature`:

1. Every `inputs` parameter name must exist in the signature.
2. Every static parameter must be accepted by the signature.
3. Every parameter without a default must be provided by `inputs` or a static parameter.
4. A `**kwargs` signature accepts arbitrary extra parameters.
5. If the signature is not readable (e.g. some C extensions), validation is skipped and errors surface at call time.

Validation failures raise `ConfigError` with the node name.

## API

| API | Description |
|---|---|
| `con_dag.run(yaml_path) -> dict` | Convenience wrapper for `Workflow.load(yaml_path).run()`. |
| `Workflow.load(yaml_path) -> Workflow` | Parse, instantiate and validate; no node is executed. |
| `Workflow.run() -> dict` | Execute in topological order; return the full context or the declared `outputs` subset. |
| `Workflow.graph` | Built `networkx.DiGraph`. |
| `Workflow.nodes` | Mapping of node name → `Node`. |
| `Workflow.topological_order` | Node names in dependency order. |

## Error model

| Exception | Raised when |
|---|---|
| `ConfigError` | YAML loading/parsing, `_target_` resolution, instantiation, signature validation, invalid `_when_` / `_stop_` declarations, static/`inputs` name conflicts. |
| `GraphError` | Unknown `inputs` / `_when_` references, dependency cycles, unknown `outputs`. |
| `NodeExecutionError` | During execution; carries `node_name` and the original exception (`__cause__`). |
| `WhenEvaluationError` | `bool(value)` on a `_when_` reference raises; carries `node_name`, `referenced_node` and the original exception (`__cause__`). |
| `StopEvaluationError` | The `_stop_` condition raises, or its result cannot be evaluated with `bool()`; carries `node_name` and the original exception (`__cause__`). |

All exceptions inherit from `ConDagError`.

## Execution semantics

- Nodes run serially in topological order.
- A node without `_when_` runs once; a node with `_when_` runs only when its condition holds. Each node runs at most once.
- Skipped nodes are not called and not added to the context; skips cascade to downstream `inputs` dependencies. Skipping is not a failure.
- A node whose `_stop_` condition holds is **terminated**: it has executed and its output remains in the context, but its `inputs` downstream is skipped (cascading, no escape hatch). `_when_` references are unaffected.
- The first execution exception terminates the whole workflow (fail-fast). No retries, no recovery, no partial results.
- `run()` returns a `{node_name: result}` mapping (skipped nodes absent) — or the `outputs` subset declared in YAML.

## Non-goals

- Parallel execution (threads/processes)
- Retries, timeouts, caching, resumable runs
- Expression DSL, loops (for-each / while), sub-workflows, multiple outputs per node
- CLI and UI

## How it works

```
YAML ──OmegaConf.load──▶ node configs ──hydra.utils.instantiate (+_partial_)──▶ callables
                                                          │
                                             networkx DiGraph + validation
                                                          │
                                          serial topological execution engine
```

| Module | Responsibility |
|---|---|
| `config.py` | YAML loading, node parsing, `_partial_: true` injection, signature validation |
| `graph.py` | DAG construction, static validation, topological order |
| `engine.py` | Serial execution loop, `inputs` injection, conditional skip, producer-side termination, fail-fast |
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
