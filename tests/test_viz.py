"""diagram-export 测试：mermaid 文本生成、落盘与可选渲染。"""

from __future__ import annotations

import builtins
import struct
from pathlib import Path

import pytest

import nodes_lib
from con_dag import ConfigError, VizDependencyError, Workflow, viz
from con_dag.config import Node
from con_dag.graph import build_graph

#: 三类边混合的工作流，同时声明 outputs
EDGE_MIX_YAML = """
nodes:
  load:
    _target_: nodes_lib.source
  transform:
    _target_: nodes_lib.middle
    _input_:
      value: load
  gate:
    _target_: nodes_lib.sink
    value: 1
    _when_: transform
  save:
    _target_: nodes_lib.identity
    value: 2
    _require_: gate
outputs: [save]
"""

#: 含中文、空格与 mermaid 特殊字符的节点名
SPECIAL_CHARS_YAML = """
nodes:
  '数据 加载':
    _target_: nodes_lib.identity
    value: 1
  'a"b<c>d&e#f':
    _target_: nodes_lib.identity
    _input_:
      value: 数据 加载
"""


def _workflow(targets: dict[str, str], outputs: list[str] | None = None) -> Workflow:
    """仅用于标签派生的最小工作流（不依赖 _target_ 可导入）。"""
    nodes = {
        name: Node(name=name, fn=nodes_lib.identity, target=target)
        for name, target in targets.items()
    }
    return Workflow(nodes, build_graph(nodes), outputs)


def _edge_pairs(text: str) -> list[tuple[str, str]]:
    pairs = []
    for line in text.splitlines():
        stripped = line.strip()
        if "-->" in stripped:
            left, right = stripped.split(" --> ")
            pairs.append((left, right))
    return pairs


def _expected_from_graph(wf: Workflow) -> list[tuple[str, str]]:
    ids = {name: f"n{index}" for index, name in enumerate(wf.topological_order)}
    return sorted((ids[upstream], ids[target]) for upstream, target, _ in wf.graph.edges(keys=True))


@pytest.fixture
def block_mermaidx(monkeypatch):
    """模拟未安装 mermaidx 的环境。"""
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "mermaidx" or name.startswith("mermaidx."):
            raise ModuleNotFoundError(f"No module named {name!r}")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)


# ---------------------------------------------------------------- 1. 基础设施


def test_node_target_matches_yaml(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  m:
    _target_: nodes_lib.Multiplier
    factor: 2
  t:
    _target_: con_dag.ops.echo
    _input_:
      value: a
"""
    )

    wf = Workflow.load(path)

    assert wf.nodes["a"].target == "nodes_lib.identity"
    assert wf.nodes["m"].target == "nodes_lib.Multiplier"
    assert wf.nodes["t"].target == "con_dag.ops.echo"


# ------------------------------------------------------- 2. mermaid 文本生成


def test_basic_structure(write_yaml):
    path = write_yaml(
        """
nodes:
  load:
    _target_: nodes_lib.source
  transform:
    _target_: nodes_lib.middle
    _input_:
      value: load
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert text.startswith("flowchart TD")
    assert 'n0["load<br/>source"]' in text
    assert 'n1["transform<br/>middle"]' in text
    assert "n0 --> n1" in text


def test_short_name_uses_last_segment(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: con_dag.ops.load_text
    path: examples/input.txt
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert "a<br/>load_text" in text


def test_short_name_conflict_upgrades_to_last_two_segments():
    wf = _workflow(
        {
            "a": "pkg_a.ops.load_text",
            "b": "pkg_b.io.load_text",
        }
    )

    text = wf.to_mermaid()

    assert "a<br/>ops.load_text" in text
    assert "b<br/>io.load_text" in text
    assert '<br/>load_text"]' not in text


def test_short_name_conflict_falls_back_to_full_target():
    wf = _workflow(
        {
            "a": "pkg_a.model.load",
            "b": "pkg_b.model.load",
        }
    )

    text = wf.to_mermaid()

    assert "a<br/>pkg_a.model.load" in text
    assert "b<br/>pkg_b.model.load" in text


def test_short_names_independent_of_declaration_order():
    forward = _workflow({"a": "pkg.model.load", "b": "other.model.load", "c": "pkg.unique"})
    backward = _workflow({"c": "pkg.unique", "b": "other.model.load", "a": "pkg.model.load"})

    assert viz._short_names(forward.nodes) == viz._short_names(backward.nodes)


def test_node_declaration_uses_topological_order(write_yaml):
    path = write_yaml(
        """
nodes:
  save:
    _target_: nodes_lib.middle
    _input_:
      value: load
  load:
    _target_: nodes_lib.source
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert 'n0["load<br/>source"]' in text
    assert 'n1["save<br/>middle"]' in text


def test_edge_colors_and_indices(write_yaml):
    path = write_yaml(EDGE_MIX_YAML)

    text = Workflow.load(path).to_mermaid()

    assert "linkStyle 0 stroke:#3b82f6,stroke-width:2px" in text
    assert "linkStyle 1 stroke:#f59e0b,stroke-width:2px" in text
    assert "linkStyle 2 stroke:#94a3b8,stroke-width:2px" in text
    assert _edge_pairs(text) == [("n0", "n1"), ("n1", "n2"), ("n2", "n3")]


def test_edges_carry_no_text(write_yaml):
    path = write_yaml(
        """
nodes:
  load:
    _target_: nodes_lib.source
  transform:
    _target_: nodes_lib.collect
    _input_:
      text: load
      meta: load
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert "n0 --> n1" in text
    assert "-->|" not in text


def test_multi_param_same_upstream_single_edge(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
  c:
    _target_: nodes_lib.collect
    _input_:
      x: a
      y: a
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert text.count("n0 --> n1") == 1


def test_stop_creates_no_edge(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.source
    _stop_: nodes_lib.tracked_stop
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert "-->" not in text
    assert "fetch [stop]<br/>source" in text


def test_empty_edge_kind_omits_link_style(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
  b:
    _target_: nodes_lib.middle
    _input_:
      value: a
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert "#3b82f6" in text
    assert "#f59e0b" not in text
    assert "#94a3b8" not in text


def test_stop_marker_is_ascii(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.source
    _stop_: nodes_lib.tracked_stop
  load:
    _target_: nodes_lib.source
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert "fetch [stop]" in text
    assert "load [stop]" not in text
    assert "⏹" not in text


def test_outputs_stroke(write_yaml):
    path = write_yaml(EDGE_MIX_YAML)

    text = Workflow.load(path).to_mermaid()

    assert "classDef output stroke-width:3px" in text
    assert "class n3 output" in text


def test_no_outputs_no_classdef(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
"""
    )

    text = Workflow.load(path).to_mermaid()

    assert "classDef" not in text
    assert "class " not in text


@pytest.mark.parametrize("direction", ["TD", "BT", "LR", "RL"])
def test_direction(write_yaml, direction):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
"""
    )

    text = Workflow.load(path).to_mermaid(direction=direction)

    assert text.splitlines()[0] == f"flowchart {direction}"


def test_invalid_direction_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path).to_mermaid(direction="TB")

    message = str(excinfo.value)
    assert "TB" in message
    for valid in ("TD", "BT", "LR", "RL"):
        assert valid in message


def test_no_legend_or_extra_nodes(write_yaml):
    path = write_yaml(EDGE_MIX_YAML)

    wf = Workflow.load(path)
    text = wf.to_mermaid()

    assert "subgraph" not in text
    assert text.count('["') == len(wf.nodes)


def test_label_escaping_and_chinese_names(write_yaml):
    path = write_yaml(SPECIAL_CHARS_YAML)

    text = Workflow.load(path).to_mermaid()

    assert "数据 加载<br/>nodes_lib.identity" in text
    assert 'a#quot;b#lt;c#gt;d#amp;e#35;f<br/>nodes_lib.identity' in text
    assert text.replace("<br/>", "").count("<") == 0


def test_newline_in_label_becomes_space():
    wf = _workflow({"a\nb": "pkg.func"})

    text = wf.to_mermaid()

    assert "a b<br/>func" in text


def test_deterministic_and_state_preserved(write_yaml):
    path = write_yaml(EDGE_MIX_YAML)

    wf = Workflow.load(path)
    before_edges = wf.graph.number_of_edges()
    before_order = wf.topological_order

    first = wf.to_mermaid()
    second = wf.to_mermaid()

    assert first == second
    assert wf.graph.number_of_edges() == before_edges
    assert wf.topological_order == before_order


def test_edges_match_built_graph(write_yaml):
    path = write_yaml(EDGE_MIX_YAML)

    wf = Workflow.load(path)
    text = wf.to_mermaid()

    assert sorted(_edge_pairs(text)) == _expected_from_graph(wf)


# ------------------------------------------------------- 3. 落盘与可选渲染


def test_mmd_write_skips_renderer(write_yaml, tmp_path, block_mermaidx):
    path = write_yaml(EDGE_MIX_YAML)

    wf = Workflow.load(path)
    target = tmp_path / "dag.mmd"
    result = wf.export_diagram(target)

    assert Path(result).is_absolute()
    assert target.read_text(encoding="utf-8") == wf.to_mermaid()


def test_render_missing_dependency_raises(write_yaml, tmp_path, block_mermaidx):
    path = write_yaml(EDGE_MIX_YAML)

    with pytest.raises(VizDependencyError) as excinfo:
        Workflow.load(path).export_diagram(tmp_path / "dag.png")

    assert 'pip install "con_dag[viz]"' in str(excinfo.value)
    assert not (tmp_path / "dag.png").exists()


@pytest.mark.parametrize("filename", ["dag.txt", "dag"])
def test_unknown_suffix_raises(write_yaml, tmp_path, filename):
    path = write_yaml(EDGE_MIX_YAML)

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path).export_diagram(tmp_path / filename)

    message = str(excinfo.value)
    assert ".mmd" in message
    assert ".svg" in message
    assert not (tmp_path / filename).exists()


@pytest.mark.parametrize("filename", ["dag.svg", "dag.pdf", "dag.mmd"])
def test_scale_rejected_for_non_raster(write_yaml, tmp_path, filename):
    path = write_yaml(EDGE_MIX_YAML)

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path).export_diagram(tmp_path / filename, scale=2.0)

    message = str(excinfo.value)
    assert "scale" in message
    assert "栅格" in message
    assert not (tmp_path / filename).exists()


def test_missing_parent_directory_not_created(write_yaml, tmp_path):
    path = write_yaml(EDGE_MIX_YAML)
    target = tmp_path / "missing" / "dag.mmd"

    with pytest.raises(FileNotFoundError):
        Workflow.load(path).export_diagram(target)

    assert not target.parent.exists()


def test_method_and_module_function_agree(write_yaml):
    path = write_yaml(EDGE_MIX_YAML)

    wf = Workflow.load(path)

    assert wf.to_mermaid() == viz.to_mermaid(wf)


@pytest.fixture(scope="module")
def rendered_svgs(tmp_path_factory):
    pytest.importorskip("mermaidx")
    base = tmp_path_factory.mktemp("svg")
    result = {}
    for name, yaml_text in (("edges", EDGE_MIX_YAML), ("special", SPECIAL_CHARS_YAML)):
        yaml_path = base / f"{name}.yaml"
        yaml_path.write_text(yaml_text, encoding="utf-8")
        wf = Workflow.load(yaml_path)
        svg_path = wf.export_diagram(base / f"{name}.svg")
        result[name] = Path(svg_path).read_text(encoding="utf-8")
    return result


def test_render_svg(rendered_svgs):
    assert rendered_svgs["edges"].startswith("<svg")


def test_rendered_svg_semantics(rendered_svgs):
    svg = rendered_svgs["edges"]

    for expected in ("load", "transform", "gate", "save", "source", "middle", "sink"):
        assert expected in svg
    assert "Syntax error" not in svg
    assert "Parse error" not in svg


def test_rendered_svg_special_characters(rendered_svgs):
    svg = rendered_svgs["special"]

    assert "数据 加载" in svg
    assert "Syntax error" not in svg
    assert "Parse error" not in svg


@pytest.fixture(scope="module")
def png_sizes(tmp_path_factory):
    pytest.importorskip("mermaidx")
    base = tmp_path_factory.mktemp("png")
    yaml_path = base / "workflow.yaml"
    yaml_path.write_text(EDGE_MIX_YAML, encoding="utf-8")
    wf = Workflow.load(yaml_path)

    sizes = {}
    for scale in (1.0, 2.0):
        out = wf.export_diagram(base / f"dag_{scale}.png", scale=scale)
        data = Path(out).read_bytes()
        assert data[:8] == b"\x89PNG\r\n\x1a\n"
        sizes[scale] = struct.unpack(">II", data[16:24])
    return sizes


def test_render_png_non_empty_and_scale(png_sizes):
    assert png_sizes[1.0][0] > 0 and png_sizes[1.0][1] > 0
    assert png_sizes[2.0][0] > png_sizes[1.0][0]
    assert png_sizes[2.0][1] > png_sizes[1.0][1]
