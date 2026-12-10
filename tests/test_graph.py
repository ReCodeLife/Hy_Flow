"""dag-construction 层测试：建边、孤立顶点、构图校验、拓扑序。"""

from __future__ import annotations

import pytest

from con_dag import ConfigError, GraphError, Workflow


def test_multiple_dependencies_build_edges(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.identity
    value: 2
  c:
    _target_: nodes_lib.sum2
    _input_:
      left: a
      right: b
"""
    )

    wf = Workflow.load(path)

    assert wf.graph.has_edge("a", "c")
    assert wf.graph.has_edge("b", "c")


def test_node_without_inputs_is_isolated(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.identity
    value: 2
"""
    )

    wf = Workflow.load(path)

    assert wf.graph.in_degree("a") == 0
    assert wf.graph.in_degree("b") == 0
    assert set(wf.graph.nodes) == {"a", "b"}


def test_cycle_detected_with_nodes_listed(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    _input_:
      value: b
  b:
    _target_: nodes_lib.identity
    _input_:
      value: a
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "a" in message
    assert "b" in message


def test_unknown_input_reference_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    _input_:
      value: ghost
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "a" in message
    assert "value" in message
    assert "ghost" in message


def test_static_input_name_conflict_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  b:
    _target_: nodes_lib.identity
    value: 1
  a:
    _target_: nodes_lib.identity
    value: 2
    _input_:
      value: b
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    assert "value" in str(excinfo.value)


def test_topological_order(write_yaml):
    path = write_yaml(
        """
nodes:
  c:
    _target_: nodes_lib.identity
    _input_:
      value: b
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.add_const
    k: 2
    _input_:
      value: a
"""
    )

    wf = Workflow.load(path)

    assert wf.topological_order == ["a", "b", "c"]


def test_when_reference_builds_edge_and_orders_before(write_yaml):
    path = write_yaml(
        """
nodes:
  train:
    _target_: nodes_lib.source
    _when_: check
  check:
    _target_: nodes_lib.identity
    value: true
"""
    )

    wf = Workflow.load(path)

    assert wf.graph.has_edge("check", "train")
    order = wf.topological_order
    assert order.index("check") < order.index("train")


def test_when_reference_unknown_node_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  train:
    _target_: nodes_lib.source
    _when_: chek
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "train" in message
    assert "chek" in message


def test_when_reference_cycle_detected(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
    _when_: b
  b:
    _target_: nodes_lib.source
    _when_: a
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "a" in message
    assert "b" in message


def test_when_and_input_same_node_two_parallel_edges(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: true
  train:
    _target_: nodes_lib.identity
    _input_:
      value: check
    _when_: check
"""
    )

    wf = Workflow.load(path)

    edges = wf.graph.get_edge_data("check", "train")
    assert set(edges) == {"input", "when"}
    assert {data["kind"] for data in edges.values()} == {"input", "when"}
    assert wf.run()["train"] is True


def test_edges_carry_kind_from_three_sources(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.source
  check:
    _target_: nodes_lib.identity
    value: true
  train:
    _target_: nodes_lib.identity
    _input_:
      value: a
    _when_: check
    _require_: [b]
"""
    )

    wf = Workflow.load(path)

    assert wf.graph.get_edge_data("a", "train")["input"]["kind"] == "input"
    assert wf.graph.get_edge_data("check", "train")["when"]["kind"] == "when"
    assert wf.graph.get_edge_data("b", "train")["require"]["kind"] == "require"


def test_same_kind_same_upstream_merges_into_one_edge(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  c:
    _target_: nodes_lib.sum2
    _input_:
      left: a
      right: a
"""
    )

    wf = Workflow.load(path)

    assert wf.graph.number_of_edges() == 1
    assert wf.graph.get_edge_data("a", "c")["input"]["kind"] == "input"


def test_require_and_input_same_node_parallel_edges(write_yaml):
    path = write_yaml(
        """
nodes:
  prep:
    _target_: nodes_lib.identity
    value: 2
  train:
    _target_: nodes_lib.add_const
    k: 1
    _input_:
      value: prep
    _require_: [prep]
"""
    )

    wf = Workflow.load(path)

    edges = wf.graph.get_edge_data("prep", "train")
    assert set(edges) == {"input", "require"}
    assert {data["kind"] for data in edges.values()} == {"input", "require"}


def test_require_unknown_reference_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  train:
    _target_: nodes_lib.identity
    value: 1
    _require_: [ghost]
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "train" in message
    assert "ghost" in message


def test_require_cycle_detected(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
    _require_: [b]
  b:
    _target_: nodes_lib.source
    _require_: [a]
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "a" in message
    assert "b" in message


def test_mixed_source_cycle_detected(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    _input_:
      value: b
  b:
    _target_: nodes_lib.source
    _require_: [a]
"""
    )

    with pytest.raises(GraphError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "a" in message
    assert "b" in message
