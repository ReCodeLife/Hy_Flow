"""端到端测试：一行调用完成全流程、outputs 声明、分层 API 暴露。"""

from __future__ import annotations

import networkx as nx
import pytest

import con_dag
from con_dag import GraphError, Workflow

PIPELINE = """
nodes:
  a:
    _target_: nodes_lib.source
  b:
    _target_: nodes_lib.middle
    _input_:
      value: a
  c:
    _target_: nodes_lib.sink
    _input_:
      value: b
"""


def test_run_returns_full_context(write_yaml):
    path = write_yaml(PIPELINE)

    assert con_dag.run(path) == {"a": 1, "b": 2, "c": 20}


def test_run_with_declared_outputs_returns_subset(write_yaml):
    path = write_yaml(PIPELINE + "\noutputs: [c]\n")

    assert con_dag.run(path) == {"c": 20}


def test_outputs_reference_unknown_node_raises(write_yaml):
    path = write_yaml(PIPELINE + "\noutputs: [ghost]\n")

    with pytest.raises(GraphError) as excinfo:
        con_dag.run(path)

    assert "ghost" in str(excinfo.value)


def test_layered_api_exposes_graph_and_order(write_yaml):
    path = write_yaml(PIPELINE)

    wf = Workflow.load(path)

    assert isinstance(wf.graph, nx.MultiDiGraph)
    assert wf.topological_order == ["a", "b", "c"]
    assert wf.run()["c"] == 20
