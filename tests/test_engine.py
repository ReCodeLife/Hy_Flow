"""dag-execution 层测试：串行顺序、命名注入、fail-fast、无重试。"""

from __future__ import annotations

import pytest

import nodes_lib
from con_dag import NodeExecutionError, Workflow


def test_chain_executes_in_order_and_passes_results(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
  b:
    _target_: nodes_lib.middle
    inputs:
      value: a
  c:
    _target_: nodes_lib.sink
    inputs:
      value: b
"""
    )

    result = Workflow.load(path).run()

    assert nodes_lib.EXEC_ORDER == ["a", "b", "c"]
    assert result == {"a": 1, "b": 2, "c": 20}


def test_named_mapping_injection(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 3
  b:
    _target_: nodes_lib.identity
    value: 4
  c:
    _target_: nodes_lib.sum2
    inputs:
      left: a
      right: b
"""
    )

    result = Workflow.load(path).run()

    assert result["c"] == 7


def test_static_params_and_upstream_outputs_together(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: [1, 2]
  b:
    _target_: nodes_lib.apply_strategy
    strategy: zscore
    inputs:
      values: a
"""
    )

    result = Workflow.load(path).run()

    assert result["b"] == {"values": [1, 2], "strategy": "zscore"}


def test_fail_fast_stops_downstream_and_reports_node(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.source
  b:
    _target_: nodes_lib.fail
    inputs:
      value: a
  c:
    _target_: nodes_lib.never
    inputs:
      value: b
"""
    )

    wf = Workflow.load(path)

    with pytest.raises(NodeExecutionError) as excinfo:
        wf.run()

    error = excinfo.value
    assert error.node_name == "b"
    assert isinstance(error.__cause__, ValueError)
    assert nodes_lib.EXEC_ORDER == ["a"]
    assert "never" not in nodes_lib.EXEC_ORDER


def test_no_retry(write_yaml):
    path = write_yaml(
        """
nodes:
  b:
    _target_: nodes_lib.fail
    value: 1
"""
    )

    with pytest.raises(NodeExecutionError):
        Workflow.load(path).run()

    assert nodes_lib.FAIL_CALLS == ["fail"]
