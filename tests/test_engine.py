"""dag-execution 层测试：串行顺序、命名注入、fail-fast、无重试、条件跳过。"""

from __future__ import annotations

import logging

import pytest

import nodes_lib
from con_dag import NodeExecutionError, Workflow, WhenEvaluationError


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


def test_when_true_executes_node(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: true
  train:
    _target_: nodes_lib.tracked
    value: 1
    when: check
"""
    )

    result = Workflow.load(path).run()

    assert nodes_lib.CALLS == ["tracked"]
    assert result["train"] == 1


def test_when_false_skips_node(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: false
  train:
    _target_: nodes_lib.tracked
    value: 1
    when: check
"""
    )

    result = Workflow.load(path).run()

    assert nodes_lib.CALLS == []
    assert "train" not in result


def test_when_referenced_node_skipped_counts_as_false(write_yaml):
    path = write_yaml(
        """
nodes:
  gate:
    _target_: nodes_lib.identity
    value: false
  check:
    _target_: nodes_lib.identity
    value: true
    when: gate
  train:
    _target_: nodes_lib.tracked
    value: 1
    when: check
"""
    )

    result = Workflow.load(path).run()

    assert "check" not in result
    assert "train" not in result
    assert nodes_lib.CALLS == []


def test_cascade_skip_does_not_raise(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: false
  train:
    _target_: nodes_lib.middle
    inputs:
      value: check
    when: check
  report:
    _target_: nodes_lib.sink
    inputs:
      value: train
"""
    )

    result = Workflow.load(path).run()

    assert "train" not in result
    assert "report" not in result
    assert nodes_lib.EXEC_ORDER == []


def test_skip_events_emit_debug_logs(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: false
  train:
    _target_: nodes_lib.tracked
    value: 1
    when: check
  report:
    _target_: nodes_lib.sink
    inputs:
      value: train
"""
    )

    with caplog.at_level(logging.DEBUG, logger="con_dag"):
        Workflow.load(path).run()

    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.DEBUG
    ]
    assert any("train" in message for message in messages)
    assert any("report" in message for message in messages)


def test_bool_failure_wrapped_as_when_evaluation_error(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.make_unboolable
  train:
    _target_: nodes_lib.source
    when: check
"""
    )

    with pytest.raises(WhenEvaluationError) as excinfo:
        Workflow.load(path).run()

    error = excinfo.value
    assert error.node_name == "train"
    assert error.referenced_node == "check"
    assert isinstance(error.__cause__, ValueError)


def test_outputs_excludes_skipped_and_warns(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: false
  a:
    _target_: nodes_lib.identity
    value: 1
    when: check
  b:
    _target_: nodes_lib.identity
    value: 2
outputs: [a, b]
"""
    )

    with caplog.at_level(logging.WARNING, logger="con_dag"):
        result = Workflow.load(path).run()

    assert result == {"b": 2}
    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "a" in warnings[0].getMessage()


def test_multiple_missing_outputs_single_warning(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: false
  a:
    _target_: nodes_lib.identity
    value: 1
    when: check
  b:
    _target_: nodes_lib.identity
    value: 2
    when: check
  c:
    _target_: nodes_lib.identity
    value: 3
outputs: [a, b, c]
"""
    )

    with caplog.at_level(logging.WARNING, logger="con_dag"):
        result = Workflow.load(path).run()

    assert result == {"c": 3}
    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "a" in message
    assert "b" in message


def test_no_warning_when_outputs_undeclared(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: false
  a:
    _target_: nodes_lib.identity
    value: 1
    when: check
"""
    )

    with caplog.at_level(logging.WARNING, logger="con_dag"):
        result = Workflow.load(path).run()

    assert "a" not in result
    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert warnings == []


def test_executing_node_failure_still_fail_fast(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: true
  bad:
    _target_: nodes_lib.fail
    inputs:
      value: check
    when: check
"""
    )

    with pytest.raises(NodeExecutionError) as excinfo:
        Workflow.load(path).run()

    assert excinfo.value.node_name == "bad"
