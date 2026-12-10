"""node-output-contract 与 producer-stop 双源断路测试。

覆盖：返回值信封归一化、``_res_`` 载荷槽、``_stop_`` 布尔信号、非映射自动承载、
多余键 WARNING、原对象不变、``NodeOutputError``、双源 OR 与短路、严格布尔、
以及 ``_input_`` / ``_when_`` / ``outputs`` 只看纯数据载荷的回归。
"""

from __future__ import annotations

import logging

import pytest

import nodes_lib
from con_dag import (
    NodeOutputError,
    StopEvaluationError,
    Workflow,
)
from con_dag.engine import normalize_output


# --------------------------------------------------------------------------- #
# 1.5 归一化单元测试
# --------------------------------------------------------------------------- #

def test_normalize_res_and_stop():
    payload, stop = normalize_output({"_res_": 0, "_stop_": True}, "fetch")

    assert payload == 0
    assert stop is True


def test_normalize_res_only():
    payload, stop = normalize_output({"_res_": {"rows": 3}}, "fetch")

    assert payload == {"rows": 3}
    assert stop is False


def test_normalize_stop_and_rows_strips_stop_key():
    payload, stop = normalize_output({"_stop_": False, "rows": 10}, "fetch")

    assert payload == {"rows": 10}
    assert stop is False


def test_normalize_stop_only_true_yields_empty_payload():
    payload, stop = normalize_output({"_stop_": True}, "fetch")

    assert payload == {}
    assert stop is True


@pytest.mark.parametrize(
    "value",
    ["text", 42, 3.5, [1, 2], (1, 2), None, object()],
    ids=["str", "int", "float", "list", "tuple", "none", "object"],
)
def test_normalize_non_mapping(value):
    payload, stop = normalize_output(value, "fetch")

    assert payload is value
    assert stop is False


def test_normalize_nested_stop_not_scanned():
    raw = {"data": {"_stop_": True}}

    payload, stop = normalize_output(raw, "fetch")

    assert payload == {"data": {"_stop_": True}}
    assert stop is False


def test_normalize_does_not_mutate_raw_mapping():
    raw = {"_stop_": False, "rows": 10}

    normalize_output(raw, "fetch")

    assert raw == {"_stop_": False, "rows": 10}


@pytest.mark.parametrize(
    "bad_value",
    ["false", 1, 0, None, [], {}, 1.0],
    ids=["str", "int-1", "int-0", "none", "list", "dict", "float"],
)
def test_normalize_nonbool_stop_raises(bad_value):
    with pytest.raises(NodeOutputError) as excinfo:
        normalize_output({"_stop_": bad_value}, "fetch")

    error = excinfo.value
    assert error.node_name == "fetch"
    assert error.value == bad_value
    assert "_stop_" in str(error)


def test_normalize_extra_keys_warn_and_ignored(caplog):
    with caplog.at_level(logging.WARNING, logger="con_dag"):
        payload, stop = normalize_output(
            {"_res_": 0, "_stop_": True, "reason": "empty", "rows": 9},
            "fetch",
        )

    assert payload == 0
    assert stop is True
    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "fetch" in message
    assert "reason" in message
    assert "rows" in message


def test_normalize_no_extra_keys_no_warning(caplog):
    with caplog.at_level(logging.WARNING, logger="con_dag"):
        normalize_output({"_res_": 0, "_stop_": False}, "fetch")

    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert warnings == []


def test_normalize_nonbool_stop_precedes_extra_keys_warning(caplog):
    with caplog.at_level(logging.WARNING, logger="con_dag"):
        with pytest.raises(NodeOutputError):
            normalize_output({"_res_": 0, "_stop_": "false", "reason": "empty"}, "fetch")

    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert warnings == []


# --------------------------------------------------------------------------- #
# 2.5 双源断路与严格布尔
# --------------------------------------------------------------------------- #

def test_return_stop_terminates_input_downstream(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: 0
    stop: true
  clean:
    _target_: nodes_lib.tracked
    _input_:
      value: fetch
  report:
    _target_: nodes_lib.never
    _input_:
      value: clean
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": 0}
    assert nodes_lib.CALLS == []
    assert nodes_lib.EXEC_ORDER == []


def test_return_stop_false_behaves_like_no_stop(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: 1
    stop: false
  clean:
    _target_: nodes_lib.middle
    _input_:
      value: fetch
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": 1, "clean": 2}


def test_config_stop_receives_normalized_payload(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: 10
    stop: false
    _stop_: nodes_lib.track_stop
"""
    )

    Workflow.load(path).run()

    assert nodes_lib.STOP_ARGS == [10]


def test_config_stop_true_terminates(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res
    value: 0
    _stop_: nodes_lib.is_falsy
  clean:
    _target_: nodes_lib.tracked
    _input_:
      value: fetch
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": 0}
    assert nodes_lib.CALLS == []


def test_both_stop_sources_false_runs_normally(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res
    value: 1
    _stop_: nodes_lib.is_falsy
  clean:
    _target_: nodes_lib.middle
    _input_:
      value: fetch
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": 1, "clean": 2}


def test_return_stop_short_circuits_config_stop(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: 1
    stop: true
    _stop_: nodes_lib.tracked_stop
  clean:
    _target_: nodes_lib.tracked
    _input_:
      value: fetch
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": 1}
    assert nodes_lib.STOP_CALLS == []
    assert nodes_lib.CALLS == []


def test_config_stop_nonbool_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.stop_nonbool
"""
    )

    with pytest.raises(StopEvaluationError) as excinfo:
        Workflow.load(path).run()

    error = excinfo.value
    assert error.node_name == "fetch"
    assert error.result == 1
    assert "1" in str(error)


def test_config_stop_numpy_bool_rejected(write_yaml):
    pytest.importorskip("numpy")

    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.stop_numpy_bool
"""
    )

    with pytest.raises(StopEvaluationError) as excinfo:
        Workflow.load(path).run()

    assert excinfo.value.node_name == "fetch"


def test_return_value_stop_nonbool_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_nonbool_stop_string
  clean:
    _target_: nodes_lib.tracked
    _input_:
      value: fetch
"""
    )

    with pytest.raises(NodeOutputError) as excinfo:
        Workflow.load(path).run()

    error = excinfo.value
    assert error.node_name == "fetch"
    assert error.value == "false"
    assert nodes_lib.CALLS == []


def test_terminated_node_payload_kept_and_debug_logged(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_stop_and_rows
    value: 0
    stop: true
  clean:
    _target_: nodes_lib.tracked
    _input_:
      value: fetch
"""
    )

    with caplog.at_level(logging.DEBUG, logger="con_dag"):
        result = Workflow.load(path).run()

    assert result == {"fetch": {"rows": 0}}
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.DEBUG
    ]
    assert any("fetch" in message and "返回值 _stop_" in message for message in messages)
    assert any("clean" in message for message in messages)


def test_no_termination_debug_log_when_no_stop(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res
    value: 1
"""
    )

    with caplog.at_level(logging.DEBUG, logger="con_dag"):
        Workflow.load(path).run()

    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.DEBUG
    ]
    assert not any("终止" in message for message in messages)


# --------------------------------------------------------------------------- #
# 3.x 纯数据消费者回归
# --------------------------------------------------------------------------- #

def test_input_receives_unwrapped_res_payload(write_yaml):
    path = write_yaml(
        """
nodes:
  up:
    _target_: nodes_lib.emit_res
    value: 10
  down:
    _target_: nodes_lib.identity
    _input_:
      value: up
"""
    )

    result = Workflow.load(path).run()

    assert result == {"up": 10, "down": 10}


def test_stop_key_not_injected_downstream(write_yaml):
    path = write_yaml(
        """
nodes:
  up:
    _target_: nodes_lib.emit_stop_and_rows
    value: 10
    stop: false
  down:
    _target_: nodes_lib.identity
    _input_:
      value: up
"""
    )

    result = Workflow.load(path).run()

    assert result["up"] == {"rows": 10}
    assert result["down"] == {"rows": 10}
    assert "_stop_" not in result["down"]


def test_when_sees_false_payload_despite_stop_true(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: false
    stop: true
  audit:
    _target_: nodes_lib.tracked
    value: 9
    _when_: fetch
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": False}
    assert nodes_lib.CALLS == []


def test_when_sees_truthy_payload_of_terminated_node(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: true
    stop: true
  audit:
    _target_: nodes_lib.tracked
    value: 9
    _when_: fetch
"""
    )

    result = Workflow.load(path).run()

    assert result["audit"] == 9
    assert nodes_lib.CALLS == ["tracked"]


def test_outputs_return_payload_without_reserved_keys(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: {rows: 0}
    stop: true
outputs: [fetch]
"""
    )

    with caplog.at_level(logging.WARNING, logger="con_dag"):
        result = Workflow.load(path).run()

    assert result == {"fetch": {"rows": 0}}
    assert "_res_" not in result["fetch"]
    assert "_stop_" not in result["fetch"]
    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert warnings == []


def test_return_stop_path_outputs_missing_warns(write_yaml, caplog):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_stop_only
  clean:
    _target_: nodes_lib.tracked
    _input_:
      value: fetch
outputs: [clean]
"""
    )

    with caplog.at_level(logging.WARNING, logger="con_dag"):
        result = Workflow.load(path).run()

    assert result == {}
    warnings = [
        record
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "clean" in warnings[0].getMessage()


def test_diamond_merge_dies_on_return_stop(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_res_and_stop
    value: 0
    stop: true
  b1:
    _target_: nodes_lib.middle
    _input_:
      value: fetch
  b2:
    _target_: nodes_lib.source
  merge:
    _target_: nodes_lib.sum2
    _input_:
      left: b1
      right: b2
"""
    )

    result = Workflow.load(path).run()

    assert result == {"fetch": 0, "b2": 1}
    assert nodes_lib.EXEC_ORDER == ["a"]


def test_engine_does_not_mutate_returned_mapping(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.emit_stop_mapping
    value: 10
"""
    )

    Workflow.load(path).run()

    assert len(nodes_lib.RETURNED_MAPPINGS) == 1
    assert nodes_lib.RETURNED_MAPPINGS[0] == {"_stop_": False, "rows": 10}
