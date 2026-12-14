"""node-spec 层测试：NodeSpec 无损导出与惰性等价重建。"""

from __future__ import annotations

import functools

import nodes_lib
from con_dag import NodeSpec, Workflow
from con_dag.spec import resolve_callable, resolve_stop


def test_to_spec_fields_match_node(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: true
  a:
    _target_: nodes_lib.identity
    value: 1
  train:
    _target_: nodes_lib.identity
    value: 2
    _when_: check
    _require_: [a]
    _stop_:
      _target_: nodes_lib.below
      threshold: 3
"""
    )

    node = Workflow.load(path).nodes["train"]
    spec = node.to_spec()

    assert isinstance(spec, NodeSpec)
    assert spec.name == node.name == "train"
    assert spec.target == node.target == "nodes_lib.identity"
    assert spec.static_kwargs == node.static_kwargs == {"value": 2}
    assert spec.inputs == node.inputs == {}
    assert spec.requires == node.requires == ("a",)
    assert spec.when == node.when == "check"
    assert spec.stop_target == node.stop_target == "nodes_lib.below"
    assert spec.stop_static_kwargs == node.stop_static_kwargs == {"threshold": 3}


def test_to_spec_inputs_match_node(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.apply_strategy
    strategy: zscore
    _input_:
      values: a
"""
    )

    node = Workflow.load(path).nodes["b"]
    spec = node.to_spec()

    assert spec.static_kwargs == {"strategy": "zscore"}
    assert spec.inputs == {"values": "a"}


def test_spec_contains_no_live_callable(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  fetch:
    _target_: nodes_lib.identity
    value: [1, 2]
    _stop_: nodes_lib.tracked_stop
"""
    )

    wf = Workflow.load(path)
    assert isinstance(wf.nodes["fetch"].fn, functools.partial)

    spec = wf.nodes["fetch"].to_spec()

    assert not hasattr(spec, "fn")
    assert isinstance(spec.target, str)
    assert isinstance(spec.stop_target, str)
    for mapping in (spec.static_kwargs, spec.stop_static_kwargs):
        assert isinstance(mapping, dict)
        for value in mapping.values():
            assert not isinstance(value, functools.partial)
            assert not callable(value)


def test_class_node_keeps_string_target(write_yaml):
    path = write_yaml(
        """
nodes:
  m:
    _target_: nodes_lib.Multiplier
    factor: 3
"""
    )

    node = Workflow.load(path).nodes["m"]
    spec = node.to_spec()

    assert isinstance(node.fn, functools.partial)
    assert spec.target == "nodes_lib.Multiplier"
    assert not isinstance(spec.target, functools.partial)
    assert spec.static_kwargs == {"factor": 3}


def test_export_does_not_pollute_source(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.apply_strategy
    strategy: zscore
    _input_:
      values: a
    _stop_:
      _target_: nodes_lib.below
      threshold: 3
"""
    )

    node = Workflow.load(path).nodes["b"]
    spec = node.to_spec()

    spec.static_kwargs["strategy"] = "minmax"
    spec.inputs["values"] = "other"
    spec.stop_static_kwargs["threshold"] = 99

    assert node.static_kwargs == {"strategy": "zscore"}
    assert node.inputs == {"values": "a"}
    assert node.stop_static_kwargs == {"threshold": 3}


def test_resolve_callable_rebuilds_equivalent(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.apply_strategy
    strategy: zscore
    _input_:
      values: a
"""
    )

    node = Workflow.load(path).nodes["b"]
    rebuilt = resolve_callable(node.to_spec())

    assert isinstance(rebuilt, functools.partial)
    assert rebuilt(values=[1, 2]) == node.fn(values=[1, 2])


def test_resolve_callable_does_not_execute(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.tracked
    value: 7
"""
    )

    node = Workflow.load(path).nodes["a"]
    assert nodes_lib.CALLS == []

    resolve_callable(node.to_spec())

    assert nodes_lib.CALLS == []


def test_resolve_stop_rebuilds_mapping_condition(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_:
      _target_: nodes_lib.below
      threshold: 3
"""
    )

    node = Workflow.load(path).nodes["fetch"]
    rebuilt = resolve_stop(node.to_spec())

    assert isinstance(rebuilt, functools.partial)
    assert rebuilt(1) is True
    assert rebuilt(5) is False
    assert rebuilt(1) == node.stop_fn(1)
    assert rebuilt(5) == node.stop_fn(5)


def test_resolve_stop_rebuilds_string_condition(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.tracked_stop
"""
    )

    node = Workflow.load(path).nodes["fetch"]
    rebuilt = resolve_stop(node.to_spec())

    assert rebuilt is not None
    assert nodes_lib.STOP_CALLS == []
    assert rebuilt("payload") == node.stop_fn("payload")
    assert nodes_lib.STOP_CALLS == ["stop", "stop"]


def test_resolve_stop_none_when_absent(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
"""
    )

    node = Workflow.load(path).nodes["a"]

    assert node.stop_target is None
    assert node.stop_fn is None
    assert node.to_spec().stop_target is None
    assert resolve_stop(node.to_spec()) is None
