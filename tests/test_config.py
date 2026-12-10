"""workflow-config 层测试：YAML 解析、实例化时机、静态参数、签名校验。"""

from __future__ import annotations

import functools

import pytest

import nodes_lib
from con_dag import ConfigError, Workflow


def test_load_valid_config(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.identity
    _input_:
      value: a
"""
    )

    wf = Workflow.load(path)

    assert set(wf.nodes) == {"a", "b"}
    assert wf.nodes["b"].inputs == {"value": "a"}


def test_missing_target_reports_node_and_field(write_yaml):
    path = write_yaml(
        """
nodes:
  broken:
    value: 1
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "broken" in message
    assert "_target_" in message


def test_build_phase_does_not_call_function(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.tracked
    value: 7
"""
    )

    Workflow.load(path)

    assert nodes_lib.CALLS == []


def test_build_phase_does_not_construct_class(write_yaml):
    path = write_yaml(
        """
nodes:
  m:
    _target_: nodes_lib.Multiplier
    factor: 3
"""
    )

    Workflow.load(path)

    assert nodes_lib.Multiplier.constructed == 0


def test_input_not_bound_into_partial(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: [1, 2]
  b:
    _target_: nodes_lib.apply_strategy
    strategy: zscore
    _input_:
      values: a
"""
    )

    wf = Workflow.load(path)
    node = wf.nodes["b"]

    assert isinstance(node.fn, functools.partial)
    assert node.fn.keywords == {"strategy": "zscore"}
    assert "values" not in node.fn.keywords


def test_static_kwargs_collection(write_yaml):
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

    wf = Workflow.load(path)

    assert wf.nodes["a"].static_kwargs == {"value": 1}
    assert wf.nodes["b"].static_kwargs == {"strategy": "zscore"}


def test_input_param_typo_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  c:
    _target_: nodes_lib.identity
    _input_:
      dat: a
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "'c'" in message
    assert "dat" in message


def test_extra_static_param_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
    strategy: zscore
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    assert "strategy" in str(excinfo.value)


def test_missing_required_param_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "value" in message


def test_kwargs_signature_allows_extra_params(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.collect
    foo: 2
    _input_:
      bar: a
"""
    )

    wf = Workflow.load(path)
    result = wf.run()

    assert result["b"] == {"foo": 2, "bar": 1}


def test_unreadable_signature_skips_validation(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.UNREADABLE
    anything: 1
"""
    )

    wf = Workflow.load(path)

    assert "a" in wf.nodes


def test_class_node_signature_validation(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 4
  m:
    _target_: nodes_lib.Multiplier
    factor: 3
  out:
    _target_: nodes_lib.apply_multiplier
    _input_:
      multiplier: m
      value: a
"""
    )

    wf = Workflow.load(path)
    result = wf.run()

    assert result["out"] == 12
    assert nodes_lib.Multiplier.constructed == 1


def test_class_node_constructor_receives_upstream_output(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 5
  box:
    _target_: nodes_lib.Box
    _input_:
      value: a
  out:
    _target_: nodes_lib.unwrap
    _input_:
      box: box
"""
    )

    result = Workflow.load(path).run()

    assert result["out"] == 5
    assert nodes_lib.Box.constructed == 1


def test_class_required_init_param_missing_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  m:
    _target_: nodes_lib.RequiredInit
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    assert "factor" in str(excinfo.value)


def test_when_parsed_and_excluded_from_static_kwargs(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: true
  train:
    _target_: nodes_lib.identity
    value: 1
    _when_: check
"""
    )

    wf = Workflow.load(path)
    node = wf.nodes["train"]

    assert node.when == "check"
    assert node.static_kwargs == {"value": 1}
    assert "_when_" not in node.static_kwargs
    assert isinstance(node.fn, functools.partial)
    assert "_when_" not in node.fn.keywords


def test_when_non_string_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  train:
    _target_: nodes_lib.identity
    value: 1
    _when_: 3
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "train" in message
    assert "_when_" in message


def test_when_empty_string_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  train:
    _target_: nodes_lib.identity
    value: 1
    _when_: ""
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    assert "train" in str(excinfo.value)


def test_legacy_when_key_is_treated_as_static_param(write_yaml):
    path = write_yaml(
        """
nodes:
  check:
    _target_: nodes_lib.identity
    value: true
  train:
    _target_: nodes_lib.identity
    value: 1
    when: check
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    assert "when" in str(excinfo.value)


def test_stop_string_form_parsed_and_not_called(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.tracked_stop
"""
    )

    wf = Workflow.load(path)
    node = wf.nodes["fetch"]

    assert isinstance(node.stop_fn, functools.partial)
    assert nodes_lib.STOP_CALLS == []
    assert node.static_kwargs == {"value": 1}
    assert "_stop_" not in node.static_kwargs
    assert "_stop_" not in node.fn.keywords


def test_stop_mapping_form_binds_static_kwargs(write_yaml):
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

    assert isinstance(node.stop_fn, functools.partial)
    assert node.stop_fn.keywords == {"threshold": 3}


@pytest.mark.parametrize("snippet", ["_stop_: 3", "_stop_: {}"])
def test_stop_invalid_form_raises(write_yaml, snippet):
    path = write_yaml(
        f"""
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    {snippet}
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "fetch" in message
    assert "_stop_" in message


def test_stop_unresolvable_target_raises(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.does_not_exist
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "fetch" in message
    assert "_stop_" in message


def test_stop_signature_rejects_no_arg_condition(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.no_arg_condition
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "fetch" in message
    assert "_stop_" in message


def test_stop_unreadable_signature_skips_validation(write_yaml):
    path = write_yaml(
        """
nodes:
  fetch:
    _target_: nodes_lib.identity
    value: 1
    _stop_: nodes_lib.UNREADABLE
"""
    )

    node = Workflow.load(path).nodes["fetch"]

    assert node.stop_fn is not None


def test_require_string_form(write_yaml):
    path = write_yaml(
        """
nodes:
  prep:
    _target_: nodes_lib.source
  train:
    _target_: nodes_lib.tracked
    value: 1
    _require_: prep
"""
    )

    node = Workflow.load(path).nodes["train"]

    assert node.requires == ("prep",)
    assert node.static_kwargs == {"value": 1}
    assert "_require_" not in node.fn.keywords


def test_require_list_form_preserves_order(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.identity
    value: 2
  train:
    _target_: nodes_lib.identity
    value: 3
    _require_: [b, a]
"""
    )

    assert Workflow.load(path).nodes["train"].requires == ("b", "a")


def test_require_list_deduplicates_preserving_order(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.identity
    value: 2
  train:
    _target_: nodes_lib.identity
    value: 3
    _require_: [b, a, b]
"""
    )

    assert Workflow.load(path).nodes["train"].requires == ("b", "a")


def test_require_empty_list_is_no_dependency(write_yaml):
    path = write_yaml(
        """
nodes:
  train:
    _target_: nodes_lib.identity
    value: 1
    _require_: []
"""
    )

    assert Workflow.load(path).nodes["train"].requires == ()


@pytest.mark.parametrize(
    "snippet",
    ["_require_: 3", "_require_: {a: b}", "_require_: [[a]]"],
    ids=["number", "mapping", "nested-list"],
)
def test_require_invalid_form_raises(write_yaml, snippet):
    path = write_yaml(
        f"""
nodes:
  train:
    _target_: nodes_lib.identity
    value: 1
    {snippet}
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "train" in message
    assert "_require_" in message


@pytest.mark.parametrize(
    "snippet",
    ['_require_: ""', '_require_: [prep, ""]'],
    ids=["empty-string", "list-with-empty-string"],
)
def test_require_empty_string_element_raises(write_yaml, snippet):
    path = write_yaml(
        f"""
nodes:
  prep:
    _target_: nodes_lib.source
  train:
    _target_: nodes_lib.identity
    value: 1
    {snippet}
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "train" in message
    assert "_require_" in message


@pytest.mark.parametrize("snippet", ["_require_: a", "_require_: [a]"], ids=["string", "list"])
def test_require_self_reference_raises(write_yaml, snippet):
    path = write_yaml(
        f"""
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
    {snippet}
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    message = str(excinfo.value)
    assert "'a'" in message
    assert "_require_" in message
    assert "自身" in message


def test_require_not_part_of_signature_validation(write_yaml):
    path = write_yaml(
        """
nodes:
  prep:
    _target_: nodes_lib.source
  train:
    _target_: nodes_lib.identity
    value: 1
    _require_: [prep]
"""
    )

    node = Workflow.load(path).nodes["train"]

    assert node.requires == ("prep",)
    assert "_require_" not in node.static_kwargs


def test_legacy_inputs_key_is_treated_as_static_param(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.identity
    value: 1
  b:
    _target_: nodes_lib.identity
    value: 2
    inputs:
      value: a
"""
    )

    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(path)

    assert "inputs" in str(excinfo.value)
