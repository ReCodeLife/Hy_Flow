"""并行区域构建期校验：配对、收敛、闭合、嵌套/重叠与 outputs 限制。"""

from __future__ import annotations

import logging

import pytest

import nodes_lib
from con_dag import (
    ConfigError,
    NodeExecutionError,
    ParallelRegionError,
    Workflow,
)

HEADER = """
nodes:
  src:
    _target_: nodes_lib.load_buckets
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 2
"""

VALID = (
    HEADER
    + """
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
"""
)


def test_valid_region_caches_plan(write_yaml):
    wf = Workflow.load(write_yaml(VALID))

    assert set(wf.region_plans) == {"start"}
    plan = wf.region_plans["start"]
    assert plan.end_name == "g"
    assert plan.body_names == ("scale",)
    assert plan.egress_names == ("scale",)
    assert plan.region_spec.start_name == "start"
    assert [spec.name for spec in plan.region_spec.body] == ["scale"]


def test_region_metadata_not_bound_into_splitter(write_yaml):
    wf = Workflow.load(write_yaml(VALID))

    keywords = wf.nodes["start"].fn.keywords
    assert keywords == {"num_parts": 2}
    assert wf.nodes["start"].region_end == "g"
    assert wf.nodes["start"].executor is not None


def test_missing_executor_raises_config_error(write_yaml):
    text = VALID.replace(
        """    executor:
      _target_: con_dag.parallel.SerialExecutor
""",
        "",
    )
    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "executor" in str(excinfo.value)


def test_both_partition_args_raise_config_error(write_yaml):
    text = VALID.replace("    num_parts: 2\n", "    num_parts: 2\n    n_per_part: 3\n")
    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "num_parts" in str(excinfo.value)


def test_neither_partition_arg_raises_config_error(write_yaml):
    text = VALID.replace("    num_parts: 2\n", "")
    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "num_parts" in str(excinfo.value)


def test_missing_end_raises_config_error(write_yaml):
    text = VALID.replace("    end: g\n", "")
    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "end" in str(excinfo.value)


def test_end_points_to_unknown_node_raises(write_yaml):
    text = VALID.replace("    end: g\n", "    end: ghost\n")
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "ghost" in str(excinfo.value)


def test_end_not_gather_raises(write_yaml):
    text = VALID.replace("    end: g\n", "    end: scale\n")
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "gather" in str(excinfo.value)


def test_gather_directly_reads_start_raises_config_error(write_yaml):
    text = VALID.replace("      rows: scale\n", "      rows: start\n")
    with pytest.raises(ConfigError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "不得直接以起点" in str(excinfo.value)


def test_divergent_branch_raises(write_yaml):
    text = VALID + """
  stray:
    _target_: nodes_lib.identity
    _input_:
      value: start
"""
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "stray" in str(excinfo.value)
    assert "发散" in str(excinfo.value)


def test_external_injection_raises(write_yaml):
    text = HEADER + """
  outside:
    _target_: nodes_lib.identity
    value: [9]
  mixed:
    _target_: nodes_lib.sum2
    _input_:
      left: start
      right: outside
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: mixed
"""
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "outside" in str(excinfo.value)
    assert "外部注入" in str(excinfo.value)


def test_unreachable_end_raises(write_yaml):
    text = HEADER + """
  outside:
    _target_: nodes_lib.identity
    value: 1
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: outside
"""
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "不可达" in str(excinfo.value)


def test_downstream_of_end_not_misjudged(write_yaml):
    text = VALID + """
  tail:
    _target_: nodes_lib.count_rows
    _input_:
      results: g
outputs: [tail]
"""
    result = Workflow.load(write_yaml(text)).run()

    assert result == {"tail": 4}


def test_when_reference_to_outside_raises(write_yaml):
    text = HEADER + """
  outside:
    _target_: nodes_lib.identity
    value: true
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
    _when_: outside
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
"""
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "outside" in str(excinfo.value)


def test_require_reference_to_outside_raises(write_yaml):
    text = HEADER + """
  outside:
    _target_: nodes_lib.identity
    value: true
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
    _require_: [outside]
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
"""
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "outside" in str(excinfo.value)


def test_nested_parallel_region_raises(write_yaml):
    text = HEADER + """
  inner_start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: start
    end: g2
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 1
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: inner_start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
      again: g2
  g2:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
"""
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "嵌套" in str(excinfo.value)


def test_two_starts_claiming_same_gather_raises(write_yaml):
    text = """
nodes:
  src1:
    _target_: nodes_lib.load_buckets
  src2:
    _target_: nodes_lib.load_buckets
  s1:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src1
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 1
  s2:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src2
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 1
  a1:
    _target_: nodes_lib.scale_partition
    _input_:
      part: s1
  a2:
    _target_: nodes_lib.scale_partition
    _input_:
      part: s2
  g:
    _target_: con_dag.parallel.gather
    _input_:
      r1: a1
      r2: a2
"""
    with pytest.raises(ParallelRegionError):
        Workflow.load(write_yaml(text))


def test_overlapping_regions_raise(write_yaml):
    text = """
nodes:
  src1:
    _target_: nodes_lib.load_buckets
  src2:
    _target_: nodes_lib.load_buckets
  s1:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src1
    end: g1
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 1
  s2:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src2
    end: g2
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 1
  shared:
    _target_: nodes_lib.scale_partition
    _input_:
      part: s1
  g1:
    _target_: con_dag.parallel.gather
    _input_:
      rows: shared
  g2:
    _target_: con_dag.parallel.gather
    _input_:
      rows: shared
"""
    with pytest.raises(ParallelRegionError):
        Workflow.load(write_yaml(text))


def test_outputs_may_reference_gather(write_yaml):
    text = VALID + "outputs: [g]\n"
    assert Workflow.load(write_yaml(text)).run() == {"g": {"rows": [[[0, 2], [4, 6]], [[8, 10], [12, 14]]]}}


def test_outputs_reference_body_raises(write_yaml):
    text = VALID + "outputs: [scale]\n"
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "scale" in str(excinfo.value)


def test_outputs_reference_start_raises(write_yaml):
    text = VALID + "outputs: [start]\n"
    with pytest.raises(ParallelRegionError) as excinfo:
        Workflow.load(write_yaml(text))

    assert "start" in str(excinfo.value)


def test_start_skipped_cascades_region_and_logs(write_yaml, caplog):
    text = """
nodes:
  gate:
    _target_: nodes_lib.identity
    value: false
  src:
    _target_: nodes_lib.load_buckets
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    _when_: gate
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 2
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
  tail:
    _target_: nodes_lib.count_rows
    _input_:
      results: g
"""
    with caplog.at_level(logging.DEBUG, logger="con_dag"):
        result = Workflow.load(write_yaml(text)).run()

    assert result == {"gate": False, "src": [[0, 1], [2, 3], [4, 5], [6, 7]]}
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "con_dag" and record.levelno == logging.DEBUG
    ]
    assert any("start" in message and "并行区域" in message for message in messages)


def test_start_input_not_list_raises_node_execution_error(write_yaml):
    text = """
nodes:
  src:
    _target_: nodes_lib.source
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 2
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
"""
    with pytest.raises(NodeExecutionError) as excinfo:
        Workflow.load(write_yaml(text)).run()

    assert excinfo.value.node_name == "start"
    assert isinstance(excinfo.value.__cause__, TypeError)


def test_empty_input_yields_empty_gather_lists(write_yaml):
    text = """
nodes:
  src:
    _target_: nodes_lib.range_list
    count: 0
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    num_parts: 3
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
outputs: [g]
"""
    assert Workflow.load(write_yaml(text)).run() == {"g": {"rows": []}}
