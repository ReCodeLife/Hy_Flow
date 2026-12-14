"""并行区域端到端：隐式 scatter/gather、任务局部 _stop_、reducer 与深拷贝隔离。"""

from __future__ import annotations

import pytest

import nodes_lib
from con_dag import SKIPPED, NodeExecutionError, Workflow

BASIC = """
nodes:
  src:
    _target_: nodes_lib.load_buckets
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.{executor}
    num_parts: {num_parts}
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


def test_region_scatter_and_gather(write_yaml):
    path = write_yaml(BASIC.format(executor="SerialExecutor", num_parts=2))

    result = Workflow.load(path).run()

    assert result == {"g": {"rows": [[[0, 2], [4, 6]], [[8, 10], [12, 14]]]}}


def test_region_with_thread_executor(write_yaml):
    path = write_yaml(BASIC.format(executor="ThreadExecutor", num_parts=2))

    assert Workflow.load(path).run() == {
        "g": {"rows": [[[0, 2], [4, 6]], [[8, 10], [12, 14]]]}
    }


def test_region_with_process_executor(write_yaml):
    path = write_yaml(BASIC.format(executor="ProcessExecutor", num_parts=2))

    assert Workflow.load(path).run() == {
        "g": {"rows": [[[0, 2], [4, 6]], [[8, 10], [12, 14]]]}
    }


def test_gather_orders_by_partition_not_completion(write_yaml):
    text = """
nodes:
  src:
    _target_: nodes_lib.load_buckets
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.ThreadExecutor
      max_workers: 2
    num_parts: 2
  scale:
    _target_: nodes_lib.scale_slow_first
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
outputs: [g]
"""
    result = Workflow.load(write_yaml(text)).run()

    assert result == {"g": {"rows": [[[0, 10], [20, 30]], [[40, 50], [60, 70]]]}}


def test_n_per_part_split(write_yaml):
    text = """
nodes:
  src:
    _target_: nodes_lib.range_list
    count: 6
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.SerialExecutor
    n_per_part: 2
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
    factor: 10
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
outputs: [g]
"""
    result = Workflow.load(write_yaml(text)).run()

    assert result == {"g": {"rows": [[0, 10], [20, 30], [40, 50]]}}


def test_task_local_stop_leaves_skipped_slot(write_yaml):
    text = """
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
  gate:
    _target_: nodes_lib.stop_on_two
    _input_:
      part: start
  post:
    _target_: nodes_lib.mutate_partition
    _input_:
      part: gate
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: post
outputs: [g]
"""
    rows = Workflow.load(write_yaml(text)).run()["g"]["rows"]

    assert rows[0] is SKIPPED
    assert rows[1] == [[4, 5], [6, 7], "touched"]


def test_gather_reducer(write_yaml):
    text = """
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
  scale:
    _target_: nodes_lib.scale_partition
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: scale
    reducer: nodes_lib.flat_rows
outputs: [g]
"""
    result = Workflow.load(write_yaml(text)).run()

    assert result == {"g": [[0, 2], [4, 6], [8, 10], [12, 14]]}


def test_boundary_deepcopy_isolates_partitions(write_yaml):
    text = """
nodes:
  src:
    _target_: nodes_lib.load_buckets
  start:
    _target_: con_dag.parallel.parallel
    _input_:
      data: src
    end: g
    executor:
      _target_: con_dag.parallel.ThreadExecutor
      max_workers: 2
    num_parts: 2
  touch:
    _target_: nodes_lib.mutate_partition
    _input_:
      part: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: touch
outputs: [g]
"""
    result = Workflow.load(write_yaml(text)).run()
    rows = result["g"]["rows"]

    assert nodes_lib.BUCKETS == [[0, 1], [2, 3], [4, 5], [6, 7]]
    assert rows == [
        [[0, 1], [2, 3], "touched"],
        [[4, 5], [6, 7], "touched"],
    ]
    assert rows[0] is not nodes_lib.BUCKETS[0]


def test_region_failure_wraps_node_and_partition(write_yaml):
    text = """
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
  boom:
    _target_: nodes_lib.fail
    _input_:
      value: start
  g:
    _target_: con_dag.parallel.gather
    _input_:
      rows: boom
"""
    with pytest.raises(NodeExecutionError) as excinfo:
        Workflow.load(write_yaml(text)).run()

    error = excinfo.value
    assert error.node_name == "boom"
    assert "分区 0" in str(error)
