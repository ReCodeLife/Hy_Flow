"""并行执行器与任务协议：map 契约、SKIPPED 单例、三实现与失败策略。"""

from __future__ import annotations

import functools
import pickle

import pytest

import nodes_lib
from con_dag import SKIPPED
from con_dag.parallel import (
    PartitionError,
    ProcessExecutor,
    SerialExecutor,
    ThreadExecutor,
    gather,
    parallel,
)

EXECUTOR_CLASSES = [SerialExecutor, ThreadExecutor, ProcessExecutor]


def make_executor(executor_cls, max_workers=2):
    if executor_cls is SerialExecutor:
        return executor_cls()
    return executor_cls(max_workers=max_workers)


def test_skipped_survives_pickle_as_singleton():
    assert pickle.loads(pickle.dumps(SKIPPED)) is SKIPPED


def test_skipped_repr():
    assert repr(SKIPPED) == "SKIPPED"


@pytest.mark.parametrize("executor_cls", EXECUTOR_CLASSES)
def test_map_preserves_input_order(executor_cls):
    executor = make_executor(executor_cls, max_workers=3)
    fn = functools.partial(nodes_lib.delayed_double, delay=0.01)

    assert executor.map(fn, [3, 1, 2]) == [6, 2, 4]


@pytest.mark.parametrize("executor_cls", EXECUTOR_CLASSES)
def test_map_empty_input_returns_empty_list(executor_cls):
    executor = make_executor(executor_cls)

    assert executor.map(nodes_lib.identity, []) == []


@pytest.mark.parametrize("executor_cls", EXECUTOR_CLASSES)
def test_map_failure_reports_partition_index(executor_cls):
    executor = make_executor(executor_cls)
    fn = functools.partial(nodes_lib.record_task, fail_at=1)

    with pytest.raises(PartitionError) as excinfo:
        executor.map(fn, [0, 1])

    assert excinfo.value.index == 1
    assert "分区 1" in str(excinfo.value)


def test_serial_executor_runs_in_current_process():
    executor = SerialExecutor()
    fn = functools.partial(nodes_lib.record_task)

    assert executor.map(fn, [0, 1, 2]) == [0, 1, 2]
    assert nodes_lib.TASK_LOG == [0, 1, 2]


def test_thread_executor_stops_dispatch_after_failure():
    executor = ThreadExecutor(max_workers=1)
    fn = functools.partial(nodes_lib.record_task, fail_at=1)

    with pytest.raises(PartitionError):
        executor.map(fn, [0, 1, 2])

    assert nodes_lib.TASK_LOG == [0, 1]


def test_thread_executor_raises_smallest_partition_failure():
    executor = ThreadExecutor(max_workers=2)
    fn = functools.partial(nodes_lib.slow_fail, delay=0.05)

    with pytest.raises(PartitionError) as excinfo:
        executor.map(fn, [0, 1])

    assert excinfo.value.index == 0


def test_thread_executor_shares_static_parameters():
    executor = ThreadExecutor(max_workers=2)
    fn = functools.partial(nodes_lib.scale_partition, factor=3)

    assert executor.map(fn, [[1], [2]]) == [[3], [6]]


def test_process_executor_failure_terminates_in_flight():
    executor = ProcessExecutor(max_workers=2)
    fn = functools.partial(nodes_lib.sleep_or_fail, fail_at=1, sleep=30.0)

    with pytest.raises(PartitionError) as excinfo:
        executor.map(fn, [0, 1])

    assert excinfo.value.index == 1


def test_process_executor_serialization_failure_is_explicit():
    executor = ProcessExecutor(max_workers=1)

    with pytest.raises(PartitionError) as excinfo:
        executor.map(nodes_lib.identity, [[lambda: 1]])

    error = excinfo.value
    assert error.index == 0
    assert "分区 0" in str(error)


def test_parallel_num_parts_contiguous_blocks():
    data = list(range(10))
    parts = parallel(data, num_parts=4)

    assert parts == [[0, 1, 2], [3, 4, 5], [6, 7, 8], [9]]
    assert [item for part in parts for item in part] == data


def test_parallel_n_per_part_blocks():
    assert parallel(list(range(10)), n_per_part=3) == [
        [0, 1, 2],
        [3, 4, 5],
        [6, 7, 8],
        [9],
    ]


def test_parallel_empty_input_returns_no_partitions():
    assert parallel([], num_parts=3) == []


def test_parallel_requires_list_input():
    with pytest.raises(TypeError):
        parallel((1, 2), num_parts=1)


def test_parallel_requires_exactly_one_partition_argument():
    with pytest.raises(ValueError):
        parallel([1, 2])
    with pytest.raises(ValueError):
        parallel([1, 2], num_parts=1, n_per_part=2)


def test_gather_uses_parameter_names_and_keeps_skipped():
    result = gather(rows=[1, SKIPPED])

    assert result == {"_res_": {"rows": [1, SKIPPED]}}
    assert result["_res_"]["rows"][1] is SKIPPED


def test_gather_applies_reducer_to_result_mapping():
    result = gather(reducer=nodes_lib.count_rows, rows=[[1], [2, 3]])

    assert result == {"_res_": 3}
