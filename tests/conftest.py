"""pytest 共享 fixture：写入临时 YAML 并重置节点库记录。"""

from __future__ import annotations

from pathlib import Path

import pytest

import nodes_lib


@pytest.fixture(autouse=True)
def reset_nodes_lib():
    nodes_lib.CALLS.clear()
    nodes_lib.EXEC_ORDER.clear()
    nodes_lib.FAIL_CALLS.clear()
    nodes_lib.STOP_CALLS.clear()
    nodes_lib.RETURNED_MAPPINGS.clear()
    nodes_lib.STOP_ARGS.clear()
    nodes_lib.BUCKETS.clear()
    nodes_lib.TASK_LOG.clear()
    nodes_lib.Multiplier.constructed = 0
    nodes_lib.Box.constructed = 0
    yield


@pytest.fixture
def write_yaml(tmp_path: Path):
    def _write(text: str, filename: str = "workflow.yaml") -> Path:
        path = tmp_path / filename
        path.write_text(text, encoding="utf-8")
        return path

    return _write
