"""workflow-config：构建期基准目录解析与注入。"""

from __future__ import annotations

import logging
from pathlib import Path

import nodes_lib
from con_dag import Workflow


def test_explicit_base_dir_injected(write_yaml, tmp_path: Path):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.report_base_dir
"""
    )
    work = tmp_path / "work"

    wf = Workflow.load(path, base_dir=work)

    expected = str(work.expanduser().resolve())
    assert wf.nodes["a"].static_kwargs["base_dir"] == expected
    assert wf.run()["a"] == expected


def test_default_base_dir_is_cwd(write_yaml):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.report_base_dir
"""
    )

    wf = Workflow.load(path)

    assert wf.nodes["a"].static_kwargs["base_dir"] == str(Path.cwd())


def test_yaml_static_override_wins(write_yaml, tmp_path: Path, caplog):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.report_base_dir
    base_dir: /data
"""
    )

    with caplog.at_level(logging.DEBUG, logger="con_dag"):
        wf = Workflow.load(path, base_dir=tmp_path / "work")

    assert wf.nodes["a"].static_kwargs["base_dir"] == "/data"
    assert wf.run()["a"] == "/data"
    assert not any("注入 base_dir" in record.message for record in caplog.records)


def test_kwargs_node_not_injected(write_yaml, tmp_path: Path):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.collect
    foo: 1
"""
    )

    wf = Workflow.load(path, base_dir=tmp_path / "work")

    assert wf.nodes["a"].static_kwargs == {"foo": 1}
    assert wf.run()["a"] == {"foo": 1}


def test_top_level_yaml_field_ignored(write_yaml, tmp_path: Path):
    path = write_yaml(
        """
base_dir: /other
nodes:
  a:
    _target_: nodes_lib.report_base_dir
"""
    )
    work = tmp_path / "work"

    wf = Workflow.load(path, base_dir=work)

    expected = str(work.expanduser().resolve())
    assert wf.nodes["a"].static_kwargs["base_dir"] == expected
    assert wf.run()["a"] == expected


def test_unreadable_signature_skips_injection(write_yaml, tmp_path: Path):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.UNREADABLE
    value: 1
"""
    )

    wf = Workflow.load(path, base_dir=tmp_path / "work")

    assert wf.nodes["a"].static_kwargs == {"value": 1}


def test_injection_logs_debug(write_yaml, tmp_path: Path, caplog):
    path = write_yaml(
        """
nodes:
  a:
    _target_: nodes_lib.report_base_dir
"""
    )
    work = tmp_path / "work"
    expected = str(work.expanduser().resolve())

    with caplog.at_level(logging.DEBUG, logger="con_dag"):
        Workflow.load(path, base_dir=work)

    messages = [record.message for record in caplog.records]
    assert any("'a'" in message and expected in message for message in messages)
