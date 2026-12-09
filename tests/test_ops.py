"""con_dag.ops 内置算子测试。"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest
from jsonpath_ng.exceptions import JsonPathParserError
from omegaconf import OmegaConf

import con_dag
from con_dag import NodeExecutionError, Workflow
from con_dag.ops import (
    cli_args,
    concat_lists,
    echo,
    jsonpath,
    jsonpath_all,
    load_json,
    load_text,
    load_yaml,
    merge_dicts,
    pack,
    save_json,
    save_text,
    save_yaml,
)


# ---------------------------------------------------------------------------
# 读取算子
# ---------------------------------------------------------------------------


def test_load_yaml_keeps_interpolation_by_default(tmp_path: Path):
    path = tmp_path / "data.yaml"
    path.write_text("name: ${env.name}\n", encoding="utf-8")

    assert load_yaml(path) == {"_res_": {"name": "${env.name}"}}


def test_load_yaml_resolves_interpolation_when_requested(tmp_path: Path):
    path = tmp_path / "data.yaml"
    path.write_text(
        """
defaults:
  lr: 0.1
train:
  lr: ${defaults.lr}
""",
        encoding="utf-8",
    )

    result = load_yaml(path, resolve=True)

    assert result == {"_res_": {"defaults": {"lr": 0.1}, "train": {"lr": 0.1}}}


def test_load_json_object_wrapped_in_envelope(tmp_path: Path):
    path = tmp_path / "data.json"
    path.write_text('{"rows": 3}', encoding="utf-8")

    assert load_json(path) == {"_res_": {"rows": 3}}


def test_load_json_top_level_array_returned_directly(tmp_path: Path):
    path = tmp_path / "data.json"
    path.write_text("[1, 2, 3]", encoding="utf-8")

    assert load_json(path) == [1, 2, 3]


def test_load_text_returns_bare_string(tmp_path: Path):
    path = tmp_path / "notes.txt"
    path.write_text("hello", encoding="utf-8")

    assert load_text(path) == "hello"


def test_relative_path_uses_base_dir(tmp_path: Path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "a.json").write_text('{"ok": true}', encoding="utf-8")

    assert load_json("data/a.json", base_dir=tmp_path) == {"_res_": {"ok": True}}


def test_absolute_path_ignores_base_dir(tmp_path: Path):
    path = tmp_path / "notes.txt"
    path.write_text("absolute", encoding="utf-8")

    assert load_text(path, base_dir="/definitely/not/here") == "absolute"


# ---------------------------------------------------------------------------
# JSONPath 算子
# ---------------------------------------------------------------------------


def test_jsonpath_nested_value():
    data = {"a": {"b": [{"c": 7}]}}

    assert jsonpath(data, "$.a.b[0].c") == 7


def test_jsonpath_bracket_key_with_dot():
    data = {"train.loss": 0.3}

    assert jsonpath(data, "$['train.loss']") == 0.3


def test_jsonpath_missing_uses_default():
    assert jsonpath({"a": {}}, "$.a.missing", default="fallback") == "fallback"


def test_jsonpath_missing_without_default_raises_key_error():
    with pytest.raises(KeyError) as excinfo:
        jsonpath({"a": {}}, "$.a.missing")

    assert "$.a.missing" in str(excinfo.value)


def test_jsonpath_multiple_matches_raises_value_error():
    data = {"items": [{"id": 1}, {"id": 2}]}

    with pytest.raises(ValueError) as excinfo:
        jsonpath(data, "$.items[*].id")

    assert "jsonpath_all" in str(excinfo.value)


def test_jsonpath_all_returns_all_matches():
    data = {"items": [{"id": 1}, {"id": 2}]}

    assert jsonpath_all(data, "$.items[*].id") == [1, 2]


def test_jsonpath_all_filter():
    data = {"items": [{"id": 1, "price": 5}, {"id": 2, "price": 20}]}

    assert jsonpath_all(data, "$.items[?(@.price > 10)].id") == [2]


def test_jsonpath_all_zero_matches_returns_empty_list():
    assert jsonpath_all({"a": {}}, "$.missing[*]") == []


def test_jsonpath_selected_mapping_wrapped_in_envelope():
    data = {"a": {"b": 1, "_stop_": False}}

    assert jsonpath(data, "$.a") == {"_res_": {"b": 1, "_stop_": False}}


def test_jsonpath_invalid_expression_raises_parser_error():
    with pytest.raises(JsonPathParserError):
        jsonpath({"a": 1}, "$[?(@.x >")


# ---------------------------------------------------------------------------
# 结构 / 数据结构算子
# ---------------------------------------------------------------------------


def test_pack_builds_envelope():
    assert pack(a=1, b=2) == {"_res_": {"a": 1, "b": 2}}


def test_merge_dicts_later_wins():
    assert merge_dicts(base={"a": 1}, override={"a": 2}) == {"_res_": {"a": 2}}


def test_merge_dicts_follows_keyword_order():
    result = merge_dicts(first={"x": 1}, second={"x": 2, "y": 3}, third={"y": 4})

    assert result == {"_res_": {"x": 2, "y": 4}}


def test_merge_dicts_zero_inputs():
    assert merge_dicts() == {"_res_": {}}


def test_merge_dicts_rejects_non_mapping():
    with pytest.raises(TypeError):
        merge_dicts(base=[1, 2])


def test_merge_dicts_does_not_mutate_inputs():
    left = {"a": 1}
    right = {"b": 2}

    result = merge_dicts(base=left, override=right)

    assert result == {"_res_": {"a": 1, "b": 2}}
    assert left == {"a": 1}
    assert right == {"b": 2}
    assert result["_res_"] is not left


def test_concat_lists_concatenates_in_order():
    assert concat_lists(first=[1, 2], second=[3, 4]) == [1, 2, 3, 4]


def test_concat_lists_zero_inputs():
    assert concat_lists() == []


@pytest.mark.parametrize("bad", ["abc", b"abc", 3, {"a": 1}])
def test_concat_lists_rejects_non_sequence(bad):
    with pytest.raises(TypeError):
        concat_lists(items=bad)


def test_concat_lists_does_not_mutate_inputs():
    first = [1, 2]
    second = [3]

    result = concat_lists(first=first, second=second)

    assert result == [1, 2, 3]
    assert first == [1, 2]
    assert second == [3]


# ---------------------------------------------------------------------------
# cli_args
# ---------------------------------------------------------------------------


def test_cli_args_typed_conversion():
    result = cli_args(["--lr=0.1", "--epochs", "3", "--debug"], typed=True)

    assert result == {"_res_": {"lr": 0.1, "epochs": 3, "debug": True}}


def test_cli_args_keeps_strings_by_default():
    result = cli_args(["--zip=00123", "--lr=0.1"])

    assert result == {"_res_": {"zip": "00123", "lr": "0.1"}}


def test_cli_args_ignores_positional_arguments():
    assert cli_args(["workflow.yaml", "--name", "demo"]) == {
        "_res_": {"name": "demo"}
    }


def test_cli_args_prefix_filter_strips_prefix():
    result = cli_args(["--wf.lr=0.1", "--other=1"], typed=True, prefix="wf.")

    assert result == {"_res_": {"lr": 0.1}}


def test_cli_args_duplicate_key_last_wins():
    assert cli_args(["--x=1", "--x=2"], typed=True) == {"_res_": {"x": 2}}


def test_cli_args_defaults_to_sys_argv(monkeypatch):
    monkeypatch.setattr("sys.argv", ["prog", "--flag"])

    assert cli_args() == {"_res_": {"flag": True}}


# ---------------------------------------------------------------------------
# 输出与调试算子
# ---------------------------------------------------------------------------


def test_save_yaml_writes_file_and_returns_absolute_path(tmp_path: Path):
    returned = save_yaml({"a": 1}, "out.yaml", base_dir=tmp_path)

    expected = str((tmp_path / "out.yaml").resolve())
    assert returned == expected
    assert OmegaConf.load(expected)["a"] == 1


def test_save_json_preserves_non_ascii(tmp_path: Path):
    returned = save_json({"名称": "测试"}, "out.json", base_dir=tmp_path)

    expected = str((tmp_path / "out.json").resolve())
    assert returned == expected
    text = Path(expected).read_text(encoding="utf-8")
    assert "名称" in text
    assert "测试" in text
    assert json.loads(text) == {"名称": "测试"}


def test_save_text_writes_file_and_returns_absolute_path(tmp_path: Path):
    returned = save_text("hello", "out.txt", base_dir=tmp_path)

    expected = str((tmp_path / "out.txt").resolve())
    assert returned == expected
    assert Path(expected).read_text(encoding="utf-8") == "hello"


def test_save_text_missing_parent_raises(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        save_text("x", "missing-dir/out.txt", base_dir=tmp_path)


def test_echo_returns_value_and_logs(caplog):
    with caplog.at_level(logging.INFO, logger="con_dag"):
        result = echo(42, label="mid")

    assert result == 42
    messages = [record.message for record in caplog.records]
    assert any("mid" in message and "42" in message for message in messages)


# ---------------------------------------------------------------------------
# 与执行引擎集成
# ---------------------------------------------------------------------------


def test_ops_load_text_uses_injected_base_dir(write_yaml, tmp_path: Path):
    (tmp_path / "note.txt").write_text("hello", encoding="utf-8")
    path = write_yaml(
        """
nodes:
  text:
    _target_: con_dag.ops.load_text
    path: note.txt
outputs: [text]
"""
    )

    assert Workflow.load(path, base_dir=tmp_path).run() == {"text": "hello"}


def test_pack_node_not_injected_with_base_dir(write_yaml, tmp_path: Path):
    path = write_yaml(
        """
nodes:
  bundle:
    _target_: con_dag.ops.pack
    a: 1
    b: 2
"""
    )

    wf = Workflow.load(path, base_dir=tmp_path)

    assert "base_dir" not in wf.nodes["bundle"].static_kwargs
    assert wf.run()["bundle"] == {"a": 1, "b": 2}


def test_ops_file_error_wrapped_with_node_name(write_yaml, tmp_path: Path):
    path = write_yaml(
        """
nodes:
  bad:
    _target_: con_dag.ops.load_text
    path: missing.txt
"""
    )

    with pytest.raises(NodeExecutionError) as excinfo:
        Workflow.load(path, base_dir=tmp_path).run()

    assert "bad" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, FileNotFoundError)


def test_ops_jsonpath_no_match_wrapped(write_yaml):
    path = write_yaml(
        """
nodes:
  pick:
    _target_: con_dag.ops.jsonpath
    data:
      a: {}
    expr: $.a.missing
"""
    )

    with pytest.raises(NodeExecutionError) as excinfo:
        con_dag.run(path)

    assert isinstance(excinfo.value.__cause__, KeyError)


def test_ops_merge_type_error_wrapped(write_yaml):
    path = write_yaml(
        """
nodes:
  merged:
    _target_: con_dag.ops.merge_dicts
    base: [1, 2]
"""
    )

    with pytest.raises(NodeExecutionError) as excinfo:
        con_dag.run(path)

    assert isinstance(excinfo.value.__cause__, TypeError)
