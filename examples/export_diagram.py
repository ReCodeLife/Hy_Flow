"""结构图导出示例：把示例流水线导出为 mermaid 文本，装了 ``[viz]`` 时再渲染 SVG。

在项目根目录执行：

    pixi run -e viz python -m examples.export_diagram

产物 ``examples/pipeline.mmd`` 与 ``examples/pipeline.svg`` 已被 git 忽略。
"""

from __future__ import annotations

from pathlib import Path

import con_dag

EXAMPLES_DIR = Path(__file__).resolve().parent


def main() -> None:
    workflow = con_dag.Workflow.load(EXAMPLES_DIR / "pipeline.yaml")

    print(workflow.to_mermaid())

    mmd_path = workflow.export_diagram(EXAMPLES_DIR / "pipeline.mmd")
    print(f"mermaid 文本: {mmd_path}")

    try:
        svg_path = workflow.export_diagram(EXAMPLES_DIR / "pipeline.svg")
    except con_dag.VizDependencyError as exc:
        print(f"跳过 SVG 渲染: {exc}")
    else:
        print(f"SVG: {svg_path}")


if __name__ == "__main__":
    main()
