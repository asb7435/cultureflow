import ast
import json
import shutil

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

TARGET = (
    ROOT / "tests/test_container_feedback_e2e.py"
)

REPORT = (
    ROOT / "docs/profiling"
    / "container_feedback_e2e_report.json"
)

MARKER = "# CDC Run ID contract V2"


def main():

    source = TARGET.read_text(
        encoding="utf-8"
    )

    previous = json.loads(
        REPORT.read_text(encoding="utf-8")
    )

    backup = (
        ROOT / "data/backups/service"
        / datetime.now().strftime(
            "feedback_run_id_%Y%m%d_%H%M%S_%f"
        )
    )

    backup.mkdir(parents=True)

    shutil.copy2(
        TARGET,
        backup / TARGET.name
    )

    shutil.copy2(
        REPORT,
        backup / REPORT.name
    )

    print("[PASS] Original test and evidence preserved")
    print("BACKUP:", backup)

    if MARKER in source:

        print("[SKIP] Run ID correction already applied")
        return

    tree = ast.parse(source)

    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
    }

    function = functions["run_cdc"]

    assignments = [
        node for node in function.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name)
            and target.id == "run_id"
            for target in node.targets
        )
    ]

    assert len(assignments) == 1

    assignment = assignments[0]

    old = ast.get_source_segment(
        source, assignment
    )

    assert "manual__feedback_" in old

    replacement = '''    # CDC Run ID contract V2

    run_id = (
        "manual__"
        + datetime.now(
            ZoneInfo("UTC")
        ).isoformat(timespec="microseconds")
    )

    assert datetime.fromisoformat(
        run_id[len("manual__"):]
    ).tzinfo is not None
'''

    lines = source.splitlines(
        keepends=True
    )

    lines[
        assignment.lineno - 1:
        assignment.end_lineno
    ] = [replacement]

    updated = "".join(lines)

    compile(
        updated, str(TARGET), "exec"
    )

    updated_tree = ast.parse(updated)

    before = {
        node.name: ast.dump(node)
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name != "run_cdc"
    }

    after = {
        node.name: ast.dump(node)
        for node in updated_tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name != "run_cdc"
    }

    assert before == after

    temporary = TARGET.with_suffix(
        ".py.tmp"
    )

    temporary.write_text(
        updated,
        encoding="utf-8"
    )

    temporary.chmod(
        TARGET.stat().st_mode & 0o777
    )

    temporary.replace(TARGET)

    print("[PASS] Run ID contract corrected")
    print("[PASS] Other test functions preserved")


if __name__ == "__main__":
    main()
