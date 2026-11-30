import ast
import shutil

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

TARGET = ROOT / "src/rag/query_parser.py"

MARKER = "# Temporal parser V2"


def main():

    source = TARGET.read_text(
        encoding="utf-8"
    )

    if MARKER in source:

        print("[SKIP] Temporal parser V2 already applied")
        return

    tree = ast.parse(source)

    parser_class = next(
        node for node in tree.body
        if isinstance(node, ast.ClassDef)
        and node.name == "QueryParser"
    )

    methods = {
        node.name: node
        for node in parser_class.body
        if isinstance(node, ast.FunctionDef)
    }

    assert "parse_dates" in methods
    assert "detect_unsupported" in methods

    dates = methods["parse_dates"]

    assert [
        argument.arg
        for argument in dates.args.args
    ] == ["self", "query", "today"]

    replacement_dates = '''
    def parse_dates(self, query, today):

        # Temporal parser V2

        from temporal_parser import (
            parse_temporal_dates,
            TemporalParseError
        )

        try:

            return parse_temporal_dates(
                query, today
            )

        except TemporalParseError as error:

            raise QueryParseError(
                str(error)
            ) from error

'''

    # Date expressions are now validated by
    # temporal_parser.py. Remove only obsolete
    # date warnings; preserve all other warnings.

    unsupported = methods["detect_unsupported"]

    date_warning_codes = {
        "KOREAN_DATE_FORMAT_UNSUPPORTED",
        "UNSUPPORTED_DATE_EXPRESSION"
    }

    obsolete_nodes = []

    for node in unsupported.body:

        if not isinstance(node, ast.If):
            continue

        codes = {
            child.value
            for child in ast.walk(node)
            if isinstance(child, ast.Constant)
            and isinstance(child.value, str)
        }

        if codes & date_warning_codes:

            obsolete_nodes.append(node)

    assert len(obsolete_nodes) == 2, (
        "UNEXPECTED_WARNING_STRUCTURE"
    )

    lines = source.splitlines(keepends=True)

    edits = [
        (
            dates.lineno - 1,
            dates.end_lineno,
            replacement_dates.lstrip("\n")
        )
    ]

    edits.extend(
        (
            node.lineno - 1,
            node.end_lineno,
            ""
        )
        for node in obsolete_nodes
    )

    for start, end, content in sorted(
        edits, reverse=True
    ):

        lines[start:end] = (
            [content] if content else []
        )

    updated = "".join(lines)

    compile(updated, str(TARGET), "exec")

    updated_tree = ast.parse(updated)

    updated_class = next(
        node for node in updated_tree.body
        if isinstance(node, ast.ClassDef)
        and node.name == "QueryParser"
    )

    changed = {
        "parse_dates",
        "detect_unsupported"
    }

    original_methods = {
        node.name: ast.dump(node)
        for node in parser_class.body
        if isinstance(node, ast.FunctionDef)
        and node.name not in changed
    }

    updated_methods = {
        node.name: ast.dump(node)
        for node in updated_class.body
        if isinstance(node, ast.FunctionDef)
        and node.name not in changed
    }

    assert original_methods == updated_methods

    backup_dir = (
        ROOT
        / "data/backups/service"
        / datetime.now().strftime(
            "temporal_parser_%Y%m%d_%H%M%S_%f"
        )
    )

    backup_dir.mkdir(
        parents=True
    )

    shutil.copy2(
        TARGET,
        backup_dir / TARGET.name
    )

    temporary = TARGET.with_suffix(
        ".py.temporal.tmp"
    )

    temporary.write_text(
        updated,
        encoding="utf-8"
    )

    temporary.chmod(
        TARGET.stat().st_mode & 0o777
    )

    temporary.replace(TARGET)

    print("[PASS] Original query parser backed up")
    print("[PASS] Temporal parser integration")
    print("[PASS] Non-temporal methods preserved")
    print("BACKUP:", backup_dir)


if __name__ == "__main__":
    main()
