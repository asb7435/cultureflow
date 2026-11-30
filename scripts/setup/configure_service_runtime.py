import ast
import shutil
import hashlib

from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

TARGET = ROOT / "src/rag/trino_retriever.py"

BACKUP_DIR = ROOT / "data/backups/service"

MARKER = "# Runtime endpoint resolution"


def checksum(content):

    return hashlib.sha256(
        content.encode("utf-8")
    ).hexdigest()


def main():

    source = TARGET.read_text(encoding="utf-8")

    tree = ast.parse(source)

    if MARKER in source:

        print("[SKIP] Runtime configuration already applied")
        return

    classes = [
        node for node in tree.body
        if isinstance(node, ast.ClassDef)
        and node.name == "TrinoRetriever"
    ]

    assert len(classes) == 1

    methods = [
        node for node in classes[0].body
        if isinstance(node, ast.FunctionDef)
        and node.name == "__init__"
    ]

    assert len(methods) == 1

    method = methods[0]

    arguments = method.args.args

    names = [
        item.arg for item in arguments
    ]

    assert "host" in names
    assert "port" in names

    defaults = method.args.defaults

    default_names = names[
        len(names) - len(defaults):
    ]

    default_mapping = dict(
        zip(default_names, defaults)
    )

    assert "host" in default_mapping
    assert "port" in default_mapping

    assert ast.literal_eval(
        default_mapping["host"]
    ) == "127.0.0.1"

    assert ast.literal_eval(
        default_mapping["port"]
    ) == 18080

    # Keep all original constructor statements.
    # Change only the host and port defaults.

    lines = source.splitlines(keepends=True)

    def replace_default(node):

        assert node.lineno == node.end_lineno

        index = node.lineno - 1

        line = lines[index]

        lines[index] = (
            line[:node.col_offset]
            + "None"
            + line[node.end_col_offset:]
        )

    for node in sorted(
        [
            default_mapping["host"],
            default_mapping["port"]
        ],
        key=lambda item: (
            item.lineno,
            item.col_offset
        ),
        reverse=True
    ):

        replace_default(node)

    first = method.body[0]

    has_docstring = (
        isinstance(first, ast.Expr)
        and isinstance(first.value, ast.Constant)
        and isinstance(first.value.value, str)
    )

    insert_index = (
        first.end_lineno
        if has_docstring
        else first.lineno - 1
    )

    indent = " " * first.col_offset

    injected = [
        MARKER,
        "import os",
        "",
        "if host is None:",
        "    host = os.environ.get(",
        '        "CULTUREFLOW_TRINO_HOST",',
        '        "127.0.0.1"',
        "    )",
        "",
        "if port is None:",
        "    port = os.environ.get(",
        '        "CULTUREFLOW_TRINO_PORT",',
        '        "18080"',
        "    )",
        "",
        "if not isinstance(host, str) or not host.strip():",
        '    raise ValueError("INVALID_TRINO_HOST")',
        "",
        "host = host.strip()",
        "",
        "if isinstance(port, bool):",
        '    raise ValueError("INVALID_TRINO_PORT")',
        "",
        "port = int(port)",
        "",
        "if not 1 <= port <= 65535:",
        '    raise ValueError("INVALID_TRINO_PORT")',
        ""
    ]

    lines[insert_index:insert_index] = [
        indent + line + "\n"
        if line else "\n"
        for line in injected
    ]

    updated = "".join(lines)

    compile(
        updated,
        str(TARGET),
        "exec"
    )

    new_tree = ast.parse(updated)

    new_class = next(
        node for node in new_tree.body
        if isinstance(node, ast.ClassDef)
        and node.name == "TrinoRetriever"
    )

    original_methods = {
        node.name: ast.dump(node)
        for node in classes[0].body
        if isinstance(node, ast.FunctionDef)
        and node.name != "__init__"
    }

    updated_methods = {
        node.name: ast.dump(node)
        for node in new_class.body
        if isinstance(node, ast.FunctionDef)
        and node.name != "__init__"
    }

    assert original_methods == updated_methods

    BACKUP_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    stamp = datetime.now().strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    backup = (
        BACKUP_DIR
        / f"trino_retriever_{stamp}.py"
    )

    shutil.copy2(TARGET, backup)

    assert checksum(
        backup.read_text(encoding="utf-8")
    ) == checksum(source)

    temporary = TARGET.with_suffix(
        ".py.runtime.tmp"
    )

    temporary.write_text(
        updated,
        encoding="utf-8"
    )

    temporary.chmod(
        TARGET.stat().st_mode & 0o777
    )

    temporary.replace(TARGET)

    print("[PASS] Original source backed up")
    print("[PASS] Constructor runtime configuration")
    print("[PASS] Other retrieval methods preserved")
    print("BACKUP:", backup)

    print("[SUCCESS] Runtime configuration applied")


if __name__ == "__main__":

    main()
