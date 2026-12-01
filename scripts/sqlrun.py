"""Run SQL files/statements on a Databricks SQL warehouse and render results as Markdown."""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path


def split_statements(sql: str) -> list[str]:
    stmts, buf, in_dollar = [], [], False
    for line in sql.splitlines():
        if not in_dollar and line.strip().startswith("--"):
            continue
        if line.count("$$") % 2 == 1:
            in_dollar = not in_dollar
        buf.append(line)
        if not in_dollar and line.rstrip().endswith(";"):
            stmt = "\n".join(buf).strip().rstrip(";").strip()
            if stmt:
                stmts.append(stmt)
            buf = []
    tail = "\n".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def render_sql(sql: str, catalog: str) -> str:
    return sql.replace("{catalog}", catalog)


def run_sql(w, warehouse_id: str, statement: str):
    from databricks.sdk.service.sql import StatementState

    resp = w.statement_execution.execute_statement(statement=statement, warehouse_id=warehouse_id,
                                                   wait_timeout="50s")
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{resp.status.state}: {resp.status.error.message if resp.status.error else ''}")
    cols = [c.name for c in resp.manifest.schema.columns] if resp.manifest and resp.manifest.schema else []
    rows = resp.result.data_array if resp.result and resp.result.data_array else []
    return cols, rows


def to_markdown(cols, rows, max_rows: int = 50) -> str:
    if not cols:
        return "_(no result set)_"
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in rows[:max_rows]:
        lines.append("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    if len(rows) > max_rows:
        lines.append(f"\n_{len(rows) - max_rows} more rows not shown_")
    return "\n".join(lines)


def main() -> int:
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--out")
    a = ap.parse_args()
    w, wh = WorkspaceClient(), os.environ["DATABRICKS_WAREHOUSE_ID"]
    catalog = os.environ.get("CATALOG", "freshmart")
    parts = [f"# SQL run: `{a.file}`\n"]
    for stmt in split_statements(render_sql(Path(a.file).read_text(), catalog)):
        cols, rows = run_sql(w, wh, stmt)
        parts.append(f"```sql\n{stmt}\n```\n\n{to_markdown(cols, rows)}\n")
        print(parts[-1])
    if a.out:
        Path(a.out).write_text("\n".join(parts))
    return 0


if __name__ == "__main__":
    sys.exit(main())
