"""Create the FreshMart Genie space and record a benchmark Q&A transcript as evidence."""
from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.backend import ask_genie  # noqa: E402
from scripts.scrub_outputs import scrub_text  # noqa: E402
from scripts.sqlrun import render_sql, run_sql, split_statements, to_markdown  # noqa: E402

C = os.environ.get("CATALOG", "freshmart")
TABLES = [f"{C}.gold.{t}" for t in ["daily_store_sku", "kpi_daily", "stockout_risk", "replenishment_alerts",
                                     "store_directory", "dim_products", "alert_action_kpis"]]
INSTRUCTIONS = """FreshMart is a 50-store grocery chain. Definitions:
- On-shelf availability (OSA) = 1 - stockout_days / store_sku_days (kpi_daily) or 1 - avg(stockout_flag) (daily_store_sku).
- A stockout is a store-SKU-day with on_hand_eod = 0 (stockout_flag = true).
- Lost sales = est_lost_sales (USD): unmet expected demand x price on stockout days.
- "At risk" items are rows of stockout_risk with at_risk = true; risk_score is a probability 0-1.
- Open alerts live in replenishment_alerts; manager follow-through is in alert_action_kpis.
- "Last week" means the 7 days ending at the latest sale_date in daily_store_sku. Currency is USD.
- region values are exactly Northeast, Southeast, Midwest, West; filter with = (never LIKE, since 'Midwest' contains 'West')."""
QUESTIONS = [
    "Which 10 stores had the highest estimated lost sales in the last 30 days?",
    "What was on-shelf availability by region over the last 7 days?",
    "Which Beverages SKUs in the West region are most at risk of stocking out, and why might that be?",
    "How much revenue is at risk across today's replenishment alerts, by category?",
    "How many alerts have store managers actioned, and what is the average minutes to action?",
    "Do promotions increase the stockout rate? Compare stockout rate on promo vs non-promo days.",
]


def _space(tables: list[str], with_instructions: bool = True) -> str:
    space = {
        "version": 1,
        "config": {"sample_questions": sorted(
            [{"id": uuid.uuid4().hex, "question": [q]} for q in QUESTIONS[:4]], key=lambda x: x["id"])},
        "data_sources": {"tables": sorted([{"identifier": t} for t in tables], key=lambda x: x["identifier"])},
    }
    if with_instructions:
        space["instructions"] = {"text_instructions": [{"id": uuid.uuid4().hex, "content": [INSTRUCTIONS]}]}
    return json.dumps(space)


def create_space(w, warehouse_id: str, tables: list[str], notes: list[str]) -> str:
    kw = dict(title="FreshMart Replenishment",
              description="Ask about stockouts, on-shelf availability, lost sales, and replenishment alerts.")
    try:
        sp = w.genie.create_space(warehouse_id, _space(tables), **kw)
        notes.append("Space created with `w.genie.create_space` and a full `serialized_space` (tables + instructions).")
    except Exception as e:
        notes.append(f"Full serialized_space rejected (`{e}`); retried with tables only, then added instructions via update.")
        sp = w.genie.create_space(warehouse_id, _space(tables, False), **kw)
        w.genie.update_space(sp.space_id, serialized_space=_space(tables))
    return sp.space_id


def main() -> int:
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser()
    ap.add_argument("--space-id", help="reuse an existing space instead of creating one")
    a = ap.parse_args()
    w, wh = WorkspaceClient(), os.environ["DATABRICKS_WAREHOUSE_ID"]
    tables = list(TABLES)
    notes = []
    mv_sql = (ROOT / "scripts/sql/metric_view.sql").read_text()
    errors = []
    for version in ("0.1", "1.1"):
        try:
            sql = render_sql(mv_sql, C).replace("version: 0.1", f"version: {version}")
            for stmt in split_statements(sql):
                run_sql(w, wh, stmt)
            tables.append(f"{C}.gold.store_kpis_metrics")
            notes.append(f"Metric view `gold.store_kpis_metrics` created (YAML version {version}) and added to the space.")
            break
        except Exception as e:
            errors.append(f"version {version}: {e}")
    else:
        notes.append(f"Metric view not created on this workspace (`{'; '.join(errors)}`); space uses tables only.")
    if a.space_id:
        space_id = a.space_id
        w.genie.update_space(space_id, serialized_space=_space(tables))
        notes.append("Space instructions patched via `w.genie.update_space` after reviewing the first run.")
    else:
        space_id = create_space(w, wh, tables, notes)
    (ROOT / ".state").mkdir(exist_ok=True)
    (ROOT / ".state/genie_space_id").write_text(space_id)
    print("genie space:", space_id)

    out = ["# Genie benchmark transcript\n", "Space: `FreshMart Replenishment` over:\n",
           *[f"- `{t}`" for t in tables], "", *notes, ""]
    for i, q in enumerate(QUESTIONS, 1):
        try:
            r = ask_genie(w, space_id, q)
            out += [f"## Q{i}. {q}\n", f"**Genie:** {r['text'] or r['description'] or ''}\n",
                    f"```sql\n{r['sql'] or '-- no SQL returned'}\n```\n",
                    to_markdown(r["columns"], r["rows"], max_rows=10), ""]
        except Exception as e:
            out += [f"## Q{i}. {q}\n", f"**Error:** `{e}`\n"]
        print(f"Q{i} done")
    (ROOT / "evidence/genie_transcript.md").write_text(scrub_text("\n".join(out)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
