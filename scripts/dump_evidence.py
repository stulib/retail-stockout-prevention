"""Dump run evidence (pipeline events, DQ, table counts, lineage, MLflow) as Markdown."""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.scrub_outputs import scrub_text  # noqa: E402
from scripts.sqlrun import run_sql, to_markdown  # noqa: E402

EVID = Path("evidence")
C = os.environ.get("CATALOG", "freshmart")
# Tables and views that exist after Tasks 1-12 (pipeline outputs, notebook outputs, app write-back, metric view).
TABLES = [f"{C}.{t}" for t in [
    "bronze.pos_sales", "bronze.inventory", "bronze.shipments", "bronze.weather", "bronze.promotions",
    "bronze.stores", "bronze.products",
    "silver.pos_sales", "silver.inventory", "silver.shipments", "silver.promotions", "silver.weather",
    "silver.stores", "silver.products",
    "gold.daily_store_sku", "gold.stockout_events", "gold.kpi_daily", "gold.dim_products",
    "ml.features_daily", "ml.forecast_daily", "ml.forecast_residual_scale", "ml.risk_inputs",
    "ml.alert_backtest", "ml.alert_candidates",
    "gold.stockout_risk", "gold.replenishment_alerts", "gold.store_directory",
    "gold.alert_actions", "gold.alert_actions_latest", "gold.alert_action_kpis",
    "ops.replenishment_alerts_synced", "gold.store_kpis_metrics"]]
# Metric views reject a bare count(*); count rows at the view's dimension grain instead.
COUNT_SQL = {f"{C}.gold.store_kpis_metrics":
             f"SELECT count(*) FROM (SELECT `Sale Date`, `Region`, `Store` FROM {C}.gold.store_kpis_metrics GROUP BY ALL)"}


def _write(path: Path, text: str) -> None:
    """Write evidence, always masking host, emails, and the real catalog name."""
    path.write_text(scrub_text(text))


def section(w, wh, title, sql):
    try:
        cols, rows = run_sql(w, wh, sql)
        body = to_markdown(cols, rows, max_rows=100)
    except Exception as e:  # record failures as evidence rather than hiding them
        body = f"**Query failed:** `{e}`"
    return f"## {title}\n\n```sql\n{sql.strip()}\n```\n\n{body}\n"


def pipeline(w, wh, pipeline_id):
    flows = section(w, wh, "Completed flows and output rows", f"""
SELECT timestamp, origin.flow_name AS flow, details:flow_progress.status AS status,
       details:flow_progress.metrics.num_output_rows AS output_rows
FROM event_log('{pipeline_id}')
WHERE event_type = 'flow_progress' AND details:flow_progress.status = 'COMPLETED'
ORDER BY timestamp""")
    updates = section(w, wh, "Pipeline updates", f"""
SELECT timestamp, details:update_progress.state AS state
FROM event_log('{pipeline_id}') WHERE event_type = 'update_progress' ORDER BY timestamp""")
    _write(EVID / "pipeline_events.md", f"# Lakeflow pipeline event log\n\n{updates}\n{flows}")
    dq = section(w, wh, "Expectation results", f"""
SELECT flow, e.name AS expectation, sum(e.passed_records) AS passed, sum(e.failed_records) AS failed
FROM (
  SELECT origin.flow_name AS flow,
         explode(from_json(details:flow_progress.data_quality.expectations,
           'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
  FROM event_log('{pipeline_id}') WHERE event_type = 'flow_progress')
GROUP BY ALL ORDER BY flow, expectation""")
    dedupe = section(w, wh, "Bronze vs silver row counts (drops + dedupe)", f"""
SELECT 'pos_sales' AS feed, (SELECT count(*) FROM {C}.bronze.pos_sales) AS bronze_rows,
       (SELECT count(*) FROM {C}.silver.pos_sales) AS silver_rows
UNION ALL
SELECT 'inventory', (SELECT count(*) FROM {C}.bronze.inventory), (SELECT count(*) FROM {C}.silver.inventory)""")
    _write(EVID / "dq_expectations.md", f"# Data quality evidence\n\n{dq}\n{dedupe}")


def tables(w, wh):
    # One query per table so a single unreadable object is recorded without hiding the other counts.
    lines = ["| table_name | row_count |", "|---|---|"]
    for t in TABLES:
        try:
            _, rows = run_sql(w, wh, COUNT_SQL.get(t, f"SELECT count(*) FROM {t}"))
            n = rows[0][0]
        except Exception as e:
            n = f"query failed: `{str(e)[:160]}`"
        lines.append(f"| {t} | {n} |")
    note = ("Counts run as the evidence user on the SQL warehouse; `gold.stockout_risk` is row-filtered by region "
            "(see notebook 03), and `gold.store_kpis_metrics` is counted at its (date, region, store) grain.\n\n")
    _write(EVID / "table_row_counts.md", "# Table row counts\n\n" + note + "\n".join(lines) + "\n")


def lineage(w, wh):
    _write(EVID / "uc_lineage.md", "# Unity Catalog lineage (system.access.table_lineage)\n\n" + section(
        w, wh, "Table-level lineage edges", f"""
SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS last_seen
FROM system.access.table_lineage
WHERE (source_table_catalog = '{C}' OR target_table_catalog = '{C}')
  AND source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
GROUP BY ALL ORDER BY target_table_full_name"""))


def mlflow_markdown(name: str, versions: list[dict]) -> str:
    """Version table (contiguous rows) followed by one metrics/params section per version."""
    lines = [f"# MLflow / UC model evidence\n\nModel: `{name}`\n", "| version | run_id | aliases | status |",
             "|---|---|---|---|"]
    lines += [f"| {v['version']} | {v['run_id']} | {','.join(v['aliases'])} | {v['status']} |" for v in versions]
    lines.append("")
    for v in versions:
        lines += [f"### Version {v['version']} (run `{v['run_id']}`)\n", f"metrics: `{v['metrics']}`\n",
                  f"params: `{v['params']}`\n"]
    return "\n".join(lines)


def mlflow_dump(_w, _wh):
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri("databricks")  # runs live in the workspace, not the local mlflow.db
    mlflow.set_registry_uri("databricks-uc")
    c = MlflowClient()
    name = f"{C}.ml.demand_forecast"
    versions = []
    for v in c.search_model_versions(f"name='{name}'"):
        mv, run = c.get_model_version(name, v.version), c.get_run(v.run_id)
        versions.append({"version": v.version, "run_id": v.run_id, "aliases": list(mv.aliases or []),
                         "status": v.status, "metrics": run.data.metrics, "params": run.data.params})
    _write(EVID / "mlflow_run.md", mlflow_markdown(name, versions))


def main() -> int:
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["pipeline", "tables", "lineage", "mlflow"])
    ap.add_argument("--pipeline-id")
    a = ap.parse_args()
    w, wh = WorkspaceClient(), os.environ["DATABRICKS_WAREHOUSE_ID"]
    EVID.mkdir(exist_ok=True)
    {"pipeline": lambda: pipeline(w, wh, a.pipeline_id), "tables": lambda: tables(w, wh),
     "lineage": lambda: lineage(w, wh), "mlflow": lambda: mlflow_dump(w, wh)}[a.what]()
    print(f"wrote evidence for {a.what}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
