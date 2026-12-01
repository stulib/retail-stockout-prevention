"""Record app deployment status and exercise the same backend calls the app makes (run locally as the user)."""
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app import backend  # noqa: E402
from scripts.scrub_outputs import scrub_text  # noqa: E402

from databricks.sdk import WorkspaceClient  # noqa: E402

APP_NAME = "freshmart-replenishment"
SMOKE_ACTOR = "smoke.test@freshmart.example"


def main() -> int:
    w = WorkspaceClient()
    app = w.apps.get(APP_NAME)
    dep = app.active_deployment
    out = ["# Databricks App evidence\n",
           f"- name: `{app.name}`",
           f"- app status: `{app.app_status.state.value if app.app_status else None}` — "
           f"{app.app_status.message if app.app_status else ''}",
           f"- compute status: `{app.compute_status.state.value if app.compute_status else None}`",
           f"- active deployment: `{dep.deployment_id if dep else None}` "
           f"({dep.status.state.value if dep and dep.status else None})",
           f"- resources: {[r.name for r in (app.resources or [])]}",
           f"- user API scopes (OBO): {app.effective_user_api_scopes or []}", ""]
    conn = backend.connect_lakebase(w, "freshmart-lb", "freshmart")
    t0 = time.perf_counter()
    rows = backend.load_alerts(conn, region="West", category="Beverages")
    ms = (time.perf_counter() - t0) * 1000
    out += [f"## Alert queue query (West / Beverages): {len(rows)} rows in {ms:.0f} ms\n"]
    for r in rows[:3]:
        out.append(f"- `{r['alert_id']}` {r['product_name']} @ {r['store_name']}: risk {float(r['risk_score']):.2f}, "
                   f"order {r['suggested_order_qty']}, last action {r['last_action']}\n  > {r['llm_explanation']}")
    # 3c: remove leftovers from earlier smoke runs so KPIs reflect store-manager actions only
    with conn.cursor() as cur:
        cur.execute("DELETE FROM app.alert_actions WHERE actor = %s RETURNING action_id, alert_id, action",
                    (SMOKE_ACTOR,))
        stale = sorted(cur.fetchall())
    out.append("## Pre-run cleanup of earlier smoke rows\n\n"
               f"Deleted {len(stale)} row(s) with actor `{SMOKE_ACTOR}`: {[tuple(r) for r in stale]}\n")
    baseline = backend.kpis(backend.load_alerts(conn))
    out.append(f"## KPI header (baseline)\n\n`{baseline}`\n")
    if len(rows) >= 2:
        inserted = []
        try:
            a_id, b_id = rows[0]["alert_id"], rows[1]["alert_id"]
            adj_qty = int(rows[1]["suggested_order_qty"]) + 12
            inserted.append(backend.record_action(conn, a_id, "approve", SMOKE_ACTOR, note="smoke"))
            inserted.append(backend.record_action(conn, b_id, "adjust", SMOKE_ACTOR, adjusted_qty=adj_qty,
                                                  note="smoke"))
            now = {r["alert_id"]: r for r in backend.load_alerts(conn, region="West", category="Beverages")}
            a, b = now[a_id], now[b_id]
            assert a["last_action"] == "approve", a["last_action"]
            assert b["last_action"] == "adjust" and int(b["last_qty"]) == adj_qty, (b["last_action"], b["last_qty"])
            during = backend.kpis(backend.load_alerts(conn))
            out += ["## Write-back\n",
                    f"- approve `{a_id}` → action_id {inserted[0]}; re-read last_action = `{a['last_action']}`",
                    f"- adjust `{b_id}` qty {adj_qty} (suggested {rows[1]['suggested_order_qty']}) → action_id "
                    f"{inserted[1]}; re-read last_action = `{b['last_action']}`, last_qty = `{b['last_qty']}`",
                    f"- KPI header after write-back: `{during}`\n"]
        finally:
            with conn.cursor() as cur:  # 3b: remove exactly what this run inserted
                cur.execute("DELETE FROM app.alert_actions WHERE action_id = ANY(%s) AND actor = %s "
                            "RETURNING action_id", (inserted, SMOKE_ACTOR))
                deleted = sorted(r[0] for r in cur.fetchall())
        after = backend.kpis(backend.load_alerts(conn))
        out += ["## Smoke cleanup\n", f"- inserted action_ids: {sorted(inserted)}",
                f"- deleted action_ids (scoped to actor `{SMOKE_ACTOR}`): {deleted}",
                f"- KPI header after cleanup: `{after}` (matches baseline: {after == baseline})\n"]
    conn.close()
    space = (ROOT / ".state/genie_space_id").read_text().strip()
    t0 = time.perf_counter()
    ans = backend.ask_genie(w, space, "Which 5 West stores have the most Beverages replenishment alerts?")
    gs = time.perf_counter() - t0
    out += [f"## Ask FreshMart (Genie, as the deploying user, {gs:.0f} s)\n",
            f"**Answer:** {ans['text'] or ans['description']}\n",
            f"```sql\n{ans['sql']}\n```\n", f"rows: `{ans['rows'][:5]}`\n"]
    text = scrub_text("\n".join(out))
    (ROOT / "evidence/app_api_responses.md").write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
