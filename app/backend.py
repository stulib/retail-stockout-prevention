"""Data access for the FreshMart replenishment app (Lakebase + Genie). UI-free and testable."""
from __future__ import annotations

import os
import uuid

VALID_ACTIONS = {"approve", "adjust", "dismiss"}
# Postgres location of the synced gold alerts: a synced table created in UC schema `ops` of a standard
# catalog lands in the Postgres schema of the same name.
ALERTS_TABLE = "ops.replenishment_alerts_synced"
# priority_score is the alert policy's ranking value chosen in notebook 02 (oriented so DESC = most urgent).

ALERTS_SQL = f"""
SELECT a.alert_id, a.as_of_date, a.store_id, a.store_name, a.region, a.sku, a.product_name,
       a.category, a.on_hand_eod, a.inbound_within_lt, a.forecast_daily, a.days_of_cover,
       a.lead_time_days, a.case_pack, a.risk_score, a.suggested_order_qty, a.revenue_at_risk,
       a.priority_score, a.llm_explanation, l.action AS last_action, l.adjusted_qty AS last_qty, l.acted_at
FROM {ALERTS_TABLE} a
LEFT JOIN LATERAL (
    SELECT x.action, x.adjusted_qty, x.acted_at FROM app.alert_actions x
    WHERE x.alert_id = a.alert_id
    ORDER BY x.acted_at DESC, x.action_id DESC LIMIT 1
) l ON true
"""


def build_alerts_query(region=None, store_id=None, category=None) -> tuple[str, list]:
    clauses, params = [], []
    for col, val in (("a.region", region), ("a.store_id", store_id), ("a.category", category)):
        if val:
            clauses.append(f"{col} = %s")
            params.append(val)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return ALERTS_SQL + where + " ORDER BY a.priority_score DESC, a.alert_id", params


def load_alerts(conn, region=None, store_id=None, category=None) -> list[dict]:
    sql, params = build_alerts_query(region, store_id, category)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def validate_action(action, adjusted_qty) -> None:
    if action not in VALID_ACTIONS:
        raise ValueError(f"action must be one of {sorted(VALID_ACTIONS)}")
    if action == "adjust" and (adjusted_qty is None or int(adjusted_qty) <= 0):
        raise ValueError("adjust requires a positive adjusted_qty")


def record_action(conn, alert_id, action, actor, adjusted_qty=None, note=None) -> int:
    validate_action(action, adjusted_qty)
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO app.alert_actions (alert_id, action, adjusted_qty, actor, note) "
            "VALUES (%s, %s, %s, %s, %s) RETURNING action_id",
            (alert_id, action, int(adjusted_qty) if adjusted_qty is not None else None, actor, note),
        )
        return int(cur.fetchone()[0])


def kpis(rows: list[dict]) -> dict:
    n = len(rows)
    return {
        "at_risk": n,
        "revenue_at_risk": float(sum(float(r.get("revenue_at_risk") or 0) for r in rows)),
        "actioned_pct": (sum(1 for r in rows if r.get("last_action")) / n) if n else 0.0,
    }


def connect_lakebase(w, instance_name: str, dbname: str, user: str | None = None):
    import psycopg

    inst = w.database.get_database_instance(instance_name)
    cred = w.database.generate_database_credential(request_id=str(uuid.uuid4()), instance_names=[instance_name])
    user = user or os.environ.get("PGUSER") or w.current_user.me().user_name
    return psycopg.connect(host=inst.read_write_dns, dbname=dbname, user=user, password=cred.token,
                           sslmode="require", autocommit=True)


def ask_genie(w, space_id: str, question: str) -> dict:
    msg = w.genie.start_conversation_and_wait(space_id, question)
    out = {"text": None, "sql": None, "description": None, "columns": [], "rows": []}
    for att in msg.attachments or []:
        if getattr(att, "text", None) and att.text.content:
            out["text"] = att.text.content
        if getattr(att, "query", None):
            out["sql"], out["description"] = att.query.query, att.query.description
            res = w.genie.get_message_attachment_query_result(space_id, msg.conversation_id, msg.id,
                                                              att.attachment_id)
            sr = res.statement_response
            if sr and sr.manifest and sr.manifest.schema:
                out["columns"] = [c.name for c in sr.manifest.schema.columns]
            if sr and sr.result and sr.result.data_array:
                out["rows"] = sr.result.data_array
    return out
