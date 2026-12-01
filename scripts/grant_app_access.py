"""Grant the app's service principal least-privilege Lakebase + UC access, then record the resulting grants.

Postgres (DB `freshmart`, run as the deploying user): read the synced alerts in `ops`, read/insert actions in `app`.
UC: read `<catalog>.gold` (Genie's tables and metric view). The SP joins `supply_chain_admins` so that
service-principal Genie calls (the fallback when no user token is forwarded) see the HQ, unfiltered view.
The SP's Postgres role is created at deploy time by the app's `database` resource.
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.backend import ALERTS_TABLE, connect_lakebase  # noqa: E402
from scripts.scrub_outputs import scrub_text  # noqa: E402
from scripts.sqlrun import run_sql, to_markdown  # noqa: E402

from databricks.sdk import WorkspaceClient  # noqa: E402
from databricks.sdk.service import iam  # noqa: E402

APP_NAME = "freshmart-replenishment"
GROUP = "supply_chain_admins"


def main() -> int:
    w = WorkspaceClient()
    wh = os.environ["DATABRICKS_WAREHOUSE_ID"]
    catalog = os.environ.get("CATALOG", "freshmart")
    app = w.apps.get(APP_NAME)
    sp = app.service_principal_client_id
    print("app service principal:", app.service_principal_name)

    pg_stmts = [f'GRANT USAGE ON SCHEMA app TO "{sp}"',
                f'GRANT SELECT, INSERT ON app.alert_actions TO "{sp}"',
                f'GRANT USAGE, SELECT ON SEQUENCE app.alert_actions_action_id_seq TO "{sp}"',
                f'GRANT USAGE ON SCHEMA ops TO "{sp}"',
                f'GRANT SELECT ON {ALERTS_TABLE} TO "{sp}"']
    conn = connect_lakebase(w, "freshmart-lb", "freshmart")
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (sp,))
        if cur.fetchone() is None:
            raise SystemExit("Postgres role for the app SP does not exist yet; redeploy the app's database resource")
        for stmt in pg_stmts:
            cur.execute(stmt)
            print("pg:", stmt)
        cur.execute("SELECT table_schema, table_name, privilege_type FROM information_schema.role_table_grants "
                    "WHERE grantee = %s ORDER BY 1, 2, 3", (sp,))
        pg_table_grants = cur.fetchall()
        cur.execute("SELECT n.nspname, has_schema_privilege(%s, n.oid, 'USAGE') FROM pg_namespace n "
                    "WHERE n.nspname IN ('app', 'ops', 'public') ORDER BY 1", (sp,))
        pg_schema_usage = cur.fetchall()
        cur.execute("SELECT has_sequence_privilege(%s, 'app.alert_actions_action_id_seq', 'USAGE'), "
                    "has_sequence_privilege(%s, 'app.alert_actions_action_id_seq', 'SELECT'), "
                    "has_sequence_privilege(%s, 'app.alert_actions_action_id_seq', 'UPDATE')", (sp, sp, sp))
        seq = cur.fetchone()
    conn.close()

    uc_stmts = [f"GRANT USE CATALOG ON CATALOG {catalog} TO `{sp}`",
                f"GRANT USE SCHEMA, SELECT ON SCHEMA {catalog}.gold TO `{sp}`"]
    for stmt in uc_stmts:
        run_sql(w, wh, stmt)
        print("uc:", stmt)
    uc_cat = run_sql(w, wh, f"SHOW GRANTS `{sp}` ON CATALOG {catalog}")
    uc_gold = run_sql(w, wh, f"SHOW GRANTS `{sp}` ON SCHEMA {catalog}.gold")

    sp_obj = next(iter(w.service_principals.list(filter=f'applicationId eq "{sp}"')))
    grp = next(iter(w.groups.list(filter=f'displayName eq "{GROUP}"')))
    if not any(m.value == sp_obj.id for m in (w.groups.get(grp.id).members or [])):
        w.groups.patch(grp.id, operations=[iam.Patch(op=iam.PatchOp.ADD, path="members",
                                                     value=[{"value": sp_obj.id}])],
                       schemas=[iam.PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP])
    member = any(m.value == sp_obj.id for m in (w.groups.get(grp.id).members or []))
    print(f"app SP member of {GROUP}: {member}")

    out = ["# App service principal grants (least privilege)\n",
           f"Grantee: the `{APP_NAME}` app's service principal, shown as `<app-sp>`. "
           "Output of `scripts/grant_app_access.py`.\n",
           "## Lakebase Postgres (database `freshmart`)\n", "Statements:\n",
           "```sql\n" + ";\n".join(pg_stmts) + ";\n```\n",
           "`information_schema.role_table_grants` for the grantee:\n",
           to_markdown(["table_schema", "table_name", "privilege_type"], pg_table_grants) + "\n",
           "Schema USAGE (`has_schema_privilege`):\n",
           to_markdown(["schema", "usage"], pg_schema_usage) + "\n",
           "Sequence `app.alert_actions_action_id_seq` (`has_sequence_privilege`):\n",
           to_markdown(["usage", "select", "update"], [seq]) + "\n",
           "No UPDATE or DELETE on `app.alert_actions` and no sequence UPDATE: the app can append actions but "
           "cannot rewrite history. `public` USAGE is Postgres's default grant to PUBLIC; the app holds no "
           "table privileges there.\n",
           "## Unity Catalog\n", "Statements:\n", "```sql\n" + ";\n".join(uc_stmts) + ";\n```\n",
           f"`SHOW GRANTS ... ON CATALOG {catalog}`:\n", to_markdown(*uc_cat) + "\n",
           f"`SHOW GRANTS ... ON SCHEMA {catalog}.gold`:\n", to_markdown(*uc_gold) + "\n",
           "## Group membership\n", f"- member of `{GROUP}`: **{member}** (HQ view for service-principal "
           "Genie calls; user-token Genie calls run as the signed-in user, so the regional row filter on "
           "`gold.stockout_risk` applies; alert, daily and KPI tables are not row-filtered in this prototype)\n"]
    text = "\n".join(out)
    text = text.replace(sp, "<app-sp>").replace(app.service_principal_name or "\0", "<app-sp>")
    text = scrub_text(text)
    (ROOT / "evidence/app_grants.md").write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
