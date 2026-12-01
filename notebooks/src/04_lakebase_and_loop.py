# %% [markdown]
# # 04 · Serve alerts from Lakebase and close the loop

# %%
import os, sys
sys.path.insert(0, os.path.abspath(".."))
from src.nb_bootstrap import bootstrap
bootstrap(globals())   # defines spark (local Connect if needed), param(), CATALOG, REPO_ROOT, LOCAL_EVIDENCE

# %%
import re, time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.database import (DatabaseCatalog, NewPipelineSpec, SyncedDatabaseTable,
                                             SyncedTableSchedulingPolicy, SyncedTableSpec, SyncedTableState)
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType
from app import backend
C, INSTANCE, PGDB, OPS = CATALOG, "freshmart-lb", "freshmart", "freshmart_ops"
SYNCED = f"{C}.ops.replenishment_alerts_synced"   # synced table lives in the existing catalog (see below)
# Simulated manager actions (demo plan, duplicate-action and invalid-action checks) are for the local proof run only.
# The scheduled job passes run_demo_actions=false: it syncs, copies real actions to Delta and rebuilds the views.
RUN_DEMO_ACTIONS = param("run_demo_actions", "true").lower() == "true"
DEMO_ACTOR = "demo.store.manager@freshmart.example"
print("simulated manager actions:", "ON" if RUN_DEMO_ACTIONS else "OFF (no demo writes)")
w = WorkspaceClient()
inst = w.database.get_database_instance(INSTANCE)
print("instance:", inst.name, inst.state.value, "| capacity:", inst.capacity, "|", inst.pg_version)

# %% [markdown]
# ## Register the Lakebase database in Unity Catalog?
#
# The ideal design registers Postgres database `freshmart` as a UC *database catalog* so the lakehouse can
# query Lakebase tables directly. That needs `CREATE CATALOG` on the metastore, which this workspace does not
# grant. We try once and show the real error, then fall back: the synced table goes into the existing
# catalog's `ops` schema (a *standard* catalog), targeting instance `freshmart-lb` / database `freshmart`.

# %%
try:
    w.database.get_database_catalog(OPS)
    print("database catalog exists:", OPS)
except Exception:
    try:
        w.database.create_database_catalog(DatabaseCatalog(name=OPS, database_instance_name=INSTANCE,
                                                           database_name=PGDB, create_database_if_not_exists=True))
        print("created database catalog:", OPS)
    except Exception as e:
        msg = re.sub(r"Principal '[^']*'", "Principal '<user>'", str(e).split(" Config:")[0])  # keep the reason, not ids
        print(f"create_database_catalog({OPS!r}) failed -> falling back to a standard-catalog synced table\n  "
              f"{type(e).__name__}: {msg[:300]}")

# %%
# Make sure Postgres database `freshmart` exists (connect to the default DB to create it if needed).
with backend.connect_lakebase(w, INSTANCE, "databricks_postgres") as admin:
    exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (PGDB,)).fetchone()
    if not exists:
        admin.execute(f'CREATE DATABASE "{PGDB}"')
    print("postgres database", PGDB, "already existed" if exists else "created")

# %% [markdown]
# ## Sync gold alerts into Lakebase (snapshot)

# %%
ONLINE = {SyncedTableState.SYNCED_TABLE_ONLINE, SyncedTableState.SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE}
try:
    st = w.database.get_synced_database_table(SYNCED)
    pid = st.data_synchronization_status.pipeline_id
    upd = w.pipelines.start_update(pid, full_refresh=True).update_id
    print("refreshing existing synced table via pipeline update")
    for _ in range(60):
        u = w.pipelines.get_update(pid, upd).update.state.value
        print(time.strftime("%H:%M:%S"), "pipeline update:", u)
        if u in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(20)
    assert u == "COMPLETED", u
except Exception as e:
    if "does not exist" not in str(e) and type(e).__name__ != "NotFound":
        raise
    w.database.create_synced_database_table(SyncedDatabaseTable(
        name=SYNCED, database_instance_name=INSTANCE, logical_database_name=PGDB,
        spec=SyncedTableSpec(source_table_full_name=f"{C}.gold.replenishment_alerts", primary_key_columns=["alert_id"],
                             scheduling_policy=SyncedTableSchedulingPolicy.SNAPSHOT,
                             create_database_objects_if_missing=True,
                             new_pipeline_spec=NewPipelineSpec(storage_catalog=C, storage_schema="ops"))))
    print("created synced table", SYNCED)
for _ in range(60):
    st = w.database.get_synced_database_table(SYNCED)
    state = st.data_synchronization_status.detailed_state
    print(time.strftime("%H:%M:%S"), state.value if state else None)
    if state in ONLINE:
        break
    assert state is None or "FAILED" not in state.value, st.data_synchronization_status.message
    time.sleep(30)
assert state in ONLINE, state
print("target:", st.effective_database_instance_name, "/", st.effective_logical_database_name)

# %% [markdown]
# ## Operational table for manager actions (native Postgres)

# %%
conn = backend.connect_lakebase(w, INSTANCE, PGDB)
with conn.cursor() as cur:
    cur.execute("""SELECT table_schema || '.' || table_name FROM information_schema.tables
                   WHERE table_name = 'replenishment_alerts_synced'""")
    print("synced table in Postgres:", [r[0] for r in cur.fetchall()], "| backend reads", backend.ALERTS_TABLE)
    cur.execute("""CREATE SCHEMA IF NOT EXISTS app;
    CREATE TABLE IF NOT EXISTS app.alert_actions (
      action_id bigserial PRIMARY KEY,
      alert_id text NOT NULL,
      action text NOT NULL CHECK (action IN ('approve','adjust','dismiss')),
      adjusted_qty integer CHECK (adjusted_qty IS NULL OR adjusted_qty > 0),
      actor text NOT NULL,
      note text,
      acted_at timestamptz NOT NULL DEFAULT now());
    CREATE INDEX IF NOT EXISTS alert_actions_alert_idx ON app.alert_actions (alert_id, acted_at DESC);""")
    cur.execute(f"SELECT count(*) FROM {backend.ALERTS_TABLE}")
    n_pg = cur.fetchone()[0]
n_gold = spark.table(f"{C}.gold.replenishment_alerts").count()
print("alerts in Lakebase:", n_pg, "| in gold:", n_gold)
assert n_pg == n_gold

# %% [markdown]
# ## Low-latency reads the app will use

# %%
backend.load_alerts(conn)   # warm the connection once so timings reflect steady-state reads
timings = []
for region in [None, "West", "Northeast"]:
    t0 = time.perf_counter()
    rows = backend.load_alerts(conn, region=region)
    timings.append((region or "all", len(rows), round((time.perf_counter() - t0) * 1000, 1)))
print("region | rows | ms"); [print(t) for t in timings]
for r in backend.load_alerts(conn, region="West")[:3]:
    print({k: r[k] for k in ("alert_id", "product_name", "risk_score", "suggested_order_qty", "last_action")})

# %% [markdown]
# ## Simulated store-manager morning: approve / adjust / dismiss (writes to Lakebase; skipped when RUN_DEMO_ACTIONS is false)

# %%
if RUN_DEMO_ACTIONS:
    actor = DEMO_ACTOR
    # Clear this demo actor's earlier runs so the notebook is re-runnable with the same results.
    conn.execute("DELETE FROM app.alert_actions WHERE actor = %s", (actor,))
    rows = backend.load_alerts(conn)
    plan = [(r["alert_id"], "approve", None) for r in rows[:5]] + \
           [(r["alert_id"], "adjust", int(r["suggested_order_qty"]) + int(r.get("case_pack") or 6)) for r in rows[5:7]] + \
           [(rows[7]["alert_id"], "dismiss", None)]
    ids = [backend.record_action(conn, a, act, actor, q, note="demo run") for a, act, q in plan]
    # Same alert actioned twice: approve, then adjust → the adjust must win.
    dup = rows[8]["alert_id"]
    backend.record_action(conn, dup, "approve", actor)
    time.sleep(1)
    backend.record_action(conn, dup, "adjust", actor, adjusted_qty=48, note="manager override")
    latest = {r["alert_id"]: r for r in backend.load_alerts(conn)}
    assert latest[dup]["last_action"] == "adjust" and latest[dup]["last_qty"] == 48, latest[dup]
    for bad in [("x", "delete", None), ("x", "adjust", 0)]:
        try:
            backend.record_action(conn, bad[0], bad[1], actor, bad[2]); raise AssertionError("should reject")
        except ValueError as e:
            print("rejected as expected:", e)
    print(f"wrote {len(ids) + 2} actions; latest-wins check passed for {dup}")
else:
    print("RUN_DEMO_ACTIONS is false: no simulated actions written")

# %% [markdown]
# ## Close the loop: bring Lakebase actions back into the lakehouse
#
# On this workspace catalog creation is restricted, so there is no UC database catalog over Lakebase. The
# notebook therefore copies `app.alert_actions` from Postgres into Delta (`gold.alert_actions`, overwritten
# each run). In production you would register the Lakebase database as a UC catalog (or use Lakehouse
# Federation) and query `app.alert_actions` in place instead of copying.

# %%
with conn.cursor() as cur:
    cur.execute("SELECT action_id, alert_id, action, adjusted_qty, actor, note, acted_at "
                "FROM app.alert_actions ORDER BY action_id")
    actions = cur.fetchall()
schema = StructType([StructField("action_id", LongType(), False), StructField("alert_id", StringType(), False),
                     StructField("action", StringType(), False), StructField("adjusted_qty", IntegerType()),
                     StructField("actor", StringType(), False), StructField("note", StringType()),
                     StructField("acted_at", TimestampType(), False)])
spark.createDataFrame(actions, schema).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{C}.gold.alert_actions")
spark.sql(f"COMMENT ON TABLE {C}.gold.alert_actions IS "
          "'Store-manager actions copied from Lakebase app.alert_actions'")
print("copied", len(actions), "actions from Lakebase into", "gold.alert_actions")

# %%
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.alert_actions_latest
COMMENT 'Latest store-manager action per alert (from Lakebase app.alert_actions)'
AS SELECT * FROM (
  SELECT a.*, row_number() OVER (PARTITION BY alert_id ORDER BY acted_at DESC, action_id DESC) AS rn
  FROM {C}.gold.alert_actions a) WHERE rn = 1""")
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.alert_action_kpis
COMMENT 'Alert follow-through KPIs: actioned share, time to action, revenue protected'
AS SELECT al.as_of_date, al.region, count(*) AS alerts, count(l.alert_id) AS actioned,
  sum(CASE WHEN l.action IN ('approve','adjust') THEN 1 ELSE 0 END) AS approved_or_adjusted,
  avg(CASE WHEN l.alert_id IS NOT NULL THEN (unix_timestamp(l.acted_at) - unix_timestamp(al.created_at)) / 60 END) AS minutes_to_action,
  sum(CASE WHEN l.action IN ('approve','adjust') THEN al.revenue_at_risk ELSE 0 END) AS revenue_protected
FROM {C}.gold.replenishment_alerts al LEFT JOIN {C}.gold.alert_actions_latest l USING (alert_id)
GROUP BY ALL""")
spark.sql(f"SELECT action_id, alert_id, action, adjusted_qty, note, acted_at FROM {C}.gold.alert_actions "
          "ORDER BY action_id").show(truncate=False)
kp = spark.sql(f"SELECT * FROM {C}.gold.alert_action_kpis ORDER BY region")
kp.show(truncate=False)
if RUN_DEMO_ACTIONS:
    # Checks are scoped to the demo actor so real manager actions (from the app) don't change them.
    demo = spark.table(f"{C}.gold.alert_actions").where(f"actor = '{DEMO_ACTOR}'")
    dup_row = demo.where(f"alert_id = '{dup}'").orderBy("acted_at", "action_id", ascending=False).first()
    assert dup_row.action == "adjust" and dup_row.adjusted_qty == 48
    assert demo.select("alert_id").distinct().count() == len(plan) + 1
    print("lakehouse latest-wins check passed for", dup)

# %%
if LOCAL_EVIDENCE:
    with open(os.path.join(LOCAL_EVIDENCE, "lakebase_queries.md"), "w") as f:
        f.write("# Lakebase evidence\n\n")
        f.write(f"Synced table `gold.replenishment_alerts` → Postgres `{PGDB}.{backend.ALERTS_TABLE}` "
                f"(snapshot, PK `alert_id`): {n_pg} rows, matching gold ({n_gold}).\n\n")
        f.write("## Read latency (app query, Lakebase Postgres)\n\n| filter | rows | ms |\n|---|---|---|\n")
        f.writelines(f"| {a} | {b} | {c} |\n" for a, b, c in timings)
        if RUN_DEMO_ACTIONS:
            f.write(f"\n## Write-back round trip\n\nWrote {len(ids) + 2} actions; latest-wins verified for `{dup}` (approve → adjust 48).\n"
                    "Invalid actions (`delete`, `adjust` with qty 0) were rejected before any write.\n\n")
        f.write("## Lakehouse view of Lakebase actions (`gold.alert_action_kpis`)\n\n")
        f.write("Actions are copied from Lakebase `app.alert_actions` into Delta `gold.alert_actions` "
                "(no UC database catalog on this workspace).\n\n")
        f.write(kp.toPandas().to_markdown(index=False) + "\n")
conn.close()
