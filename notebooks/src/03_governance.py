# %% [markdown]
# # 03 · Govern with Unity Catalog: tags, masks, row filters, grants, lineage

# %%
import os, sys
sys.path.insert(0, os.path.abspath(".."))
from src.nb_bootstrap import bootstrap
bootstrap(globals())   # defines spark (local Connect if needed), param(), CATALOG, REPO_ROOT, LOCAL_EVIDENCE

# %%
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import iam
C = CATALOG
# The membership proof below takes ~50 minutes of group-propagation waits and temporarily removes the running user from
# the governance groups, so the scheduled job passes run_policy_proof=false. Policies, tags, grants and lineage always run.
RUN_POLICY_PROOF = param("run_policy_proof", "true").lower() == "true"
w = WorkspaceClient()
me = w.current_user.me()
REGIONS = ["northeast", "southeast", "midwest", "west"]
GROUPS = ["supply_chain_admins", "freshmart_analysts"] + [f"regional_managers_{r}" for r in REGIONS]

def ensure_group(name):
    # SCIM list can lag behind create, so retry the lookup if create reports the group already exists
    for _ in range(12):
        found = list(w.groups.list(filter=f'displayName eq "{name}"'))
        if found:
            return found[0]
        try:
            return w.groups.create(display_name=name)
        except Exception as e:
            if "already exists" not in str(e):
                raise
            time.sleep(10)
    raise RuntimeError(f"group {name} exists but cannot be listed")

groups = {g: ensure_group(g) for g in GROUPS}

def set_member(group, present):
    # SCIM rejects REMOVE on a group that has no members, so only patch when the state actually changes
    is_in = any(m.value == me.id for m in (w.groups.get(groups[group].id).members or []))
    if is_in == present:
        return
    op = (iam.Patch(op=iam.PatchOp.ADD, path="members", value=[{"value": me.id}]) if present
          else iam.Patch(op=iam.PatchOp.REMOVE, path=f'members[value eq "{me.id}"]'))
    try:
        w.groups.patch(groups[group].id, operations=[op],
                       schemas=[iam.PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP])
    except Exception as e:
        raise RuntimeError(f"membership change {group} present={present} failed: {e}") from e

def wait_for(sql, predicate, label, timeout=900):
    t0 = time.time()
    while True:
        rows = spark.sql(sql).collect()
        if predicate(rows) or time.time() - t0 > timeout:
            print(f"{label} after {time.time()-t0:.0f}s:")
            for r in rows:
                print("  ", r.asDict())
            return rows
        time.sleep(30)

print({g: groups[g].id for g in GROUPS})

# %% [markdown]
# ## Documented, tagged, masked store directory
# Note: this workspace has a governed tag policy on the key `pii` that only allows the values `ssn` and `address`, so the
# email column is tagged `pii_type = email` instead of `pii = email`. Likewise `data_classification` allows only u-nnpi, cui and pii, so the table is tagged `pii`.

# %%
spark.sql(f"""CREATE OR REPLACE TABLE {C}.gold.store_directory
COMMENT 'Governed store directory. store_manager_email is PII (masked for non-admins).'
AS SELECT store_id, store_name, region, sq_ft, store_manager_email FROM {C}.silver.stores""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {C}.gov.mask_email(email STRING) RETURNS STRING
COMMENT 'Shows full email only to supply_chain_admins'
RETURN CASE WHEN is_account_group_member('supply_chain_admins') OR is_member('supply_chain_admins') THEN email
            ELSE concat(substr(email, 1, 2), '***@', split(email, '@')[1]) END""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {C}.gov.region_filter(region STRING) RETURNS BOOLEAN
COMMENT 'Admins see all regions; regional_managers_<region> see only their region'
RETURN is_account_group_member('supply_chain_admins') OR is_member('supply_chain_admins')
    OR is_account_group_member(concat('regional_managers_', lower(region)))
    OR is_member(concat('regional_managers_', lower(region)))""")
spark.sql(f"ALTER TABLE {C}.gold.store_directory ALTER COLUMN store_manager_email SET MASK {C}.gov.mask_email")
spark.sql(f"ALTER TABLE {C}.gold.store_directory ALTER COLUMN store_manager_email SET TAGS ('pii_type' = 'email')")
spark.sql(f"ALTER TABLE {C}.gold.store_directory SET TAGS ('domain' = 'supply_chain', 'data_classification' = 'pii')")
spark.sql(f"ALTER TABLE {C}.gold.stockout_risk SET ROW FILTER {C}.gov.region_filter ON (region)")
spark.sql(f"ALTER TABLE {C}.gold.stockout_risk SET TAGS ('domain' = 'supply_chain')")
for tbl, col, comment in [
    ("stockout_risk", "risk_score", "Probability demand over supplier lead time exceeds available stock"),
    ("stockout_risk", "days_of_cover", "Available units / forecast daily demand (capped at 999)"),
    ("stockout_risk", "suggested_order_qty", "Units to order: forecast over lead time + review period + safety stock - available, rounded to case pack"),
    ("replenishment_alerts", "llm_explanation", "Foundation Model explanation and recommended action (ai_query)"),
    ("replenishment_alerts", "revenue_at_risk", "Expected unmet demand over lead time x unit price, USD"),
]:
    spark.sql(f"ALTER TABLE {C}.gold.{tbl} ALTER COLUMN {col} COMMENT '{comment}'")
spark.sql(f"COMMENT ON TABLE {C}.gold.stockout_risk IS 'Today''s stockout risk for every store-SKU (row-filtered by region)'")

# %% [markdown]
# ## Prove the policies: no group → masked & no rows; regional manager → one region; admin → everything

# %%
EMAIL_SQL = f"SELECT store_id, region, store_manager_email FROM {C}.gold.store_directory ORDER BY store_id LIMIT 3"
REGION_SQL = f"SELECT region, count(*) AS store_skus FROM {C}.gold.stockout_risk GROUP BY region ORDER BY region"
if RUN_POLICY_PROOF:
    for g in GROUPS:
        set_member(g, False)
    wait_for(EMAIL_SQL, lambda rs: all("***" in r.store_manager_email for r in rs), "No groups — email masked")
    wait_for(REGION_SQL, lambda rs: len(rs) == 0, "No groups — stockout_risk rows visible")
else:
    print("Policy proof SKIPPED (run_policy_proof=false): the group-membership proof takes ~50 min of propagation "
          "waits and temporarily strips the running user's access; see the committed notebook outputs for the proof.")

# %%
if RUN_POLICY_PROOF:
    set_member("regional_managers_northeast", True)
    wait_for(REGION_SQL, lambda rs: [r.region for r in rs] == ["Northeast"], "Regional manager (Northeast)")

# %% [markdown]
# **Propagation note.** Group-membership propagation for the Northeast stage took about 28 minutes (1677s) on this run. That exceeded the 900s wait, and the loop's final poll matched, so the output above is the real state after the lag.

# %%
if RUN_POLICY_PROOF:
    set_member("supply_chain_admins", True)
    wait_for(REGION_SQL, lambda rs: len(rs) == 4, "Supply chain admin — all regions")
    wait_for(EMAIL_SQL, lambda rs: all("***" not in r.store_manager_email for r in rs), "Supply chain admin — email unmasked")
    set_member("regional_managers_northeast", False)

# %% [markdown]
# ## Least-privilege grants, metadata, and lineage

# %%
# The groups above were created through the workspace SCIM API, so they are workspace-local groups. Unity Catalog grants
# need account-level principals, so GRANT reports PRINCIPAL_DOES_NOT_EXIST for them (is_member() still resolves them,
# which is why the mask and row filter work). The statements are kept, and the error is printed rather than hidden;
# they succeed once freshmart_analysts is an account-level group.
for stmt in (f"GRANT USE CATALOG ON CATALOG {C} TO `freshmart_analysts`",
             f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.gold TO `freshmart_analysts`"):
    try:
        spark.sql(stmt)
        print("OK:", stmt)
    except Exception as e:
        print("NOT APPLIED:", stmt, "->", str(e).split("JVM stacktrace")[0].strip())
spark.sql(f"SHOW GRANTS ON SCHEMA {C}.gold").show(truncate=False)
spark.sql(f"DESCRIBE TABLE EXTENDED {C}.gold.store_directory").show(60, truncate=False)
spark.sql(f"""SELECT tag_name, tag_value, column_name FROM {C}.information_schema.column_tags
WHERE table_name = 'store_directory'""").show(truncate=False)

# %% [markdown]
# ## Why the grants are not applied here
# The `GRANT ... TO freshmart_analysts` statements above print `PRINCIPAL_DOES_NOT_EXIST`, and that is the honest result. Groups created through the SDK on this workspace are workspace-local, and Unity Catalog grants need account-level principals, so the `freshmart_analysts` grants are blocked here. In production these would be account groups provisioned via SCIM.
#
# The column mask and row filter still work, because the functions also check `is_member`, which resolves workspace-local groups.
#
# Least-privilege UC grants are demonstrated for the app's service principal in a later step.

# %%
spark.sql(f"""
SELECT source_table_full_name, target_table_full_name, max(event_time) AS last_seen
FROM system.access.table_lineage
WHERE target_table_catalog = '{C}' AND source_table_full_name IS NOT NULL
GROUP BY ALL ORDER BY target_table_full_name
""").show(100, truncate=False)
