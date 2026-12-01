"""FreshMart Replenishment: store-manager alert queue (Lakebase) + Ask FreshMart (Genie)."""
import logging
import os

import pandas as pd
import psycopg
import streamlit as st
from databricks.sdk import WorkspaceClient

import backend

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("freshmart.app")   # messages name the failed step only; no tokens, headers or user data

st.set_page_config(page_title="FreshMart Replenishment", page_icon="🛒", layout="wide")
INSTANCE = os.environ.get("LAKEBASE_INSTANCE", "freshmart-lb")
DB = os.environ.get("LAKEBASE_DB", "freshmart")
SPACE_ID = os.environ.get("GENIE_SPACE_ID", "")
w = WorkspaceClient()
headers = st.context.headers
actor = headers.get("X-Forwarded-Email") or headers.get("X-Forwarded-Preferred-Username") or "store.manager"


@st.cache_resource(ttl=1800)
def get_conn():
    return backend.connect_lakebase(w, INSTANCE, DB)


CONN_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


def reset_conn():
    """Drop the cached connection (token expiry or dropped link) so the next call reconnects."""
    try:
        get_conn().close()
    except Exception:
        pass
    get_conn.clear()


def run_read(fn, *args, **kwargs):
    """Run an idempotent read; on a connection error reconnect once and retry. Other errors propagate."""
    try:
        return fn(get_conn(), *args, **kwargs)
    except CONN_ERRORS:
        reset_conn()
        return fn(get_conn(), *args, **kwargs)


def run_write(fn, *args, **kwargs):
    """Run a non-idempotent write exactly once; on a connection error reset for the next request and re-raise."""
    try:
        return fn(get_conn(), *args, **kwargs)
    except CONN_ERRORS:
        reset_conn()
        raise


st.title("🛒 FreshMart Replenishment")
st.caption("Stockout alerts scored by the demand-forecast model, explained by GenAI, served from Lakebase.")

try:
    all_rows = run_read(backend.load_alerts)
except Exception:
    log.exception("loading the alert queue from Lakebase failed")
    st.error("Could not reach the alert store (Lakebase). Please refresh in a moment.")
    all_rows = []

k = backend.kpis(all_rows)
c1, c2, c3 = st.columns(3)
c1.metric("Prioritised alerts", f"{k['at_risk']:,}")
c2.metric("Revenue at risk over lead time", f"${k['revenue_at_risk']:,.0f}")
c3.metric("Alerts actioned", f"{k['actioned_pct']:.0%}")

queue_tab, genie_tab = st.tabs(["Alert queue", "Ask FreshMart"])

with queue_tab:
    df = pd.DataFrame(all_rows)
    if df.empty:
        st.info("No open alerts.")
    else:
        f1, f2, f3 = st.columns(3)
        region = f1.selectbox("Region", ["All"] + sorted(df.region.unique()))
        stores = sorted(df[df.region == region].store_id.unique()) if region != "All" else sorted(df.store_id.unique())
        store = f2.selectbox("Store", ["All"] + stores)
        category = f3.selectbox("Category", ["All"] + sorted(df.category.unique()))
        try:
            rows = run_read(backend.load_alerts, region=None if region == "All" else region,
                            store_id=None if store == "All" else store,
                            category=None if category == "All" else category)
        except Exception:
            log.exception("loading filtered alerts from Lakebase failed")
            st.error("Could not load alerts for these filters (Lakebase). Please refresh in a moment.")
            rows = []
        view = pd.DataFrame(rows)
        if view.empty:
            st.info("No alerts match these filters.")
        else:
            st.dataframe(view[["alert_id", "store_name", "product_name", "category", "days_of_cover", "lead_time_days",
                               "priority_score", "risk_score", "suggested_order_qty", "revenue_at_risk", "last_action"]],
                         hide_index=True, use_container_width=True,
                         column_config={"priority_score": st.column_config.NumberColumn("Expected lost $ (priority)",
                                                                                        format="$%.0f"),
                                        "risk_score": st.column_config.ProgressColumn("risk", min_value=0, max_value=1),
                                        "revenue_at_risk": st.column_config.NumberColumn(format="$%.0f"),
                                        "days_of_cover": st.column_config.NumberColumn(format="%.1f")})
            sel = st.selectbox("Review alert", view.alert_id.tolist())
            r = view[view.alert_id == sel].iloc[0]
            st.markdown(f"**{r.product_name}** at **{r.store_name}** — on hand {int(r.on_hand_eod)}, "
                        f"inbound {int(r.inbound_within_lt)}, forecast {float(r.forecast_daily):.1f}/day, "
                        f"lead time {int(r.lead_time_days)} days")
            st.info(r.llm_explanation or "No explanation available.")
            with st.form("action"):
                action = st.radio("Decision", ["approve", "adjust", "dismiss"], horizontal=True)
                qty = st.number_input("Order quantity", min_value=1, value=max(1, int(r.suggested_order_qty)), step=1)
                note = st.text_input("Note (optional)")
                if st.form_submit_button("Submit"):
                    saved = False
                    try:
                        aid = run_write(backend.record_action, sel, action, actor,
                                        adjusted_qty=int(qty) if action == "adjust" else None, note=note or None)
                        st.session_state["last_saved"] = f"Recorded {action} for {sel} (action #{aid})."
                        saved = True
                    except ValueError as e:
                        st.warning(str(e))
                    except CONN_ERRORS:
                        st.error("Lost the connection to the alert store; the action was not confirmed. "
                                 "Check the queue before resubmitting.")
                    except Exception:
                        log.exception("saving a manager action to Lakebase failed")
                        st.error("Could not save the action. Please try again or contact support.")
                    if saved:
                        st.rerun()  # refresh the KPI header and table with the new action
            if "last_saved" in st.session_state:
                st.success(st.session_state.pop("last_saved"))

with genie_tab:
    if not SPACE_ID:
        st.warning("Genie space is not configured.")
    else:
        token = headers.get("X-Forwarded-Access-Token")
        gw = WorkspaceClient(host=w.config.host, token=token, auth_type="pat") if token else w
        if token:
            st.caption("Answers run with your permissions (on-behalf-of-user); the regional row filter on the risk table "
                       "(gold.stockout_risk) applies. Alert and KPI tables are not row-filtered in this prototype.")
        else:
            st.caption("Answers use the app's service principal (HQ view, all regions): no user token was forwarded.")
        q = st.chat_input("e.g. Which West stores are at risk of running out of beverages this week?")
        if q:
            st.chat_message("user").write(q)
            with st.chat_message("assistant"):
                try:
                    with st.spinner("Asking Genie..."):
                        ans = backend.ask_genie(gw, SPACE_ID, q)
                    st.write(ans["text"] or ans["description"] or "")
                    if ans["rows"]:
                        st.dataframe(pd.DataFrame(ans["rows"], columns=ans["columns"]), hide_index=True)
                    if ans["sql"]:
                        with st.expander("Generated SQL"):
                            st.code(ans["sql"], language="sql")
                except Exception:
                    log.exception("Genie request failed")
                    st.error("Genie is unavailable right now. Please try again shortly.")
