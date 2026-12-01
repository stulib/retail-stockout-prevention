import pytest
from app import backend


class FakeCursor:
    def __init__(self, rows=None, description=None, fetchone=None):
        self.executed, self._rows, self.description, self._one = [], rows or [], description, fetchone
    def execute(self, sql, params=None):
        self.executed.append((sql, params))
    def fetchall(self):
        return self._rows
    def fetchone(self):
        return self._one
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False


class FakeConn:
    def __init__(self, cursor):
        self.cur = cursor
    def cursor(self):
        return self.cur


def test_filters_are_parameterized_not_interpolated():
    evil = "S001'; DROP TABLE app.alert_actions; --"
    sql, params = backend.build_alerts_query(region="West", store_id=evil)
    assert evil not in sql and params == ["West", evil]
    assert sql.count("%s") == 2


def test_latest_action_wins_ordering():
    sql, _ = backend.build_alerts_query()
    assert "ORDER BY x.acted_at DESC, x.action_id DESC" in sql and "LIMIT 1" in sql


@pytest.mark.parametrize("action,qty", [("delete", None), ("adjust", None), ("adjust", 0), ("adjust", -3)])
def test_invalid_actions_rejected_before_write(action, qty):
    cur = FakeCursor()
    with pytest.raises(ValueError):
        backend.record_action(FakeConn(cur), "A1", action, "mgr", adjusted_qty=qty)
    assert cur.executed == []


def test_record_action_inserts_with_params():
    cur = FakeCursor(fetchone=(42,))
    assert backend.record_action(FakeConn(cur), "A1", "adjust", "mgr", adjusted_qty=24, note="n") == 42
    sql, params = cur.executed[0]
    assert "INSERT INTO app.alert_actions" in sql and params == ("A1", "adjust", 24, "mgr", "n")


def test_load_alerts_maps_rows_and_kpis():
    cur = FakeCursor(rows=[("A1", 100.0, "approve"), ("A2", 50.0, None)],
                     description=[("alert_id",), ("revenue_at_risk",), ("last_action",)])
    rows = backend.load_alerts(FakeConn(cur))
    assert rows[0] == {"alert_id": "A1", "revenue_at_risk": 100.0, "last_action": "approve"}
    k = backend.kpis(rows)
    assert k == {"at_risk": 2, "revenue_at_risk": 150.0, "actioned_pct": 0.5}
    assert backend.kpis([]) == {"at_risk": 0, "revenue_at_risk": 0.0, "actioned_pct": 0.0}


def test_alerts_read_from_synced_table_schema():
    sql, _ = backend.build_alerts_query()
    assert backend.ALERTS_TABLE == "ops.replenishment_alerts_synced"
    assert f"FROM {backend.ALERTS_TABLE} a" in sql and "public." not in sql


def test_alerts_ordered_by_policy_priority_score():
    sql, _ = backend.build_alerts_query(region="West")
    assert "a.priority_score" in sql.split("FROM")[0]          # selected so the app can show/sort by it
    assert sql.rstrip().endswith("ORDER BY a.priority_score DESC, a.alert_id")
    assert "ORDER BY a.revenue_at_risk" not in sql
