from scripts import dump_evidence


def test_write_scrubs_catalog_and_host(monkeypatch, tmp_path):
    monkeypatch.setenv("CATALOG", "acme_x_catalog")
    f = tmp_path / "e.md"
    dump_evidence._write(f, "select * from acme_x_catalog.gold.t -- dbc-1.cloud.databricks.com")
    out = f.read_text()
    assert "acme_x_catalog" not in out
    assert "cloud.databricks.com" not in out


def test_mlflow_markdown_keeps_table_rows_contiguous_and_details_after():
    versions = [
        {"version": "2", "run_id": "r2", "aliases": ["champion"], "status": "READY",
         "metrics": {"wape_model": 0.33}, "params": {"n_estimators": "2000"}},
        {"version": "1", "run_id": "r1", "aliases": [], "status": "READY",
         "metrics": {"wape_model": 0.34}, "params": {"n_estimators": "600"}},
    ]
    md = dump_evidence.mlflow_markdown("acme.ml.m", versions)
    lines = md.splitlines()
    head = lines.index("| version | run_id | aliases | status |")
    assert lines[head + 1] == "|---|---|---|---|"
    assert lines[head + 2] == "| 2 | r2 | champion | READY |"
    assert lines[head + 3] == "| 1 | r1 |  | READY |"
    assert lines[head + 4] == ""                      # table ends before any paragraph
    table_end = head + 4
    assert all(not ln.startswith("|") for ln in lines[table_end:])
    assert md.index("### Version 2") < md.index("### Version 1")
    assert "`{'wape_model': 0.33}`" in md and "`{'n_estimators': '600'}`" in md
