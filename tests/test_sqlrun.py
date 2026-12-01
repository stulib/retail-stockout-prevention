from scripts.sqlrun import render_sql, split_statements, to_markdown


def test_split_respects_dollar_blocks_and_comments():
    sql = "-- c\nCREATE SCHEMA a;\nCREATE VIEW v WITH METRICS LANGUAGE YAML AS $$\nx: 1;\ny: 2\n$$;\nSELECT 1;\n"
    stmts = split_statements(sql)
    assert len(stmts) == 3
    assert stmts[1].startswith("CREATE VIEW") and "y: 2" in stmts[1]


def test_to_markdown():
    md = to_markdown(["a", "b"], [[1, None]])
    assert md.splitlines()[0] == "| a | b |" and "| 1 |  |" in md


def test_render_sql():
    assert render_sql("USE {catalog}.gold; SELECT 1 FROM {catalog}.x", "c1") == "USE c1.gold; SELECT 1 FROM c1.x"
