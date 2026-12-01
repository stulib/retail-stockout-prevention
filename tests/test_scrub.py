from scripts.scrub_outputs import find_leaks, scrub_text

SAMPLE = (
    "Run link https://dbc-a1b2c3d4-e5f6.cloud.databricks.com/ml/experiments/12?o=1234567890123 "
    "host instance-9f8e.database.cloud.databricks.com user first.last@databricks.com "
    "and adb-123.4.azuredatabricks.net; synthetic manager.s001@freshmart.example stays"
)

def test_scrub_replaces_hosts_ids_and_employee_emails():
    out = scrub_text(SAMPLE)
    assert "cloud.databricks.com" not in out
    assert "azuredatabricks.net" not in out
    assert "@databricks.com" not in out
    assert "1234567890123" not in out
    assert "manager.s001@freshmart.example" in out
    assert "<workspace-host>" in out and "<user>" in out

def test_find_leaks_detects_and_clean_text_passes():
    assert len(find_leaks(SAMPLE)) >= 4
    assert find_leaks(scrub_text(SAMPLE)) == []

INTERNAL = "index https://foo.dev.databricks.com/simple/x"

def test_internal_dev_hosts_are_detected_and_scrubbed():
    assert find_leaks(INTERNAL) != []
    out = scrub_text(INTERNAL)
    assert "dev.databricks.com" not in out
    assert "<internal-host>" in out
    assert find_leaks(out) == []


def test_custom_catalog_is_scrubbed_when_env_set(monkeypatch):
    monkeypatch.setenv("CATALOG", "acme_x_catalog")
    text = "SELECT * FROM acme_x_catalog.gold.t"
    assert find_leaks(text) != []
    assert scrub_text(text) == "SELECT * FROM <catalog>.gold.t"
    assert find_leaks(scrub_text(text)) == []


def test_default_catalog_not_scrubbed(monkeypatch):
    monkeypatch.setenv("CATALOG", "freshmart")
    assert find_leaks("freshmart.gold.t") == []


def test_local_home_paths_are_scrubbed():
    text = "File /Users/jane.doe/proj/.venv/x.py and /home/bob/.cache/y"
    assert find_leaks(text) != []
    out = scrub_text(text)
    assert "jane.doe" not in out and "bob" not in out
    assert "/Users/<user>/proj/.venv/x.py" in out and "/home/<user>/.cache/y" in out
    assert find_leaks(out) == []


def test_storage_locations_and_grant_principal_ids_are_scrubbed():
    text = ("|Location |s3://acme-bucket-123456789012-ext/__unitystorage/catalogs/"
            "11111111-2222-3333-4444-555555555555/tables/x |\n"
            "abfss://c@acct.dfs.core.windows.net/p gs://bkt/obj\n"
            "|aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee|READ METADATA |METASTORE |")
    assert find_leaks(text) != []
    out = scrub_text(text)
    for bad in ("s3://", "abfss://", "gs://", "123456789012", "__unitystorage", "aaaaaaaa-bbbb"):
        assert bad not in out
    assert "<storage-location>" in out and "<principal-id>" in out
    assert find_leaks(out) == []


APP_URL = "You can access the app at https://freshmart-replenishment-1234567890123456.aws.databricksapps.com"


def test_databricks_apps_url_is_scrubbed():
    assert find_leaks(APP_URL) != []
    out = scrub_text(APP_URL)
    assert "databricksapps.com" not in out and "1234567890123456" not in out
    assert out.endswith("https://<app-host>")
    assert find_leaks(out) == []


HTTP_LOG = ('2026-01-01T00:00:00Z [HTTP] 203.0.113.45 - 1234567890123@9876543210987 [01/Jan/2026:00:00:00 +0000] '
            '"GET / HTTP/1.1" 200 460 "-" "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 '
            '(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"')


def test_app_access_log_ip_ids_and_user_agent_are_scrubbed():
    assert len(find_leaks(HTTP_LOG)) >= 3
    out = scrub_text(HTTP_LOG)
    assert "203.0.113.45" not in out and "1234567890123" not in out and "Mozilla" not in out
    assert '[HTTP] <ip> - <user-id>@<workspace-id> [' in out and out.endswith('"<user-agent>"')
    assert find_leaks(out) == []


def test_ipv4_in_keyed_and_clf_positions_is_scrubbed():
    assert scrub_text('client=198.51.100.7 ip: "192.0.2.9"') == 'client=<ip> ip: "<ip>"'
    assert scrub_text("198.51.100.20 - - [x]") == "<ip> - - [x]"


def test_versions_loopback_and_unspecified_ips_are_untouched():
    text = ("streamlit 1.40.0, lib 4.6.0.1, v10.1.2.3, pkg-4.6.0.1 - x, Chrome/142.0.0.0\n4.6.0.1\n"
            "URL: http://0.0.0.0:8000 [x] 127.0.0.1 - -")
    assert find_leaks(text) == []
    assert scrub_text(text) == text


def test_cloud_object_store_hosts_are_scrubbed():
    text = ("discarding connection: acme-ws-ext-s3-123456789012-ab12cd.s3.amazonaws.com. Pool size: 10\n"
            "bkt.s3.us-west-2.amazonaws.com and acct.blob.core.windows.net and storage.googleapis.com/bkt")
    assert len(find_leaks(text)) >= 3
    out = scrub_text(text)
    for bad in ("amazonaws.com", "123456789012", "acme-ws", "core.windows.net", "googleapis.com"):
        assert bad not in out
    assert "discarding connection: <storage-host>. Pool size: 10" in out
    assert find_leaks(out) == []
