"""Shared first cell for notebooks that run both locally (Databricks Connect) and as job tasks."""
import os
import subprocess
import sys

PIP = ["lightgbm>=4.5", "mlflow[databricks]>=3.1", "scipy", "psycopg[binary]>=3.2", "tabulate"]


def bootstrap(g: dict) -> None:
    in_db = "DATABRICKS_RUNTIME_VERSION" in os.environ
    if in_db:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", *PIP])
    else:
        from databricks.connect import DatabricksSession
        g["spark"] = DatabricksSession.builder.serverless().getOrCreate()
    dbutils = g.get("dbutils")

    def param(name, default):
        try:
            return dbutils.widgets.get(name)
        except Exception:
            return os.environ.get(name.upper(), default)

    repo_root = os.path.abspath("..")
    g.update(IN_DATABRICKS=in_db, REPO_ROOT=repo_root, param=param, CATALOG=param("catalog", "freshmart"),
             LOCAL_EVIDENCE=None if in_db else os.path.join(repo_root, "evidence"))
    print("running in", "Databricks" if in_db else "local Databricks Connect (serverless)", "| catalog:", g["CATALOG"])
