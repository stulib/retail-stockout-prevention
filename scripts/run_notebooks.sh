#!/usr/bin/env bash
# Convert jupytext sources to .ipynb and execute them locally via Databricks Connect (serverless),
# keeping every cell output in the committed notebook.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
# A user-level IPython startup script (~/.ipython/profile_default/startup/00-databricks-init-*.py) kills
# headless kernels; use a clean IPython dir so nbconvert kernels start.
IPYTHONDIR="$(mktemp -d)"; export IPYTHONDIR
# Silence gRPC fork/poll chatter and progress bars so committed outputs stay readable.
export GRPC_VERBOSITY=ERROR GRPC_ENABLE_FORK_SUPPORT=0 MLFLOW_TRACKING_URI=databricks \
       TQDM_DISABLE=1 MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR=false
for nb in "$@"; do
  src="notebooks/src/${nb}.py"; out="notebooks/${nb}.ipynb"
  uv run jupytext --to ipynb --set-kernel python3 "$src" -o "$out"
  echo "=== $(date -u +%FT%TZ) executing $out" | tee -a evidence/notebook_runs.log
  uv run jupyter nbconvert --to notebook --execute --inplace \
    --ExecutePreprocessor.timeout=5400 "$out" 2>&1 | tee -a evidence/notebook_runs.log
  echo "=== $(date -u +%FT%TZ) finished $out" | tee -a evidence/notebook_runs.log
done
