"""Summarize a Lakeflow Jobs run (tasks, states, durations) as Markdown evidence."""
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from databricks.sdk import WorkspaceClient  # noqa: E402

from scripts.scrub_outputs import scrub_text  # noqa: E402


def _v(enum):
    return getattr(enum, "value", enum)


def ts(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ms else ""


def main() -> int:
    if len(sys.argv) > 1:
        run_id = int(sys.argv[1])
    else:
        ids = re.findall(r"/runs?/(\d+)", Path("evidence/end_to_end_run.log").read_text())
        run_id = int(ids[-1])
    run = WorkspaceClient().jobs.get_run(run_id)
    lines = [f"# Job run summary: `{run.run_name}` (run {run_id})\n",
             f"- result: **{_v(run.state.result_state)}** ({_v(run.state.life_cycle_state)})",
             f"- started: {ts(run.start_time)} UTC, ended: {ts(run.end_time)} UTC\n",
             "| task | result | start (UTC) | duration (min) |", "|---|---|---|---|"]
    for t in sorted(run.tasks or [], key=lambda t: t.start_time or 0):
        dur = ((t.end_time or 0) - (t.start_time or 0)) / 60000 if t.end_time else 0
        lines.append(f"| {t.task_key} | {_v(t.state.result_state)} | {ts(t.start_time)} | {dur:.1f} |")
    text = scrub_text("\n".join(lines) + "\n")
    Path("evidence/job_run_summary.md").write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
