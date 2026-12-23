"""The dbt step and the quality gate of the `iip_elt` DAG (docs/pipeline.md).

`run_dbt_build` runs `dbt build` (models, data quality tests and mart exports) as a child
process, the way the host and the pytests do, and condenses dbt's `run_results.json` into a small
JSON summary. A handled failure (exit 1: a test or model failed) is a result, not an error: it
is returned so that `quality_gate` can fail the run without a retry. Anything else (another exit
code, no results file, dbt not runnable) is a crash and raises `DbtCrashError`, which Airflow
retries.
"""

import json
import logging
import subprocess
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, TypedDict

log = logging.getLogger("iip_pipeline")

STATUSES: Final = ("success", "pass", "warn", "fail", "error", "skipped")
FAILING: Final = frozenset({"fail", "error", "skipped"})


class DbtCrashError(RuntimeError):
    """dbt did not produce a usable result; worth retrying."""


class QualityGateError(RuntimeError):
    """The build ran but the warehouse must not be trusted; never retried."""


class DbtSummary(TypedDict):
    exit_code: int
    counts: dict[str, int]
    failing: list[str]
    warnings: list[str]
    elapsed_seconds: float


def dbt_command(dbt_bin: str, project_dir: str, work_dir: Path) -> list[str]:
    """`dbt build` with target and log folders under `work_dir`, never in the project."""
    return [
        dbt_bin, "build",
        "--project-dir", project_dir,
        "--profiles-dir", project_dir,
        "--target-path", (work_dir / "target").as_posix(),
        "--log-path", (work_dir / "logs").as_posix(),
    ]  # fmt: skip


def summarize(run_results: Mapping[str, Any], exit_code: int) -> DbtSummary:
    """Status counts plus the failing and warning node ids. An unknown status is failing."""
    counts = dict.fromkeys(STATUSES, 0)
    failing: list[str] = []
    warnings: list[str] = []
    for result in run_results.get("results", []):
        status, node = str(result.get("status")), str(result.get("unique_id"))
        if status in counts:
            counts[status] += 1
        if status in FAILING or status not in counts:
            failing.append(node)
        elif status == "warn":
            warnings.append(node)
    return DbtSummary(
        exit_code=exit_code,
        counts=counts,
        failing=sorted(failing),
        warnings=sorted(warnings),
        elapsed_seconds=float(run_results.get("elapsed_time", 0.0)),
    )


def run_dbt_build(env: Mapping[str, str]) -> DbtSummary:
    """Run `dbt build` with `env` (IIP_DBT_BIN, IIP_DBT_PROJECT_DIR, plus the paths dbt reads),
    streaming its output to the log; the summary on exit 0 or 1, `DbtCrashError` otherwise."""
    dbt_bin = env.get("IIP_DBT_BIN", "dbt")
    project_dir = env.get("IIP_DBT_PROJECT_DIR", "dbt")
    with tempfile.TemporaryDirectory(prefix="iip-dbt-") as tmp:
        work_dir = Path(tmp)
        try:
            proc = subprocess.Popen(
                dbt_command(dbt_bin, project_dir, work_dir),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=dict(env),
            )
        except OSError as exc:
            raise DbtCrashError(f"cannot start dbt ({dbt_bin}): {exc}") from exc
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                log.info("dbt | %s", line.rstrip())
            exit_code = proc.wait()
        finally:
            if proc.poll() is None:  # interrupted (e.g. a task timeout): do not leave dbt behind
                proc.kill()
                proc.wait()
        if exit_code not in (0, 1):
            raise DbtCrashError(f"dbt build exited {exit_code}")
        results_path = work_dir / "target" / "run_results.json"
        try:
            run_results = json.loads(results_path.read_text("utf-8"))
        except (OSError, ValueError) as exc:
            raise DbtCrashError(f"dbt build exited {exit_code} without readable results") from exc
    summary = summarize(run_results, exit_code)
    log.info("dbt build exit=%d counts=%s", exit_code, summary["counts"])
    return summary


def quality_gate(summary: DbtSummary, readings: int) -> str:
    """Pass only a clean build of a non-empty snapshot; warnings are reported, not fatal."""
    problems: list[str] = []
    if summary["failing"]:
        problems.append("failing nodes: " + ", ".join(summary["failing"]))
    elif summary["exit_code"] != 0:
        problems.append(f"dbt exited {summary['exit_code']} without failing nodes")
    if readings <= 0:
        problems.append("zero readings extracted")
    if problems:
        raise QualityGateError("quality gate failed: " + "; ".join(problems))
    counts = summary["counts"]
    report = (
        f"quality gate passed: {counts['pass']} pass, {counts['success']} success, "
        f"{counts['warn']} warn; {readings} readings"
    )
    if summary["warnings"]:
        report += "\nwarnings: " + ", ".join(summary["warnings"])
    log.info("%s", report)
    return report
