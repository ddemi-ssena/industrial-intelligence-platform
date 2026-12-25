from datetime import datetime

from iip_ml import anomaly as an
from iip_ml.anomaly_report import AnomalySummary, ModelResult, render_anomaly_report
from iip_ml.baseline_report import FailureWindow

WINDOWS = (
    FailureWindow(1, datetime(2020, 4, 18), datetime(2020, 4, 18, 23, 59)),
    FailureWindow(2, datetime(2020, 5, 29), datetime(2020, 5, 30, 6)),
)


def _result(family: str, version: str, detected: tuple[bool, ...], fp: int) -> ModelResult:
    return ModelResult(
        family=family,
        version=version,
        training_rows=1000,
        threshold=0.512345678,
        train_scored=1000,
        train_flagged=5,
        holdout_scored=2000,
        holdout_flagged=40,
        selection=an.Selection(family, detected, sum(detected) / 2, 1500, fp),
    )


def _summary() -> AnomalySummary:
    return AnomalySummary(
        source="data/raw/metropt3.parquet",
        reference="data/reference/failure_intervals.csv",
        boundary=datetime(2020, 4, 11),
        train_rows=1500,
        train_steady=1000,
        holdout_rows=3000,
        holdout_steady=2000,
        windows=WINDOWS,
        results=(
            _result(an.ISOLATION_FOREST, "3", (True, False), 30),
            _result(an.LOF, "4", (True, True), 12),
        ),
        champion=an.LOF,
    )


def test_the_report_names_the_champion_rule_and_metrics() -> None:
    text = render_anomaly_report(_summary())
    assert "**Local Outlier Factor**, `models:/iip_anomaly_detector@champion` = version 4" in text
    assert "looks at the holdout's failure windows" in text
    assert "| Local Outlier Factor (champion) | 4 | detected | detected |" in text
    assert "| Isolation Forest | 3 | detected | missed |" in text
    assert "except Reservoirs" in text and "50 inputs" in text
    assert "2020-04-11 00:00:00" in text and "0.512346" in text


def test_the_report_is_stable_for_the_same_summary() -> None:
    assert render_anomaly_report(_summary()) == render_anomaly_report(_summary())
