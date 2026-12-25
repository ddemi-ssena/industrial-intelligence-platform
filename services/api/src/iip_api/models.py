"""Model performance from the MLflow registry (docs/api.md, docs/mlflow.md).

Every registered version of `iip_anomaly_detector`, newest first, with its run's `family` param
and metrics, and which version carries the `champion` alias. Only reads the registry.
"""

import math
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from mlflow.exceptions import MlflowException

REGISTERED_MODEL: Final = "iip_anomaly_detector"
ALIAS: Final = "champion"
_GONE: Final = "RESOURCE_DOES_NOT_EXIST"


class RegistryUnavailableError(Exception):
    """MLflow cannot be reached, timed out, or answered with an error."""


class Registry(Protocol):
    """The read methods of `MlflowClient` this module uses."""

    def get_registered_model(self, name: str) -> Any: ...

    def search_model_versions(self, filter_string: str) -> Any: ...

    def get_run(self, run_id: str) -> Any: ...


def _iso_ms(epoch_ms: int) -> str:
    moment = datetime.fromtimestamp(epoch_ms / 1000, UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{epoch_ms % 1000:03d}Z"


def _metrics(values: Mapping[str, float]) -> dict[str, float | None]:
    return {k: (float(v) if math.isfinite(v) else None) for k, v in sorted(values.items())}


def _run(registry: Registry, run_id: str | None) -> tuple[str | None, dict[str, float | None]]:
    """The run's `family` param and metrics; `(None, {})` without a run or when it is gone."""
    if not run_id:
        return None, {}
    try:
        run = registry.get_run(run_id)
    except MlflowException as exc:
        if exc.error_code == _GONE:
            return None, {}
        raise
    return run.data.params.get("family"), _metrics(run.data.metrics)


def _version(registry: Registry, mv: Any, aliases: list[str]) -> dict[str, Any]:
    run_id = mv.run_id or None
    family, metrics = _run(registry, run_id)
    return {
        "version": str(mv.version),
        "aliases": aliases,
        "is_champion": ALIAS in aliases,
        "status": str(mv.status),
        "created_at": _iso_ms(int(mv.creation_timestamp)),
        "run_id": run_id,
        "family": family,
        "metrics": metrics,
    }


def performance(registry: Registry, name: str = REGISTERED_MODEL) -> dict[str, Any]:
    """Every version of `name` with its metrics; raises `RegistryUnavailableError`."""
    try:
        try:
            # Version search returns no aliases (MLflow 3.19); the registered model has them all.
            by_alias: Mapping[str, str] = registry.get_registered_model(name).aliases or {}
        except MlflowException as exc:
            if exc.error_code == _GONE:
                return {"model_name": name, "champion_version": None, "versions": []}
            raise
        aliases: dict[str, list[str]] = {}
        for alias, version in sorted(by_alias.items()):
            aliases.setdefault(str(version), []).append(alias)
        found = list(registry.search_model_versions(f"name='{name}'"))
        versions = [
            _version(registry, mv, aliases.get(str(mv.version), []))
            for mv in sorted(found, key=lambda v: -int(v.version))
        ]
    except (MlflowException, OSError) as exc:  # requests' connection errors are OSErrors
        raise RegistryUnavailableError(type(exc).__name__) from exc
    champion = next((v["version"] for v in versions if v["is_champion"]), None)
    return {"model_name": name, "champion_version": champion, "versions": versions}
