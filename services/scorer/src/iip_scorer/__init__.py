"""Online anomaly scoring of processed sensor events."""

import os

# MLflow prints a hint for coding agents on import; it is noise in a service's output. An
# explicit setting in the environment wins.
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

__version__ = "0.1.0"
