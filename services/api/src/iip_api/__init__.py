"""FastAPI backend: history, live state, analytics, model performance, SSE."""

import os

# MLflow prints a hint for AI agents on some errors; the API logs its own message instead.
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

__version__ = "0.1.0"
