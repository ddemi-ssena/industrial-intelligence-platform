# Why each technology

| Technology | Plain-language role | Why this one here | What would go wrong without it |
|---|---|---|---|
| **Kafka** | A durable, ordered, replayable log of events: a mailroom that keeps a copy of every letter | Decouples the producer from the processors. You can replay history, add new consumers later, and survive consumer crashes. | Producers and consumers would be tightly coupled: if the processor is down, data is lost, and there's no replay. |
| **MongoDB** (time series collections) | A document database; time series collections store "measurement at time T" compactly | The flexible schema suits sensor payloads, and time series collections compress readings and speed up time-range queries | Plain collections use more storage and are slower for time ranges; a relational schema is more rigid for varied sensors |
| **Redis** | An in-memory key-value store: the control-room whiteboard | Very fast reads of current state; atomic counters; pub/sub to push live updates | The dashboard would query MongoDB aggregations on every refresh, which is slow and loads the source of truth |
| **Apache Airflow** | A scheduler that runs pipelines (DAGs) with retries, logs and history | Shows *when* and *whether* each pipeline step ran; manual reruns; dependencies between steps | Cron scripts with no visibility, no retries, no history of failures |
| **dbt** | Version-controlled, tested SQL transformations | Builds staging → intermediate → mart layers with tests (not-null, unique, ranges) and lineage docs | Ad-hoc SQL scripts with no tests, no documentation, no dependency order |
| **DuckDB** | An embedded analytics database (no server) that is very fast on Parquet | Ideal analytical warehouse for a laptop: columnar, zero ops | A warehouse server (e.g. Postgres) would need tuning for analytics, and more RAM |
| **Parquet** | A columnar file format | Compact, typed and fast to scan; the hand-off format between MongoDB, DuckDB and the API | CSV is untyped, slow and large |
| **scikit-learn** | Classic ML library | Isolation Forest and LOF are standard, explainable anomaly detectors | — |
| **MLflow** | Experiment tracking and model registry | Every training run records its parameters, metrics and artifacts; models are versioned; the scorer loads the "champion" | Results scattered across notebooks; no record of which model is deployed or why |
| **FastAPI** | A Python web framework with typed request/response models | Automatic validation plus OpenAPI docs; async support for SSE | Manual validation and hand-written API docs |
| **React + TypeScript** | UI library plus static typing | A typed API client catches mismatches at build time; a rich charting ecosystem | — |
| **Docker Compose** | Runs the multi-container system with one command | Reproducible setup for any reviewer; profiles keep memory manageable | "Works on my machine": every reviewer installs 8 services by hand |
| **uv** | Fast Python package and project manager | One lockfile for all Python services (workspace); pinned Python 3.12 | Version drift between services, slow installs |
