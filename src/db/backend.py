"""Runtime backend selection for local Postgres, Databricks, and CSV demo."""

import os


def is_demo_mode() -> bool:
    return os.getenv("DEMO_MODE") == "true" or os.getenv("ENVIRONMENT") == "demo"


def is_production() -> bool:
    return os.getenv("ENVIRONMENT") == "production"


def uses_postgres() -> bool:
    """Local non-demo Postgres path.

    Production stays on Databricks. The CSV demo stays on fixtures.
    Local Postgres is selected by STATE_BACKEND=postgres or AUDITING_DATABASE_URL.
    """
    if is_demo_mode() or is_production():
        return False
    if os.getenv("STATE_BACKEND", "").lower() == "postgres":
        return True
    return bool(os.getenv("AUDITING_DATABASE_URL"))
