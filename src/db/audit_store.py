"""Route audit persistence to Postgres locally and Databricks in production."""

from typing import Any, Dict, Optional

from src.db.backend import uses_postgres


def write_flag(flag_data: Dict[str, Any]) -> None:
    if uses_postgres():
        from src.db.postgres_writer import write_flag as _write
    else:
        from src.db.databricks_writer import write_flag as _write
    _write(flag_data)


def write_audit_trail_entry(entry: Dict[str, Any]) -> None:
    if uses_postgres():
        from src.db.postgres_writer import write_audit_trail_entry as _write
    else:
        from src.db.databricks_writer import write_audit_trail_entry as _write
    _write(entry)


def write_workflow_state(audit_run_id: str, state: Dict[str, Any]) -> None:
    if uses_postgres():
        from src.db.postgres_writer import write_workflow_state as _write
    else:
        from src.db.databricks_writer import write_workflow_state as _write
    _write(audit_run_id, state)


def read_workflow_state(audit_run_id: str) -> Optional[Dict[str, Any]]:
    if uses_postgres():
        from src.db.postgres_writer import read_workflow_state as _read
    else:
        from src.db.databricks_writer import read_workflow_state as _read
    return _read(audit_run_id)
