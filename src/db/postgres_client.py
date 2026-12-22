"""PostgreSQL client for local Auditing_Layer runs against database ergonosis.

Connects as auditing_app, scopes every connection to AUDITING_ORGANIZATION_ID,
and validates that Extraction_Layer schema 008 tables are present. Schema
creation is owned by Extraction_Layer migrations; this client never issues DDL.
"""

from __future__ import annotations

import os
import re
from contextlib import contextmanager
from typing import Any, Iterator, Optional
from urllib.parse import unquote, urlparse

from src.utils.errors import ConfigurationError, DatabaseError
from src.utils.logging import get_logger

logger = get_logger(__name__)

DEFAULT_DATABASE_URL = "postgresql://auditing_app:portal@localhost:5434/ergonosis"
DEFAULT_ORGANIZATION_ID = "1"

_SAFE_IDENTIFIER = re.compile(r"^[a-zA-Z0-9_]+$")
_AUDITING_TABLES = ("flags", "audit_trail", "workflow_state")
_UNIFICATION_TABLES = ("transactions", "entity_links", "match_exceptions", "pipeline_runs")


def parse_conninfo(database_url: str) -> dict[str, Any]:
    parsed = urlparse(database_url)
    if parsed.scheme not in {"postgresql", "postgres"}:
        raise ConfigurationError("AUDITING_DATABASE_URL must be a postgresql:// URL")
    if not parsed.hostname or not parsed.path or parsed.path == "/":
        raise ConfigurationError("AUDITING_DATABASE_URL must include host and database name")
    return {
        "host": parsed.hostname,
        "port": parsed.port or 5432,
        "dbname": parsed.path.lstrip("/"),
        "user": unquote(parsed.username) if parsed.username else None,
        "password": unquote(parsed.password) if parsed.password else None,
    }


class AuditingPostgresClient:
    """Connection helper with tenant RLS session config."""

    def __init__(
        self,
        database_url: Optional[str] = None,
        organization_id: Optional[int | str] = None,
        validate: bool = True,
    ):
        url = database_url or os.getenv("AUDITING_DATABASE_URL") or DEFAULT_DATABASE_URL
        org_raw = (
            organization_id
            if organization_id is not None
            else os.getenv("AUDITING_ORGANIZATION_ID", DEFAULT_ORGANIZATION_ID)
        )
        if org_raw is None or str(org_raw).strip() == "":
            raise ConfigurationError("AUDITING_ORGANIZATION_ID is not set")
        try:
            self.organization_id = int(org_raw)
        except (TypeError, ValueError) as exc:
            raise ConfigurationError("AUDITING_ORGANIZATION_ID must be an integer") from exc

        self.database_url = url
        self._conninfo = parse_conninfo(url)
        if validate:
            self._validate()

    def _connect_raw(self):
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:
            raise DatabaseError("psycopg is required for local Postgres runs") from exc
        try:
            return psycopg.connect(row_factory=dict_row, **self._conninfo)
        except Exception as exc:
            raise DatabaseError(f"PostgreSQL connection failed: {exc}") from exc

    def _validate(self) -> None:
        try:
            with self._connect_raw() as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM core.organizations WHERE id = %s",
                    (self.organization_id,),
                )
                if cur.fetchone() is None:
                    raise ConfigurationError(
                        f"organization_id {self.organization_id} is not present in core.organizations"
                    )
                cur.execute(
                    """
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE (table_schema = 'auditing' AND table_name = ANY(%s))
                       OR (table_schema = 'unification' AND table_name = ANY(%s))
                    """,
                    (list(_AUDITING_TABLES), list(_UNIFICATION_TABLES)),
                )
                found = {(row["table_schema"], row["table_name"]) for row in cur.fetchall()}
                missing = [
                    f"auditing.{name}"
                    for name in _AUDITING_TABLES
                    if ("auditing", name) not in found
                ] + [
                    f"unification.{name}"
                    for name in _UNIFICATION_TABLES
                    if ("unification", name) not in found
                ]
                if missing:
                    raise ConfigurationError(
                        "ergonosis is missing required tables: " + ", ".join(missing)
                    )
        except ConfigurationError:
            raise
        except DatabaseError:
            raise
        except Exception as exc:
            raise DatabaseError(f"PostgreSQL tenant validation failed: {exc}") from exc

    @contextmanager
    def connect(self) -> Iterator[Any]:
        conn = self._connect_raw()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT set_config('search_path', %s, true)",
                    ("auditing, unification, public",),
                )
                cur.execute(
                    "SELECT set_config('app.current_org_id', %s, true)",
                    (str(self.organization_id),),
                )
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def execute(self, sql: str, params: tuple | list = ()) -> None:
        try:
            with self.connect() as conn, conn.cursor() as cur:
                cur.execute(sql, params)
        except DatabaseError:
            raise
        except Exception as exc:
            raise DatabaseError(f"PostgreSQL write failed: {exc}") from exc

    def fetchall(self, sql: str, params: tuple | list = ()) -> list[dict[str, Any]]:
        try:
            with self.connect() as conn, conn.cursor() as cur:
                cur.execute(sql, params)
                return list(cur.fetchall())
        except DatabaseError:
            raise
        except Exception as exc:
            raise DatabaseError(f"PostgreSQL read failed: {exc}") from exc

    def fetchone(self, sql: str, params: tuple | list = ()) -> Optional[dict[str, Any]]:
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def table(self, schema: str, name: str) -> str:
        if not _SAFE_IDENTIFIER.match(schema) or not _SAFE_IDENTIFIER.match(name):
            raise DatabaseError(f"Unsafe table identifier: {schema}.{name}")
        return f"{schema}.{name}"
