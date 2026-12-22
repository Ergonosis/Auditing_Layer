"""Read unification Gold-equivalent tables from local Postgres schema 008."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

import pandas as pd

from src.db.postgres_client import AuditingPostgresClient
from src.utils.logging import get_logger

logger = get_logger(__name__)

_TXN_COLUMNS = [
    "txn_id",
    "vendor",
    "amount",
    "date",
    "category",
    "source",
    "account_id",
    "ingested_at",
]


class PostgresUnificationReader:
    """Read-only client for unification.* tables on local ergonosis."""

    def __init__(self, client: Optional[AuditingPostgresClient] = None):
        self._client = client or AuditingPostgresClient()

    def get_transactions(self, since_timestamp=None) -> pd.DataFrame:
        table = self._client.table("unification", "transactions")
        sql = (
            f"SELECT transaction_id, "
            f"COALESCE(merchant_name, name, 'Unknown') AS vendor, "
            f"amount, date, category, source, account_id, ingested_at "
            f"FROM {table} WHERE organization_id = %s"
        )
        params: list = [self._client.organization_id]
        if since_timestamp is not None:
            sql += " AND ingested_at > %s"
            params.append(since_timestamp)
        try:
            rows = self._client.fetchall(sql, params)
            if not rows:
                return pd.DataFrame(columns=_TXN_COLUMNS)
            df = pd.DataFrame(rows)
            df = df.rename(columns={"transaction_id": "txn_id"})
            logger.info(f"PostgresUnificationReader loaded {len(df)} transactions")
            return df
        except Exception as exc:
            logger.error(f"Failed to read transactions: {exc}")
            return pd.DataFrame(columns=_TXN_COLUMNS)

    def get_linked_transaction_ids(self) -> set:
        table = self._client.table("unification", "entity_links")
        sql = (
            f"SELECT DISTINCT source_id FROM {table} "
            f"WHERE organization_id = %s AND source_type = 'transaction' AND is_current = 1"
        )
        try:
            rows = self._client.fetchall(sql, (self._client.organization_id,))
            return {row["source_id"] for row in rows if row.get("source_id") is not None}
        except Exception as exc:
            logger.warning(f"Failed to read entity_links: {exc}")
            return set()

    def get_unmatched_transaction_ids(self) -> set:
        table = self._client.table("unification", "match_exceptions")
        sql = (
            f"SELECT entity_id FROM {table} "
            f"WHERE organization_id = %s AND exception_kind = 'unmatched' "
            f"AND entity_type = 'transaction'"
        )
        try:
            rows = self._client.fetchall(sql, (self._client.organization_id,))
            return {row["entity_id"] for row in rows if row.get("entity_id") is not None}
        except Exception as exc:
            logger.warning(f"Failed to read match_exceptions: {exc}")
            return set()

    def get_last_unification_run_timestamp(self) -> Optional[datetime]:
        table = self._client.table("unification", "pipeline_runs")
        sql = (
            f"SELECT MAX(start_time) AS start_time FROM {table} "
            f"WHERE organization_id = %s AND status IN ('success', 'partial')"
        )
        try:
            row = self._client.fetchone(sql, (self._client.organization_id,))
            if row is None or row.get("start_time") is None:
                return None
            ts = row["start_time"]
            if isinstance(ts, datetime):
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                return ts
            ts = datetime.fromisoformat(str(ts))
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return ts
        except Exception as exc:
            logger.warning(f"Failed to read pipeline_runs: {exc}")
            return None


def get_unification_reader():
    """Return the local Postgres reader or the Databricks GoldTableReader."""
    from src.db.backend import uses_postgres

    if uses_postgres():
        return PostgresUnificationReader()
    from src.db.gold_table_reader import GoldTableReader

    return GoldTableReader()


def load_transactions_fallback() -> pd.DataFrame:
    """Load transactions for tool fallbacks when the preload cache is empty."""
    from src.db.backend import uses_postgres

    if uses_postgres():
        return PostgresUnificationReader().get_transactions()
    from src.tools.databricks_client import query_gold_tables

    return query_gold_tables("SELECT * FROM ergonosis.unification.transactions")
