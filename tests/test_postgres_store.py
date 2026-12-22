"""Tests for local Postgres reader/writer. Live DB tests skip if ergonosis is down."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.db.backend import uses_postgres
from src.db.postgres_client import AuditingPostgresClient, parse_conninfo
from src.db.postgres_reader import PostgresUnificationReader
from src.db.postgres_writer import AuditPostgresWriter
from src.utils.errors import ConfigurationError


LIVE_URL = os.getenv(
    "AUDITING_DATABASE_URL_TEST",
    "postgresql://auditing_app:portal@localhost:5434/ergonosis",
)


def _live_client():
    try:
        return AuditingPostgresClient(database_url=LIVE_URL, organization_id=1)
    except Exception as exc:
        pytest.skip(f"local ergonosis Postgres unavailable: {exc}")


class TestBackendSelection:
    def test_postgres_off_for_demo(self, monkeypatch):
        monkeypatch.setenv("DEMO_MODE", "true")
        monkeypatch.setenv("STATE_BACKEND", "postgres")
        monkeypatch.setenv("AUDITING_DATABASE_URL", LIVE_URL)
        assert uses_postgres() is False

    def test_postgres_off_for_production(self, monkeypatch):
        monkeypatch.setenv("ENVIRONMENT", "production")
        monkeypatch.setenv("STATE_BACKEND", "postgres")
        assert uses_postgres() is False

    def test_postgres_on_for_local_state_backend(self, monkeypatch):
        monkeypatch.delenv("DEMO_MODE", raising=False)
        monkeypatch.delenv("ENVIRONMENT", raising=False)
        monkeypatch.setenv("STATE_BACKEND", "postgres")
        assert uses_postgres() is True


class TestParseConninfo:
    def test_parses_default_url(self):
        info = parse_conninfo("postgresql://auditing_app:portal@localhost:5434/ergonosis")
        assert info["host"] == "localhost"
        assert info["port"] == 5434
        assert info["dbname"] == "ergonosis"
        assert info["user"] == "auditing_app"

    def test_rejects_non_postgres_url(self):
        with pytest.raises(ConfigurationError):
            parse_conninfo("sqlite:///tmp.db")


class TestPostgresReaderQueries:
    def test_get_transactions_maps_columns(self):
        client = MagicMock()
        client.organization_id = 1
        client.table.side_effect = lambda schema, name: f"{schema}.{name}"
        client.fetchall.return_value = [
            {
                "transaction_id": "txn_001",
                "vendor": "Acme",
                "amount": 12.5,
                "date": "2026-01-01",
                "category": "food",
                "source": "plaid",
                "account_id": "acc1",
                "ingested_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
            }
        ]
        reader = PostgresUnificationReader(client=client)
        df = reader.get_transactions()
        assert list(df["txn_id"]) == ["txn_001"]
        sql = client.fetchall.call_args[0][0]
        assert "unification.transactions" in sql
        assert "COALESCE(merchant_name, name, 'Unknown')" in sql

    def test_unmatched_ids_use_match_exceptions(self):
        client = MagicMock()
        client.organization_id = 1
        client.table.side_effect = lambda schema, name: f"{schema}.{name}"
        client.fetchall.return_value = [{"entity_id": "txn_009"}]
        reader = PostgresUnificationReader(client=client)
        assert reader.get_unmatched_transaction_ids() == {"txn_009"}
        sql = client.fetchall.call_args[0][0]
        assert "match_exceptions" in sql
        assert "exception_kind = 'unmatched'" in sql

    def test_last_run_uses_pipeline_runs(self):
        client = MagicMock()
        client.organization_id = 1
        client.table.side_effect = lambda schema, name: f"{schema}.{name}"
        ts = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
        client.fetchone.return_value = {"start_time": ts}
        reader = PostgresUnificationReader(client=client)
        assert reader.get_last_unification_run_timestamp() == ts
        sql = client.fetchone.call_args[0][0]
        assert "pipeline_runs" in sql


class TestPostgresWriter:
    def test_write_flag_includes_organization_id(self):
        client = MagicMock()
        client.organization_id = 1
        writer = AuditPostgresWriter(client=client)
        writer.write_flag(
            {
                "flag_id": "flag-1",
                "transaction_id": "txn-1",
                "audit_run_id": "run-1",
                "severity_level": "CRITICAL",
                "confidence_score": 0.8,
                "explanation": "test",
                "supporting_evidence_links": {"contributing_factors": ["high_amount"]},
            }
        )
        sql, params = client.execute.call_args[0]
        assert "organization_id" in sql
        assert params[0] == 1
        assert params[1] == "flag-1"


@pytest.fixture
def live_pg(monkeypatch):
    monkeypatch.setenv("AUDITING_POSTGRES_TEST", "1")
    return _live_client()


class TestLivePostgres:
    def test_reader_loads_org_transactions(self, live_pg):
        reader = PostgresUnificationReader(client=live_pg)
        df = reader.get_transactions()
        assert isinstance(df, pd.DataFrame)
        assert "txn_id" in df.columns
        last_run = reader.get_last_unification_run_timestamp()
        assert last_run is None or isinstance(last_run, datetime)

    def test_flag_insert_includes_org_and_cleans_up(self, live_pg):
        writer = AuditPostgresWriter(client=live_pg)
        flag_id = f"test-{uuid.uuid4()}"
        run_id = f"test-run-{uuid.uuid4()}"
        writer.write_flag(
            {
                "flag_id": flag_id,
                "transaction_id": "txn-live-test",
                "audit_run_id": run_id,
                "severity_level": "INFO",
                "confidence_score": 0.1,
                "explanation": "live postgres test",
                "supporting_evidence_links": "{}",
            }
        )
        try:
            rows = live_pg.fetchall(
                "SELECT organization_id, flag_id FROM auditing.flags "
                "WHERE organization_id = %s AND flag_id = %s",
                (1, flag_id),
            )
            assert len(rows) == 1
            assert rows[0]["organization_id"] == 1
        finally:
            live_pg.execute(
                "DELETE FROM auditing.flags WHERE organization_id = %s AND flag_id = %s",
                (1, flag_id),
            )

    def test_rls_hides_other_org_rows(self, live_pg):
        other = AuditingPostgresClient(
            database_url=LIVE_URL, organization_id=3, validate=True
        )
        org1 = PostgresUnificationReader(client=live_pg).get_transactions()
        org3 = PostgresUnificationReader(client=other).get_transactions()
        if org1.empty:
            pytest.skip("no org 1 transactions to compare")
        org1_ids = set(org1["txn_id"])
        org3_ids = set(org3["txn_id"]) if not org3.empty else set()
        assert org1_ids.isdisjoint(org3_ids)

    def test_auditing_app_cannot_read_extraction_users(self, live_pg):
        with pytest.raises(Exception):
            live_pg.fetchall("SELECT 1 FROM extraction.users LIMIT 1")
