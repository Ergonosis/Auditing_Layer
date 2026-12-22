"""PostgreSQL write client for auditing.flags, audit_trail, and workflow_state."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from src.db.postgres_client import AuditingPostgresClient
from src.utils.errors import DatabaseError
from src.utils.logging import get_logger

logger = get_logger(__name__)


class AuditPostgresWriter:
    """Write layer for auditing.* on local ergonosis. Does not create tables."""

    def __init__(self, client: Optional[AuditingPostgresClient] = None):
        self._client = client or AuditingPostgresClient()

    def write_flag(self, flag_data: Dict[str, Any]) -> None:
        now = datetime.now(timezone.utc)
        evidence = flag_data.get("supporting_evidence_links", "")
        if isinstance(evidence, dict):
            evidence = json.dumps(evidence)
        created_at = flag_data.get("created_at", now)
        sql = """
            INSERT INTO auditing.flags (
                organization_id, flag_id, transaction_id, audit_run_id, severity_level,
                confidence_score, explanation, supporting_evidence_links,
                created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        self._client.execute(
            sql,
            (
                self._client.organization_id,
                flag_data["flag_id"],
                flag_data["transaction_id"],
                flag_data["audit_run_id"],
                flag_data["severity_level"],
                float(flag_data.get("confidence_score", 1.0)),
                flag_data["explanation"],
                evidence,
                created_at,
                now,
            ),
        )
        logger.info(
            "Flag persisted to Postgres",
            flag_id=flag_data["flag_id"],
            transaction_id=flag_data["transaction_id"],
        )

    def write_audit_trail_entry(self, entry: Dict[str, Any]) -> None:
        sql = """
            INSERT INTO auditing.audit_trail (
                organization_id, audit_run_id, log_sequence_number, agent_name, tool_called,
                timestamp, execution_time_ms, input_data, output_summary,
                llm_model, llm_tokens_used, llm_cost_dollars,
                error_message, error_stack_trace, decision_chain
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        self._client.execute(
            sql,
            (
                self._client.organization_id,
                entry["audit_run_id"],
                int(entry["log_sequence_number"]),
                entry["agent_name"],
                entry["tool_called"],
                entry.get("timestamp", datetime.now(timezone.utc)),
                entry.get("execution_time_ms"),
                json.dumps(entry.get("input_data")) if entry.get("input_data") else None,
                json.dumps(entry.get("output_summary")) if entry.get("output_summary") else None,
                entry.get("llm_model"),
                entry.get("llm_tokens_used"),
                entry.get("llm_cost_dollars"),
                entry.get("error_message"),
                entry.get("error_stack_trace"),
                json.dumps(entry.get("decision_chain")) if entry.get("decision_chain") else None,
            ),
        )

    def write_workflow_state(self, audit_run_id: str, state: Dict[str, Any]) -> None:
        now = datetime.now(timezone.utc)
        org_id = self._client.organization_id
        try:
            with self._client.connect() as conn, conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM auditing.workflow_state "
                    "WHERE organization_id = %s AND audit_run_id = %s",
                    (org_id, audit_run_id),
                )
                cur.execute(
                    """
                    INSERT INTO auditing.workflow_state (
                        organization_id, audit_run_id, workflow_status, current_agent,
                        completed_agents, pending_agents, intermediate_results,
                        created_at, updated_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        org_id,
                        audit_run_id,
                        state.get("status", "in_progress"),
                        state.get("current_agent"),
                        json.dumps(state.get("completed_agents", [])),
                        json.dumps(state.get("pending_agents", [])),
                        json.dumps(state, default=str),
                        now,
                        now,
                    ),
                )
        except Exception as exc:
            raise DatabaseError(f"PostgreSQL workflow_state write failed: {exc}") from exc
        logger.info(
            "Workflow state persisted to Postgres",
            audit_run_id=audit_run_id,
            status=state.get("status"),
        )

    def read_workflow_state(self, audit_run_id: str) -> Optional[Dict[str, Any]]:
        sql = """
            SELECT workflow_status, current_agent, completed_agents,
                   pending_agents, intermediate_results
            FROM auditing.workflow_state
            WHERE organization_id = %s AND audit_run_id = %s
            LIMIT 1
        """
        try:
            row = self._client.fetchone(sql, (self._client.organization_id, audit_run_id))
            if row is None:
                return None
            payload = json.loads(row["intermediate_results"] or "{}")
            if isinstance(payload, dict) and payload:
                payload.setdefault("status", row["workflow_status"])
                return payload
            return {
                "status": row["workflow_status"],
                "current_agent": row["current_agent"],
                "completed_agents": json.loads(row["completed_agents"] or "[]"),
                "pending_agents": json.loads(row["pending_agents"] or "[]"),
                "intermediate_results": {},
            }
        except Exception as exc:
            logger.error(
                "Failed to read workflow state from Postgres",
                error=str(exc),
                audit_run_id=audit_run_id,
            )
            return None

    def list_recent_flags(self, days: int = 7):
        import pandas as pd

        sql = """
            SELECT flag_id, transaction_id, severity_level, explanation,
                   human_decision, reviewed, created_at
            FROM auditing.flags
            WHERE organization_id = %s
              AND created_at > NOW() - (%s * INTERVAL '1 day')
        """
        rows = self._client.fetchall(sql, (self._client.organization_id, days))
        return pd.DataFrame(rows)

    def close(self) -> None:
        return None


_writer: Optional[AuditPostgresWriter] = None


def _get_writer() -> AuditPostgresWriter:
    global _writer
    if _writer is None:
        _writer = AuditPostgresWriter()
    return _writer


def write_flag(flag_data: Dict[str, Any]) -> None:
    try:
        _get_writer().write_flag(flag_data)
    except Exception as exc:
        logger.error(
            "Failed to persist flag to Postgres",
            error=str(exc),
            flag_id=flag_data.get("flag_id"),
        )


def write_audit_trail_entry(entry: Dict[str, Any]) -> None:
    try:
        _get_writer().write_audit_trail_entry(entry)
    except Exception as exc:
        logger.error("Failed to persist audit trail entry to Postgres", error=str(exc))


def write_workflow_state(audit_run_id: str, state: Dict[str, Any]) -> None:
    try:
        _get_writer().write_workflow_state(audit_run_id, state)
    except Exception as exc:
        logger.error(
            "Failed to persist workflow state to Postgres",
            error=str(exc),
            audit_run_id=audit_run_id,
        )
        raise


def read_workflow_state(audit_run_id: str) -> Optional[Dict[str, Any]]:
    return _get_writer().read_workflow_state(audit_run_id)
