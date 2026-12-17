"""Add worker liveness and precise ingestion completion timestamps.

Revision ID: 20261216_06
Revises: 20261216_05
"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_06"
down_revision = "20261216_05"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != "postgresql":
        raise RuntimeError("Worker health telemetry requires PostgreSQL")
    op.add_column(
        "raw_files",
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        schema="public",
    )
    op.create_index(
        "raw_files_processed_at_idx",
        "raw_files",
        ["processed_at"],
        schema="public",
    )
    op.create_table(
        "ingestion_worker_heartbeats",
        sa.Column("worker_id", sa.Text(), primary_key=True),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("stopped_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "state IN ('running', 'stopped')",
            name="ingestion_worker_heartbeats_state_check",
        ),
    )
    op.create_index(
        "ingestion_worker_heartbeats_seen_idx",
        "ingestion_worker_heartbeats",
        ["state", "last_seen_at"],
    )


def downgrade() -> None:
    raise RuntimeError(
        "Worker liveness and ingestion completion telemetry is operational "
        "history; use forward recovery instead of deleting it."
    )
