"""Create durable ingestion queue and transactional checkpoints.

Revision ID: 20261216_02
Revises: 20261208_01
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261216_02"
down_revision = "20261208_01"
branch_labels = None
depends_on = None


def _schema() -> str | None:
    return "public" if op.get_bind().dialect.name == "postgresql" else None


def _has_table(name: str) -> bool:
    return sa.inspect(op.get_bind()).has_table(name, schema=_schema())


def upgrade() -> None:
    if not _has_table("ingestion_outbox"):
        op.create_table(
            "ingestion_outbox",
            sa.Column(
                "id",
                sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
                primary_key=True,
                autoincrement=True,
            ),
            sa.Column("message_id", sa.Uuid(as_uuid=False), nullable=False),
            sa.Column("dedupe_key", sa.Text(), nullable=False),
            sa.Column(
                "payload",
                sa.JSON().with_variant(JSONB(), "postgresql"),
                nullable=False,
            ),
            sa.Column(
                "state",
                sa.String(length=16),
                nullable=False,
                server_default="ready",
            ),
            sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
            sa.Column(
                "available_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.Column("lease_owner", sa.Text(), nullable=True),
            sa.Column("lease_token", sa.Uuid(as_uuid=False), nullable=True),
            sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True),
            sa.Column("error", sa.Text(), nullable=True),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.CheckConstraint(
                "state IN ('ready', 'processing', 'done', 'dead_letter')",
                name="ingestion_outbox_state_check",
            ),
            sa.CheckConstraint(
                "attempts >= 0", name="ingestion_outbox_attempts_nonnegative"
            ),
            sa.UniqueConstraint("message_id", name="ingestion_outbox_message_id_key"),
            sa.UniqueConstraint("dedupe_key", name="ingestion_outbox_dedupe_key_key"),
            schema=_schema(),
        )
    if not _has_table("ingestion_checkpoints"):
        op.create_table(
            "ingestion_checkpoints",
            sa.Column("database_identity", sa.Text(), nullable=False),
            sa.Column("environment_id", sa.Text(), nullable=False),
            sa.Column("source_type", sa.String(length=16), nullable=False),
            sa.Column("raw_file_id", sa.BigInteger(), nullable=False),
            sa.Column("file_hash", sa.String(length=64), nullable=False),
            sa.Column("parser_version", sa.Text(), nullable=False),
            sa.Column(
                "last_committed_row",
                sa.BigInteger(),
                nullable=False,
                server_default="0",
            ),
            sa.Column(
                "inserted_readings",
                sa.BigInteger(),
                nullable=False,
                server_default="0",
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.CheckConstraint(
                "source_type IN ('test', 'live', 'historical')",
                name="ingestion_checkpoints_source_type_check",
            ),
            sa.CheckConstraint(
                "length(file_hash) = 64",
                name="ingestion_checkpoints_file_hash_length",
            ),
            sa.CheckConstraint(
                "last_committed_row >= 0",
                name="ingestion_checkpoints_last_row_nonnegative",
            ),
            sa.CheckConstraint(
                "inserted_readings >= 0",
                name="ingestion_checkpoints_inserted_nonnegative",
            ),
            sa.ForeignKeyConstraint(
                ["raw_file_id"],
                [f"{_schema() + '.' if _schema() else ''}raw_files.id"],
                name="ingestion_checkpoints_raw_file_id_fkey",
                ondelete="CASCADE",
            ),
            sa.PrimaryKeyConstraint(
                "database_identity",
                "environment_id",
                "source_type",
                "raw_file_id",
                "file_hash",
                "parser_version",
                name="ingestion_checkpoints_pkey",
            ),
            schema=_schema(),
        )

    schema = _schema()
    indexes = {item["name"] for item in sa.inspect(op.get_bind()).get_indexes(
        "ingestion_outbox", schema=schema
    )}
    if "ingestion_outbox_ready_idx" not in indexes:
        op.create_index(
            "ingestion_outbox_ready_idx",
            "ingestion_outbox",
            ["state", "available_at", "id"],
            schema=schema,
        )


def downgrade() -> None:
    raise RuntimeError(
        "Ingestion history is durable application state; preserve it and use a "
        "forward migration rather than dropping these tables."
    )
