"""Create the runtime base schema when bootstrapping an empty database.

Revision ID: 20261216_00
Revises:
"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_00"
down_revision = None
branch_labels = None
depends_on = None


def _schema() -> str | None:
    return "public" if op.get_bind().dialect.name == "postgresql" else None


def _has_table(name: str) -> bool:
    return sa.inspect(op.get_bind()).has_table(name, schema=_schema())


def _create_index_if_missing(
    name: str,
    table: str,
    columns: list[str],
    *,
    unique: bool = False,
) -> None:
    schema = _schema()
    indexes = {item["name"] for item in sa.inspect(op.get_bind()).get_indexes(
        table, schema=schema
    )}
    if name not in indexes:
        op.create_index(name, table, columns, unique=unique, schema=schema)


def upgrade() -> None:
    if not _has_table("devices"):
        op.create_table(
            "devices",
            sa.Column("device_id", sa.Text(), primary_key=True),
            sa.Column("device_name", sa.Text(), nullable=False),
            sa.Column("location", sa.Text(), nullable=True),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            schema=_schema(),
        )

    if not _has_table("raw_files"):
        op.create_table(
            "raw_files",
            sa.Column(
                "id",
                sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
                primary_key=True,
                autoincrement=True,
            ),
            sa.Column("file_name", sa.Text(), nullable=False),
            sa.Column("file_hash", sa.String(length=64), nullable=False),
            sa.Column("source_type", sa.String(length=16), nullable=False),
            sa.Column(
                "processing_status",
                sa.String(length=32),
                nullable=False,
                server_default="registered",
            ),
            sa.Column(
                "received_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.CheckConstraint(
                "source_type IN ('test', 'live', 'historical')",
                name="raw_files_source_type_check",
            ),
            sa.UniqueConstraint(
                "source_type", "file_hash", name="raw_files_source_hash"
            ),
            schema=_schema(),
        )

    if not _has_table("readings"):
        op.create_table(
            "readings",
            sa.Column(
                "id",
                sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
                primary_key=True,
                autoincrement=True,
            ),
            sa.Column("device_id", sa.Text(), nullable=False),
            sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("flow_rate", sa.Numeric(), nullable=True),
            sa.Column("total_volume", sa.Numeric(), nullable=True),
            sa.Column("flow_unit", sa.Text(), nullable=True),
            sa.Column("volume_unit", sa.Text(), nullable=True),
            sa.Column("status", sa.Text(), nullable=True),
            sa.Column("source_type", sa.String(length=16), nullable=False),
            sa.Column("raw_file_id", sa.BigInteger(), nullable=True),
            sa.Column(
                "received_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.CheckConstraint(
                "source_type IN ('test', 'live', 'historical')",
                name="readings_source_type_check",
            ),
            sa.ForeignKeyConstraint(
                ["device_id"],
                [f"{_schema() + '.' if _schema() else ''}devices.device_id"],
                name="readings_device_id_fkey",
            ),
            sa.ForeignKeyConstraint(
                ["raw_file_id"],
                [f"{_schema() + '.' if _schema() else ''}raw_files.id"],
                name="readings_raw_file_id_fkey",
            ),
            sa.UniqueConstraint(
                "device_id", "recorded_at", "source_type",
                name="readings_source_timestamp",
            ),
            schema=_schema(),
        )

    _create_index_if_missing(
        "devices_name_idx", "devices", ["device_name", "device_id"]
    )
    _create_index_if_missing(
        "readings_device_recorded_desc_idx",
        "readings",
        ["device_id", sa.text("recorded_at DESC"), sa.text("id DESC")],
    )
    _create_index_if_missing(
        "readings_recorded_desc_idx",
        "readings",
        [sa.text("recorded_at DESC"), sa.text("id DESC")],
    )
    _create_index_if_missing(
        "readings_source_recorded_idx",
        "readings",
        ["source_type", sa.text("recorded_at DESC")],
    )
    _create_index_if_missing(
        "raw_files_status_received_idx",
        "raw_files",
        ["processing_status"],
    )


def downgrade() -> None:
    raise RuntimeError(
        "The base schema contains application data; restore a verified backup "
        "instead of dropping it."
    )
