"""Support historical measurements and durable upload registration.

Revision ID: 20261208_01
Revises:
"""
from alembic import op
import sqlalchemy as sa

revision = "20261208_01"
down_revision = "20261216_00"
branch_labels = None
depends_on = None


def _replace_source_constraint(table: str, values: tuple[str, ...]) -> None:
    name = f"{table}_source_type_check"
    expression = "source_type IN (" + ", ".join(f"'{value}'" for value in values) + ")"
    if op.get_bind().dialect.name == "sqlite":
        with op.batch_alter_table(table, recreate="always") as batch:
            batch.drop_constraint(name, type_="check")
            batch.create_check_constraint(name, expression)
    else:
        op.drop_constraint(name, table, type_="check")
        op.create_check_constraint(name, table, expression)


def _has_table(table: str) -> bool:
    return sa.inspect(op.get_bind()).has_table(table)


def _has_column(table: str, column: str) -> bool:
    return any(item["name"] == column for item in sa.inspect(op.get_bind()).get_columns(table))


def upgrade() -> None:
    _replace_source_constraint("raw_files", ("test", "live", "historical"))
    _replace_source_constraint("readings", ("test", "live", "historical"))
    if not _has_column("readings", "source_row_number"):
        op.add_column("readings", sa.Column("source_row_number", sa.Integer(), nullable=True))
    if not _has_column("readings", "source_data"):
        op.add_column("readings", sa.Column("source_data", sa.JSON(), nullable=True))

    if not _has_table("uploaded_files"):
        op.create_table(
            "uploaded_files",
            sa.Column(
                "id",
                sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
                primary_key=True,
                autoincrement=True,
            ),
            sa.Column("file_name", sa.Text(), nullable=False),
            sa.Column("file_hash", sa.String(length=64), nullable=False),
            sa.Column("extension", sa.String(length=20), nullable=False),
            sa.Column("size_bytes", sa.BigInteger(), nullable=False),
            sa.Column("processing_status", sa.String(length=32), nullable=False, server_default="registered"),
            sa.Column("media_type", sa.String(length=128), nullable=True),
            sa.Column("metadata", sa.JSON(), nullable=True),
            sa.Column("received_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("error_message", sa.Text(), nullable=True),
            sa.CheckConstraint("size_bytes >= 0", name="uploaded_files_size_nonnegative"),
            sa.CheckConstraint(
                "processing_status IN ('registered', 'processing', 'processed', 'unsupported', 'failed', 'blocked')",
                name="uploaded_files_processing_status_check",
            ),
            sa.UniqueConstraint("file_hash", name="uploaded_files_file_hash_key"),
        )
    if not _has_table("uploaded_file_rows"):
        op.create_table(
            "uploaded_file_rows",
            sa.Column(
                "id",
                sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
                primary_key=True,
                autoincrement=True,
            ),
            sa.Column("uploaded_file_id", sa.BigInteger(), nullable=False),
            sa.Column("source_row_number", sa.Integer(), nullable=False),
            sa.Column("source_timestamp", sa.String(length=128), nullable=True),
            sa.Column("device_label", sa.String(length=128), nullable=True),
            sa.Column("raw_data", sa.JSON(), nullable=False),
            sa.Column("interpretation_status", sa.String(length=32), nullable=False, server_default="unverified"),
            sa.ForeignKeyConstraint(
                ["uploaded_file_id"],
                ["uploaded_files.id"],
                name="uploaded_file_rows_uploaded_file_id_fkey",
            ),
            sa.UniqueConstraint(
                "uploaded_file_id",
                "source_row_number",
                name="uploaded_file_rows_file_row_key",
            ),
            sa.CheckConstraint("source_row_number > 0", name="uploaded_file_rows_row_number_positive"),
            sa.CheckConstraint(
                "interpretation_status IN ('unverified', 'validated', 'imported', 'rejected')",
                name="uploaded_file_rows_interpretation_status_check",
            ),
        )
    inspector = sa.inspect(op.get_bind())
    if "uploaded_files_received_at_idx" not in {item["name"] for item in inspector.get_indexes("uploaded_files")}:
        op.create_index("uploaded_files_received_at_idx", "uploaded_files", ["received_at"])
    if "uploaded_files_status_idx" not in {item["name"] for item in inspector.get_indexes("uploaded_files")}:
        op.create_index("uploaded_files_status_idx", "uploaded_files", ["processing_status"])
    if "readings_source_file_idx" not in {item["name"] for item in inspector.get_indexes("readings")}:
        op.create_index("readings_source_file_idx", "readings", ["raw_file_id", "source_row_number"])
    if "uploaded_file_rows_file_idx" not in {item["name"] for item in inspector.get_indexes("uploaded_file_rows")}:
        op.create_index("uploaded_file_rows_file_idx", "uploaded_file_rows", ["uploaded_file_id"])


def downgrade() -> None:
    connection = op.get_bind()
    historical_count = connection.execute(sa.text(
        "SELECT count(*) FROM public.readings WHERE source_type='historical'"
    )).scalar_one()
    if historical_count:
        raise RuntimeError("Cannot downgrade while historical readings exist; preserve data.")
    provenance_count = connection.execute(sa.text(
        "SELECT count(*) FROM public.readings WHERE source_row_number IS NOT NULL OR source_data IS NOT NULL"
    )).scalar_one()
    if provenance_count:
        raise RuntimeError("Cannot downgrade while reading provenance exists; preserve data.")
    inspector = sa.inspect(connection)
    reading_indexes = {item["name"] for item in inspector.get_indexes("readings")}
    if "readings_source_file_idx" in reading_indexes:
        op.drop_index("readings_source_file_idx", table_name="readings")
    if op.get_bind().dialect.name == "sqlite":
        with op.batch_alter_table("readings", recreate="always") as batch:
            if _has_column("readings", "source_row_number"):
                batch.drop_column("source_row_number")
            if _has_column("readings", "source_data"):
                batch.drop_column("source_data")
    else:
        if _has_column("readings", "source_row_number"):
            op.drop_column("readings", "source_row_number")
        if _has_column("readings", "source_data"):
            op.drop_column("readings", "source_data")
    _replace_source_constraint("readings", ("test", "live"))
    _replace_source_constraint("raw_files", ("test", "live"))
    # Keep uploaded_files so file-registration history is never destroyed.
