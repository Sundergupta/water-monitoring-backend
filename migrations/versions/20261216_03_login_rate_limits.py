"""Add shared durable login-attempt throttling.

Revision ID: 20261216_03
Revises: 20261216_02
"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_03"
down_revision = "20261216_02"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "auth_login_attempts",
        sa.Column("subject_hash", sa.String(length=64), primary_key=True),
        sa.Column("window_started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("blocked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="auth_login_attempts_count_nonnegative",
        ),
        sa.CheckConstraint(
            "length(subject_hash) = 64",
            name="auth_login_attempts_hash_length",
        ),
    )
    op.create_index(
        "auth_login_attempts_updated_idx",
        "auth_login_attempts",
        ["updated_at"],
    )


def downgrade() -> None:
    op.drop_index("auth_login_attempts_updated_idx", table_name="auth_login_attempts")
    op.drop_table("auth_login_attempts")
