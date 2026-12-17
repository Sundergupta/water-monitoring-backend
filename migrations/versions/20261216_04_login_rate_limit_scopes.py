"""Add scoped login rate limits for accounts and trusted clients.

Revision ID: 20261216_04
Revises: 20261216_03
"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_04"
down_revision = "20261216_03"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "auth_login_rate_limits",
        sa.Column("dimension", sa.String(length=16), nullable=False),
        sa.Column("subject_hash", sa.String(length=64), nullable=False),
        sa.Column("window_started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("blocked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("trusted_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.CheckConstraint(
            "dimension IN ('account', 'client')",
            name="auth_login_rate_limits_dimension_check",
        ),
        sa.CheckConstraint(
            "length(subject_hash) = 64",
            name="auth_login_rate_limits_hash_length",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="auth_login_rate_limits_count_nonnegative",
        ),
        sa.PrimaryKeyConstraint(
            "dimension",
            "subject_hash",
            name="auth_login_rate_limits_pkey",
        ),
    )
    op.create_index(
        "auth_login_rate_limits_updated_idx",
        "auth_login_rate_limits",
        ["dimension", "updated_at"],
    )
    op.execute("""
        INSERT INTO public.auth_login_rate_limits
            (dimension, subject_hash, window_started_at, attempt_count,
             blocked_until, updated_at)
        SELECT 'account', subject_hash, window_started_at, attempt_count,
               blocked_until, updated_at
        FROM public.auth_login_attempts
        ON CONFLICT (dimension, subject_hash) DO NOTHING
    """)


def downgrade() -> None:
    op.drop_index("auth_login_rate_limits_updated_idx", table_name="auth_login_rate_limits")
    op.drop_table("auth_login_rate_limits")
