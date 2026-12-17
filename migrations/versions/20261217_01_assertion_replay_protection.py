"""Add shared PostgreSQL replay protection for signed internal assertions.

Revision ID: 20261217_01
Revises: 20261216_06
"""
from alembic import op
import sqlalchemy as sa


revision = "20261217_01"
down_revision = "20261216_06"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != "postgresql":
        raise RuntimeError("Assertion replay protection requires PostgreSQL")

    op.create_table(
        "internal_assertion_nonces",
        sa.Column("nonce", sa.Uuid(), primary_key=True),
        sa.Column(
            "consumed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        schema="public",
    )
    op.create_check_constraint(
        "internal_assertion_nonces_expiry_check",
        "internal_assertion_nonces",
        "expires_at > consumed_at",
        schema="public",
    )
    op.create_index(
        "internal_assertion_nonces_expiry_idx",
        "internal_assertion_nonces",
        ["expires_at"],
        schema="public",
    )


def downgrade() -> None:
    raise RuntimeError(
        "Assertion replay history is a security control; use forward recovery "
        "rather than dropping it."
    )
