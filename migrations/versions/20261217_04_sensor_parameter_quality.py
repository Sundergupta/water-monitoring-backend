"""Support missing sensor values and ordered configurable validation bounds.

Revision ID: 20261217_04
Revises: 20261217_03
"""
from alembic import op


revision = "20261217_04"
down_revision = "20261217_03"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != "postgresql":
        raise RuntimeError("Sensor parameter validation requires PostgreSQL")

    op.execute("""
        ALTER TABLE public.reading_parameter_values
            DROP CONSTRAINT IF EXISTS reading_parameter_values_quality_flag_check
    """)
    op.execute("""
        ALTER TABLE public.reading_parameter_values
            ADD CONSTRAINT reading_parameter_values_quality_flag_check
            CHECK (quality_flag IN (
                'unverified', 'valid', 'invalid', 'suspect', 'missing'
            ))
    """)
    op.execute("""
        ALTER TABLE public.monitoring_parameters
            ADD CONSTRAINT monitoring_parameters_validation_bounds_check
            CHECK (
                validation_min IS NULL OR validation_max IS NULL
                OR validation_min <= validation_max
            ) NOT VALID
    """)
    op.execute("""
        ALTER TABLE public.monitoring_parameters
            VALIDATE CONSTRAINT monitoring_parameters_validation_bounds_check
    """)


def downgrade() -> None:
    raise RuntimeError(
        "Sensor quality history is durable; use forward recovery instead of "
        "removing the missing quality state or validation constraint."
    )
