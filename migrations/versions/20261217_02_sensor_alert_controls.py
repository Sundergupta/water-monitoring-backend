"""Extend synthetic sensor catalog and persistent alert worker controls.

Revision ID: 20261217_02
Revises: 20261217_01
"""
from alembic import op
import sqlalchemy as sa


revision = "20261217_02"
down_revision = "20261217_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != "postgresql":
        raise RuntimeError("Sensor and alert controls require PostgreSQL")

    op.execute("""
        ALTER TABLE public.monitoring_parameters
            ADD COLUMN IF NOT EXISTS default_unit text,
            ADD COLUMN IF NOT EXISTS validation_min numeric,
            ADD COLUMN IF NOT EXISTS validation_max numeric,
            ADD COLUMN IF NOT EXISTS cumulative boolean NOT NULL DEFAULT false,
            ADD COLUMN IF NOT EXISTS sort_order integer NOT NULL DEFAULT 100;

        INSERT INTO public.monitoring_parameters
            (code, display_name, value_kind, default_unit, validation_min,
             validation_max, cumulative, sort_order)
        VALUES
            ('flow_rate', 'Flow rate', 'numeric', NULL, NULL, NULL, false, 10),
            ('total_volume', 'Total volume', 'numeric', NULL, NULL, NULL, true, 20),
            ('ph', 'pH', 'numeric', NULL, NULL, NULL, false, 30),
            ('bod', 'BOD', 'numeric', NULL, NULL, NULL, false, 40),
            ('cod', 'COD', 'numeric', NULL, NULL, NULL, false, 50),
            ('tss', 'TSS', 'numeric', NULL, NULL, NULL, false, 60),
            ('device_status', 'Device status', 'text', NULL, NULL, NULL, false, 70),
            ('sensor_health', 'Sensor health', 'text', NULL, NULL, NULL, false, 80)
        ON CONFLICT (code) DO NOTHING;

        ALTER TABLE public.alert_rules
            ADD COLUMN IF NOT EXISTS evaluation_interval_seconds integer,
            ADD COLUMN IF NOT EXISTS cooldown_seconds integer,
            ADD COLUMN IF NOT EXISTS hysteresis numeric,
            ADD COLUMN IF NOT EXISTS severity text;
        UPDATE public.alert_rules
        SET evaluation_interval_seconds=COALESCE(evaluation_interval_seconds, 300),
            cooldown_seconds=COALESCE(cooldown_seconds, 900),
            hysteresis=COALESCE(hysteresis, 0),
            severity=COALESCE(severity, 'warning');
        ALTER TABLE public.alert_rules
            ALTER COLUMN evaluation_interval_seconds SET DEFAULT 300,
            ALTER COLUMN evaluation_interval_seconds SET NOT NULL,
            ALTER COLUMN cooldown_seconds SET DEFAULT 900,
            ALTER COLUMN cooldown_seconds SET NOT NULL,
            ALTER COLUMN hysteresis SET DEFAULT 0,
            ALTER COLUMN hysteresis SET NOT NULL,
            ALTER COLUMN severity SET DEFAULT 'warning',
            ALTER COLUMN severity SET NOT NULL;
        ALTER TABLE public.alert_rules
            ADD CONSTRAINT alert_rules_evaluation_interval_check
            CHECK (evaluation_interval_seconds > 0),
            ADD CONSTRAINT alert_rules_cooldown_check
            CHECK (cooldown_seconds >= 0),
            ADD CONSTRAINT alert_rules_hysteresis_check
            CHECK (hysteresis >= 0),
            ADD CONSTRAINT alert_rules_severity_check
            CHECK (severity IN ('info', 'warning', 'critical'));

        CREATE TABLE IF NOT EXISTS public.alert_evaluator_heartbeats (
            worker_id text PRIMARY KEY,
            state text NOT NULL CHECK (state IN ('running', 'stopped')),
            started_at timestamptz NOT NULL,
            last_seen_at timestamptz NOT NULL,
            stopped_at timestamptz,
            evaluated_at timestamptz,
            last_error text
        );
        CREATE INDEX IF NOT EXISTS alert_evaluator_heartbeats_seen_idx
            ON public.alert_evaluator_heartbeats (state, last_seen_at);
    """)


def downgrade() -> None:
    raise RuntimeError(
        "Sensor catalog and alert worker controls are operational schema "
        "state; use forward recovery instead of dropping it."
    )
