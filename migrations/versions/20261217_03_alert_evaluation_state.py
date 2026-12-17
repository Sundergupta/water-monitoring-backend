"""Persist per-device alert evaluation progress and expand safe event types.

Revision ID: 20261217_03
Revises: 20261217_02
"""
from alembic import op
import sqlalchemy as sa


revision = "20261217_03"
down_revision = "20261217_02"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name != "postgresql":
        raise RuntimeError("Alert evaluation state requires PostgreSQL")

    op.execute("""
        ALTER TABLE public.alert_rules
            DROP CONSTRAINT IF EXISTS alert_rules_event_type_check;
        ALTER TABLE public.alert_rules
            ADD CONSTRAINT alert_rules_event_type_check
            CHECK (event_type IN (
                'device_offline', 'stale_reading', 'missing_reading', 'invalid_reading',
                'threshold_violation', 'worker_failure', 'ingestion_failure',
                'database_failure', 'queue_backlog',
                'device_communication_failure'
            ));

        CREATE TABLE public.alert_rule_evaluation_state (
            rule_id uuid NOT NULL REFERENCES public.alert_rules(id),
            evaluation_key text NOT NULL,
            organization_id uuid NOT NULL REFERENCES public.organizations(id),
            site_id uuid,
            device_id text,
            last_evaluated_at timestamptz,
            condition_active boolean NOT NULL DEFAULT false,
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (rule_id, evaluation_key),
            FOREIGN KEY (site_id, organization_id)
                REFERENCES public.sites (id, organization_id),
            FOREIGN KEY (device_id, organization_id)
                REFERENCES public.devices (device_id, organization_id),
            CHECK (
                (device_id IS NULL AND evaluation_key='__organization__')
                OR (device_id IS NOT NULL AND evaluation_key=device_id)
            )
        );
        CREATE INDEX alert_rule_evaluation_due_idx
            ON public.alert_rule_evaluation_state (organization_id, last_evaluated_at);
        ALTER TABLE public.alert_rule_evaluation_state ENABLE ROW LEVEL SECURITY;
        ALTER TABLE public.alert_rule_evaluation_state FORCE ROW LEVEL SECURITY;
        CREATE POLICY tenant_scope ON public.alert_rule_evaluation_state
            USING (
                current_setting('app.principal', true) IN ('ingestion_worker', 'trusted_service')
                OR current_setting('app.user_role', true) = 'super_admin'
                OR (
                    organization_id = NULLIF(current_setting('app.organization_id', true), '')::uuid
                    AND (
                        NULLIF(current_setting('app.site_id', true), '') IS NULL
                        OR site_id = NULLIF(current_setting('app.site_id', true), '')::uuid
                    )
                )
            )
            WITH CHECK (
                current_setting('app.principal', true) IN ('ingestion_worker', 'trusted_service')
                OR current_setting('app.user_role', true) = 'super_admin'
                OR (
                    organization_id = NULLIF(current_setting('app.organization_id', true), '')::uuid
                    AND (
                        NULLIF(current_setting('app.site_id', true), '') IS NULL
                        OR site_id = NULLIF(current_setting('app.site_id', true), '')::uuid
                    )
                )
            );
    """)


def downgrade() -> None:
    raise RuntimeError(
        "Alert evaluation state is durable operational history; use forward "
        "recovery instead of dropping it."
    )
