-- Synthetic demo data only. Run against water_monitoring_staging after
-- migrations as wm_staging_migrator. Never run against production.
BEGIN;
SELECT set_config('app.principal', 'trusted_service', true);

INSERT INTO public.organizations (id, name, slug)
VALUES (
    '00000000-0000-4000-8000-000000000101',
    'Synthetic Staging Industry',
    'synthetic-staging-industry'
)
ON CONFLICT (id) DO NOTHING;

INSERT INTO public.sites (id, organization_id, name, slug)
VALUES (
    '00000000-0000-4000-8000-000000000102',
    '00000000-0000-4000-8000-000000000101',
    'Synthetic Staging Site',
    'synthetic-staging-site'
)
ON CONFLICT (id) DO NOTHING;

INSERT INTO public.devices
    (device_id, device_name, location, organization_id, site_id)
VALUES (
    'STAGING_SYNTHETIC_001',
    'Synthetic staging meter',
    'Synthetic test location',
    '00000000-0000-4000-8000-000000000101',
    '00000000-0000-4000-8000-000000000102'
)
ON CONFLICT (device_id) DO NOTHING;

DO $verify$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.devices
        WHERE device_id = 'STAGING_SYNTHETIC_001'
          AND organization_id = '00000000-0000-4000-8000-000000000101'
          AND site_id = '00000000-0000-4000-8000-000000000102'
    ) THEN
        RAISE EXCEPTION 'Synthetic staging device already exists with another owner';
    END IF;
END
$verify$;

COMMIT;
