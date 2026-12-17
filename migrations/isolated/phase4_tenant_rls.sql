-- Isolated tenant/RLS test design only.

CREATE TABLE IF NOT EXISTS public.organizations (
    id uuid PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE IF NOT EXISTS public.sites (
    id uuid PRIMARY KEY,
    organization_id uuid NOT NULL REFERENCES public.organizations(id),
    name text NOT NULL
);

ALTER TABLE public.devices ADD COLUMN IF NOT EXISTS organization_id uuid;
ALTER TABLE public.devices ADD COLUMN IF NOT EXISTS site_id uuid;

ALTER TABLE public.readings ADD COLUMN IF NOT EXISTS organization_id uuid;

ALTER TABLE public.devices ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS devices_tenant_isolation ON public.devices;
CREATE POLICY devices_tenant_isolation ON public.devices
    USING (organization_id = NULLIF(current_setting('app.organization_id', true), '')::uuid)
    WITH CHECK (organization_id = NULLIF(current_setting('app.organization_id', true), '')::uuid);

ALTER TABLE public.readings ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS readings_tenant_isolation ON public.readings;
CREATE POLICY readings_tenant_isolation ON public.readings
    USING (organization_id = NULLIF(current_setting('app.organization_id', true), '')::uuid)
    WITH CHECK (organization_id = NULLIF(current_setting('app.organization_id', true), '')::uuid);
