-- Fuentes por API oficial: Mercado Libre (OAuth) y EasyBroker (llave por inmobiliaria).
-- Todo solo de servidor: RLS activado y sin permisos para anon/authenticated.

-- Ajustes internos del hub (token de las tareas programadas, estado de OAuth).
create table if not exists public.hub_settings (
  key         text primary key,
  value       text not null,
  updated_at  timestamptz not null default now()
);
insert into public.hub_settings (key, value)
values ('cron_token', encode(extensions.gen_random_bytes(32), 'hex'))
on conflict (key) do nothing;

-- Tokens OAuth de proveedores (Mercado Libre).
create table if not exists public.source_credentials (
  provider       text primary key,                 -- 'mercadolibre'
  access_token   text not null,
  refresh_token  text,
  expires_at     timestamptz not null,
  account_id     text,
  updated_at     timestamptz not null default now()
);

-- Inmobiliarias conectadas por API (EasyBroker). Al conectar su llave, la inmobiliaria
-- autoriza que KeDATE publique su inventario y la contacte cuando haya un match.
create table if not exists public.broker_sources (
  id              uuid primary key default gen_random_uuid(),
  provider        text not null default 'easybroker' check (provider in ('easybroker')),
  name            text not null,
  api_key         text not null,
  contact_consent boolean not null default true,
  enabled         boolean not null default true,
  next_page       integer not null default 1,
  last_sync_at    timestamptz,
  last_result     jsonb,
  created_at      timestamptz not null default now(),
  unique (provider, api_key)
);

alter table public.hub_settings       enable row level security;
alter table public.source_credentials enable row level security;
alter table public.broker_sources     enable row level security;
revoke all on public.hub_settings, public.source_credentials, public.broker_sources from anon, authenticated;

update public.portals
   set notes = 'API oficial (OAuth): /sites/MLM/search, categoría MLM1459'
 where id = 'mercadolibre';

insert into public.portals (id, name, base_url, enabled, notes)
values ('easybroker', 'EasyBroker (API de inmobiliarias)', 'https://api.easybroker.com', true, 'Llave por inmobiliaria; incluye contacto del asesor con consentimiento')
on conflict (id) do nothing;

-- Tareas programadas que llaman al hub con el token interno.
select cron.schedule('hub-work-api-jobs', '*/5 * * * *', $cron$
  select net.http_post(
    url := 'https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway/work',
    headers := jsonb_build_object('Content-Type', 'application/json',
                                  'x-cron-token', (select value from public.hub_settings where key = 'cron_token')),
    body := '{}'::jsonb,
    timeout_milliseconds := 5000);
$cron$);

select cron.schedule('hub-sync-easybroker', '17 */6 * * *', $cron$
  select net.http_post(
    url := 'https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway/sources/sync',
    headers := jsonb_build_object('Content-Type', 'application/json',
                                  'x-cron-token', (select value from public.hub_settings where key = 'cron_token')),
    body := '{}'::jsonb,
    timeout_milliseconds := 5000);
$cron$);
