-- Rastreo diario por ciudad: llena el inventario de KeDATE sin esperar búsquedas de compradores
-- y mantiene vivos los anuncios (el vigilante de KeDATE pausa los que no se ven en 7 días).
-- Las ciudades y operaciones se editan en hub_settings (clave crawl_plan) sin tocar código.

insert into public.hub_settings (key, value)
values (
  'crawl_plan',
  jsonb_build_object(
    'portal', 'inmuebles24',
    'cities', jsonb_build_array('Cancún', 'Playa del Carmen', 'Tulum', 'Ciudad de México'),
    'operations', jsonb_build_array('sale', 'rent'),
    'property_types', jsonb_build_array('departamento', 'casa'),
    'pages', 2
  )::text
)
on conflict (key) do nothing;

-- Crea un trabajo de rastreo por ciudad y operación. n8n los toma cada 10 minutos.
create or replace function public.hub_enqueue_crawl()
returns integer
language plpgsql
security definer
set search_path = public
as $$
declare
  plan jsonb;
  v_city text;
  v_op text;
  v_types jsonb;
  v_pages int;
  v_count int := 0;
begin
  select value::jsonb into plan from public.hub_settings where key = 'crawl_plan';
  if plan is null then return 0; end if;
  v_types := coalesce(plan->'property_types', '["departamento"]'::jsonb);
  v_pages := greatest(1, least(5, coalesce((plan->>'pages')::int, 2)));

  for v_city in select jsonb_array_elements_text(plan->'cities') loop
    for v_op in select jsonb_array_elements_text(coalesce(plan->'operations', '["sale"]'::jsonb)) loop
      -- No duplica un rastreo igual que siga pendiente.
      if not exists (
        select 1 from public.scrape_jobs j
        where j.kind = 'crawl' and j.status in ('queued', 'assigned', 'running')
          and j.portal = coalesce(plan->>'portal', 'inmuebles24')
          and j.criteria->>'operation' = v_op
          and j.criteria->'cities' = jsonb_build_array(v_city)
      ) then
        insert into public.scrape_jobs (kind, portal, criteria, max_items)
        values (
          'crawl',
          coalesce(plan->>'portal', 'inmuebles24'),
          jsonb_build_object('operation', v_op, 'cities', jsonb_build_array(v_city), 'property_types', v_types),
          -- n8n calcula las páginas como max_items / combinaciones / 20 por página.
          least(1000, v_pages * 20 * jsonb_array_length(v_types))
        );
        v_count := v_count + 1;
      end if;
    end loop;
  end loop;
  return v_count;
end;
$$;

revoke all on function public.hub_enqueue_crawl() from public, anon, authenticated;
grant execute on function public.hub_enqueue_crawl() to service_role;

-- Todos los días a las 6:13 am de Ciudad de México (12:13 UTC).
select cron.unschedule(jobid) from cron.job where jobname = 'hub-daily-crawl';
select cron.schedule('hub-daily-crawl', '13 12 * * *', $$select public.hub_enqueue_crawl()$$);
