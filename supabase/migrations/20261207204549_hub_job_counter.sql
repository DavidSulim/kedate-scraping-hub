-- Contador atómico de anuncios enviados a KeDATE por trabajo.
create or replace function public.increment_job_counter(p_job uuid, p_field text)
returns void
language plpgsql
security definer
set search_path = public
as $$
begin
  if p_field = 'ingested' then
    update public.scrape_jobs set ingested = ingested + 1 where id = p_job;
  elsif p_field = 'found' then
    update public.scrape_jobs set found = found + 1 where id = p_job;
  else
    raise exception 'invalid_field';
  end if;
end $$;

revoke all on function public.increment_job_counter(uuid, text) from public, anon, authenticated;
grant execute on function public.increment_job_counter(uuid, text) to service_role;
