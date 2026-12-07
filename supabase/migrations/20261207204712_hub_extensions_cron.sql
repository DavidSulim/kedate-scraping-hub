-- Extensiones para llamadas HTTP desde la base y tareas programadas.
create extension if not exists pg_net;
create extension if not exists pg_cron;

-- Cada 5 min: marca como fallidos los trabajos que agotaron intentos y perdieron el lease.
select cron.schedule('hub-expire-scrape-jobs', '*/5 * * * *', $$select public.expire_scrape_jobs();$$);

-- Cada domingo: borra eventos de WebSocket con más de 7 días.
select cron.schedule('hub-purge-ws-events', '0 9 * * 0',
  $$delete from public.ws_events where created_at < now() - interval '7 days';
    delete from public.ws_sessions where last_seen_at < now() - interval '7 days';$$);
