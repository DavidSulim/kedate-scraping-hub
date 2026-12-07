-- pg_net fuera del esquema public (aviso del linter de seguridad).
drop extension if exists pg_net;
create extension if not exists pg_net with schema extensions;
