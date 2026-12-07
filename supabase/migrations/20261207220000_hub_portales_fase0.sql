-- Fase 0: portales con flujo de n8n listo (Inmuebles24 y Mercado Libre).
-- Vivanuncios se apaga hasta tener su formato de URL de búsqueda.
update public.portals set enabled = true,  notes = 'Flujo n8n: inmuebles.mercadolibre.com.mx/{venta|renta}-{tipo}-{ciudad}' where id = 'mercadolibre';
update public.portals set enabled = false, notes = 'Pendiente: formato de URL de búsqueda' where id = 'vivanuncios';
update public.portals set notes = 'Flujo n8n: {tipos}-en-{venta|renta}-en-{ciudad}[-pagina-N].html' where id = 'inmuebles24';
