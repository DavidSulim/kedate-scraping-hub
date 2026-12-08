# KeDATE · Hub de scraping

Servicio aparte de KeDATE (Lovable) que reparte trabajos de scraping a los workers (n8n y scrapers propios), recibe los anuncios por HTTP o WebSocket y los reenvía al endpoint de ingesta de KeDATE (`/api/public/ingest-listings`).

- Proyecto Supabase: `ddzzqvsedotyhjewjmrl` (organización Rhippies, us-east-1)
- Función: `supabase/functions/scraper-gateway`
- Migraciones: `supabase/migrations`

## Endpoints

Base: `https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway`

| Método | Ruta | Uso |
| --- | --- | --- |
| GET | `/health` | Estado y qué secretos están configurados (sin autenticación) |
| POST | `/searches` | Crea un trabajo por portal activo: `{ search_id?, kind?: "search"\|"crawl", criteria, portals?, max_items? }`. EasyBroker no entra en búsquedas y Mercado Libre solo si tiene credenciales. Cuando todos los trabajos de un `search_id` terminan, el hub manda a KeDATE `{ items: [], search: { id, status } }` para cerrar la búsqueda |
| DELETE | `/searches/:searchId` | Cancela los trabajos de una búsqueda |
| POST | `/jobs/claim` | Toma el siguiente trabajo: `{ worker_id, portals? }` → `{ job }` o 204 |
| POST | `/jobs/:id/listings` | `{ items: [...] }` (1 a 100) en el formato de ingesta de KeDATE |
| POST | `/jobs/:id/progress` | `{ found }` y renueva el lease 10 min |
| POST | `/jobs/:id/done` | `{ found }` |
| POST | `/jobs/:id/error` | `{ error }` |
| POST | `/flush` | Reenvía a KeDATE lo que quedó pendiente o fallido |
| GET | `/sources` | Estado de Mercado Libre y de las inmobiliarias conectadas por EasyBroker |
| POST | `/sources/easybroker` | Conecta una inmobiliaria: `{ name, api_key, contact_consent? }` (valida la llave antes de guardar) |
| DELETE | `/sources/easybroker/:id` | Desactiva una inmobiliaria |
| POST | `/work` | Procesa en segundo plano los trabajos de portales con API (Mercado Libre). También lo llama pg_cron cada 5 min |
| POST | `/sources/sync` | Sincroniza una página (20 propiedades) de cada inmobiliaria de EasyBroker. pg_cron cada 6 h |
| GET | `/oauth/mercadolibre/start?token=<HUB_SECRET>` | Abre la autorización de Mercado Libre en el navegador |
| GET | `/oauth/mercadolibre/callback` | Regreso de Mercado Libre; guarda y renueva el token solo |

Todas salvo `/health` piden la cabecera `x-hub-secret: <HUB_SECRET>`.

## WebSocket

`wss://ddzzqvsedotyhjewjmrl.functions.supabase.co/scraper-gateway?token=<HUB_SECRET>`
(o subprotocolo `hub.<HUB_SECRET>`).

| Dirección | `type` | Contenido |
| --- | --- | --- |
| worker → hub | `hello` | `worker_id`, `portals`, opcional `session_id` y `last_event_id` para reanudar |
| hub → worker | `session_init` | `session_id` |
| worker → hub | `job.request` | pide trabajo |
| hub → worker | `job.assign` / `job.none` | trabajo con `criteria` y `max_items` |
| worker → hub | `job.progress` | `job_id`, `found` |
| worker → hub | `listing.item` | `job_id`, `ref`, `item` |
| hub → worker | `listing.ack` | `ref`, `status` (`sent`, `stored`, `skipped`, `failed`, `rejected`), `outcome` |
| worker → hub | `job.done` / `job.error` | `job_id`, `found` / `error` |
| hub → worker | `job.cancel` | el comprador canceló o cambió filtros |
| hub → worker | `server.restarting` | a los 340 s; reconectar con `session_id` y `last_event_id` |
| ambos | `ping` / `pong` | latido |

Cada mensaje del hub lleva `event_id`; al reconectar se reenvían los que el worker no recibió.

## Fuentes

| Fuente | Cómo entra | Contacto del anunciante |
| --- | --- | --- |
| Inmuebles24 | n8n + Firecrawl (markdown, proxy básico; si el portal bloquea, se respeta) | No (el portal lo oculta) |
| Mercado Libre | API oficial con OAuth (`/sites/MLM/search`, categoría MLM1459), la procesa el hub | No |
| EasyBroker | API oficial con la llave de cada inmobiliaria | Sí, con consentimiento de la inmobiliaria al conectar su llave |

Los anuncios por API llegan a KeDATE con `source: "api"`.

## Formato de un anuncio (`item`)

El mismo que acepta KeDATE en `src/lib/ingest/schema.ts`:

```json
{
  "source_url": "https://www.inmuebles24.com/propiedades/...html",
  "property": {
    "operation": "sale",
    "property_type": "departamento",
    "title": "Departamento de 2 recámaras en Puerto Cancún",
    "city": "Cancún",
    "zone": "Puerto Cancún",
    "address": "opcional",
    "lat": 21.15, "lng": -86.80,
    "bedrooms": 2, "bathrooms": 2, "area_m2": 95, "parking": 1
  },
  "listing": { "price": 4500000, "currency": "MXN", "photos": ["https://..."], "description": "..." },
  "contact": { "name": "...", "phone": "...", "email": "..." }
}
```

Ciudades aceptadas por KeDATE: Quintana Roo, Ciudad de México y Nuevo León. El contacto se borra del hub en cuanto KeDATE confirma la recepción.

## Secretos de la función

| Nombre | Para qué |
| --- | --- |
| `HUB_SECRET` | Secreto compartido con n8n y KeDATE |
| `KEDATE_INGEST_URL` | Opcional. Por defecto `https://kedate.io/api/public/ingest-listings` |
| `KEDATE_INGEST_TOKEN` | El mismo valor que `INGEST_TOKEN` en Lovable |
| `ML_CLIENT_ID` / `ML_CLIENT_SECRET` | App de desarrollador de Mercado Libre. Redirect URI: `https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway/oauth/mercadolibre/callback` |
| `N8N_JOB_WEBHOOK_URL` | Opcional. Por defecto `https://rhippies.app.n8n.cloud/webhook/kedate-hub-job` |

## Flujo de n8n

`n8n/kedate-scraper-firecrawl.ts` es el código del flujo **KeDATE · Scraper de portales (Firecrawl)** (id `ZUyOOP0IzmaiSAiH`): toma un trabajo (`/jobs/claim`), arma las URLs de Inmuebles24 o Mercado Libre, extrae los anuncios con Firecrawl, los envía a `/jobs/:id/listings` y cierra el trabajo. Corre por webhook (aviso del hub) y cada 10 minutos.

Necesita la credencial **KeDATE Hub · x-hub-secret** (tipo plantilla de cabecera: `{"headers":{"x-hub-secret":"{{api_key}}"}}`) con el valor de `HUB_SECRET`.

Sin `KEDATE_INGEST_*` los anuncios se guardan como `pending` y se envían después con `POST /flush`.

## Tareas programadas (pg_cron)

- `hub-expire-scrape-jobs` cada 5 min: marca como fallidos los trabajos sin lease y con 3 intentos.
- `hub-purge-ws-events` cada domingo: borra eventos y sesiones de WebSocket de más de 7 días.
- `hub-work-api-jobs` cada 5 min: procesa trabajos de Mercado Libre por API.
- `hub-sync-easybroker` cada 6 h: sincroniza una página de cada inmobiliaria de EasyBroker.

Las tareas se autentican con un token interno (`hub_settings.cron_token`) que se genera en la base.
- `hub-daily-crawl` (6:13 am CDMX): `hub_enqueue_crawl()` crea un rastreo por ciudad y operación según `hub_settings.crawl_plan` (por defecto Inmuebles24, Cancún, Playa del Carmen, Tulum y CDMX, venta y renta, departamentos y casas, 2 páginas). Mantiene el inventario vivo para el vigilante de KeDATE.
