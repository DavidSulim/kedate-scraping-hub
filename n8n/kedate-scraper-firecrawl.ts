// Nota: el nodo "Normalizar anuncios" en producción usa n8n/normalizar-anuncios.js (lectura del markdown sin IA)
// y Firecrawl devuelve solo markdown. Mercado Libre lo procesa el hub por API oficial.
import { workflow, node, trigger, sticky, ifElse, expr, newCredential } from '@n8n/workflow-sdk';

const HUB = 'https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway';

const jobWebhook = trigger({
  type: 'n8n-nodes-base.webhook',
  version: 2.2,
  config: {
    name: 'Aviso de trabajo nuevo (hub)',
    parameters: { httpMethod: 'POST', path: 'kedate-hub-job', responseMode: 'onReceived' },
    output: [{ body: { job: { id: '00000000-0000-0000-0000-000000000000', portal: 'inmuebles24' } } }]
  }
});

const everyTenMinutes = trigger({
  type: 'n8n-nodes-base.scheduleTrigger',
  version: 1.4,
  config: {
    name: 'Cada 10 minutos',
    parameters: { rule: { interval: [{ field: 'minutes', minutesInterval: 10 }] } },
    output: [{ timestamp: '2026-12-07T21:00:00.000-06:00' }]
  }
});

const claimJob = node({
  type: 'n8n-nodes-base.httpRequest',
  version: 4.5,
  config: {
    name: 'Tomar trabajo del hub',
    executeOnce: true,
    parameters: {
      method: 'POST',
      url: HUB + '/jobs/claim',
      authentication: 'genericCredentialType',
      genericAuthType: 'httpTemplatedCustomAuth',
      sendBody: true,
      contentType: 'json',
      specifyBody: 'json',
      jsonBody: '{"worker_id":"n8n-firecrawl","portals":["inmuebles24"]}',
      options: { timeout: 30000 }
    },
    credentials: { httpTemplatedCustomAuth: newCredential('KeDATE Hub · x-hub-secret') },
    output: [{ job: { id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', portal: 'inmuebles24', kind: 'search', search_id: null, max_items: 50, criteria: { operation: 'sale', property_types: ['departamento'], cities: ['Cancún'] } } }]
  }
});

const hasJob = node({
  type: 'n8n-nodes-base.filter',
  version: 2.4,
  config: {
    name: '¿Hay trabajo?',
    parameters: {
      conditions: {
        combinator: 'and',
        options: { caseSensitive: true, leftValue: '', typeValidation: 'loose', version: 2 },
        conditions: [{ leftValue: expr('{{ $json.job?.id ?? "" }}'), rightValue: '', operator: { type: 'string', operation: 'notEmpty', singleValue: true } }]
      }
    },
    output: [{ job: { id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', portal: 'inmuebles24', max_items: 50, criteria: { operation: 'sale', property_types: ['departamento'], cities: ['Cancún'] } } }]
  }
});

const buildUrls = node({
  type: 'n8n-nodes-base.code',
  version: 2,
  config: {
    name: 'Armar URLs de búsqueda',
    parameters: {
      mode: 'runOnceForAllItems',
      language: 'javaScript',
      jsCode: "const job = $input.first().json.job;\n" +
        "const c = job.criteria || {};\n" +
        "const op = c.operation === 'rent' ? 'rent' : 'sale';\n" +
        "const opWord = op === 'rent' ? 'renta' : 'venta';\n" +
        "const types = (Array.isArray(c.property_types) && c.property_types.length ? c.property_types : ['departamento']).slice(0, 3);\n" +
        "const cities = (Array.isArray(c.cities) && c.cities.length ? c.cities : ['Cancún']).slice(0, 3);\n" +
        "const slug = s => String(s).toLowerCase().normalize('NFD').replace(/[\\u0300-\\u036f]/g, '').replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');\n" +
        "const I24 = { departamento: 'departamentos', casa: 'casas', terreno: 'terrenos', local: 'locales-comerciales', oficina: 'oficinas-comerciales', bodega: 'bodegas-comerciales' };\n" +
        "const ML = { departamento: 'departamento', casa: 'casa', terreno: 'terreno', local: 'local', oficina: 'oficina', bodega: 'bodega' };\n" +
        "const perPage = job.portal === 'mercadolibre' ? 48 : 20;\n" +
        "const combos = types.length * cities.length;\n" +
        "const pages = Math.max(1, Math.min(5, Math.ceil((job.max_items || 50) / combos / perPage)));\n" +
        "const out = [];\n" +
        "for (const t of types) {\n" +
        "  for (const city of cities) {\n" +
        "    for (let p = 1; p <= pages; p++) {\n" +
        "      let url = null;\n" +
        "      if (job.portal === 'inmuebles24' && I24[t]) url = 'https://www.inmuebles24.com/' + I24[t] + '-en-' + opWord + '-en-' + slug(city) + (p > 1 ? '-pagina-' + p : '') + '.html';\n" +
        "      if (job.portal === 'mercadolibre' && ML[t]) url = 'https://inmuebles.mercadolibre.com.mx/' + opWord + '-' + ML[t] + '-' + slug(city) + (p > 1 ? '_Desde_' + ((p - 1) * 48 + 1) : '');\n" +
        "      if (url) out.push({ json: { job_id: job.id, portal: job.portal, city, operation: op, property_type: t, page: p, url } });\n" +
        "    }\n" +
        "  }\n" +
        "}\n" +
        "return out;"
    },
    output: [{ job_id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', portal: 'inmuebles24', city: 'Cancún', operation: 'sale', property_type: 'departamento', page: 1, url: 'https://www.inmuebles24.com/departamentos-en-venta-en-cancun.html' }]
  }
});

const scrapePage = node({
  type: '@mendable/n8n-nodes-firecrawl.firecrawl',
  version: 1,
  config: {
    name: 'Extraer anuncios con Firecrawl',
    onError: 'continueRegularOutput',
    parameters: {
      resource: 'Scraping',
      operation: 'scrape',
      url: expr('{{ $json.url }}'),
      scrapeOptions: {
        options: {
          formats: {
            format: [{
              type: 'json',
              prompt: 'Extrae TODOS los anuncios de propiedades del listado de resultados de esta página. Para cada anuncio: url absoluta de la ficha, título, precio como número sin comas ni símbolos, moneda (MXN o USD; "MN" es MXN), tipo de propiedad, colonia o zona, dirección si aparece, recámaras, baños, m² construidos, m² de terreno, estacionamientos, URL de la foto principal y una descripción corta. No inventes datos: deja vacío lo que no aparezca. Omite los anuncios sin precio.',
              schema: {
                type: 'object',
                properties: {
                  listings: {
                    type: 'array',
                    items: {
                      type: 'object',
                      properties: {
                        url: { type: 'string' },
                        title: { type: 'string' },
                        price: { type: 'number' },
                        currency: { type: 'string' },
                        property_type: { type: 'string' },
                        zone: { type: 'string' },
                        address: { type: 'string' },
                        bedrooms: { type: 'number' },
                        bathrooms: { type: 'number' },
                        area_m2: { type: 'number' },
                        land_m2: { type: 'number' },
                        parking: { type: 'number' },
                        image_url: { type: 'string' },
                        description: { type: 'string' }
                      },
                      required: ['url', 'title', 'price']
                    }
                  }
                },
                required: ['listings']
              }
            }]
          },
          onlyMainContent: false,
          blockAds: true,
          proxy: 'basic',
          waitFor: 2000,
          timeout: 60000,
          location: { settings: { country: 'MX' } }
        }
      },
      requestOptions: { batching: { batch: { batchSize: 1, batchInterval: 1500 } } }
    },
    credentials: { firecrawlApi: newCredential('Firecrawl') },
    output: [{ success: true, data: { json: { listings: [{ url: 'https://www.inmuebles24.com/propiedades/clasificado/ejemplo-150000000.html', title: 'Departamento en venta en Puerto Cancún', price: 4500000, currency: 'MXN', zone: 'Puerto Cancún', bedrooms: 2, bathrooms: 2, area_m2: 95, image_url: 'https://img10.naventcdn.com/ejemplo.jpg' }] } } }]
  }
});

const normalize = node({
  type: 'n8n-nodes-base.code',
  version: 2,
  config: {
    name: 'Normalizar anuncios',
    parameters: {
      mode: 'runOnceForAllItems',
      language: 'javaScript',
      jsCode: "const job = $('Tomar trabajo del hub').first().json.job;\n" +
        "const c = job.criteria || {};\n" +
        "const ctxs = $('Armar URLs de búsqueda').all();\n" +
        "const num = v => { const n = Number(String(v ?? '').replace(/[^0-9.]/g, '')); return Number.isFinite(n) && n > 0 ? n : undefined; };\n" +
        "const int = v => { const n = num(v); return n === undefined ? undefined : Math.round(n); };\n" +
        "const txt = (v, max) => { const s = String(v ?? '').trim(); return s ? s.slice(0, max) : undefined; };\n" +
        "const BASE = { inmuebles24: 'https://www.inmuebles24.com', mercadolibre: 'https://inmuebles.mercadolibre.com.mx' };\n" +
        "const seen = new Set();\n" +
        "const out = [];\n" +
        "$input.all().forEach((it, i) => {\n" +
        "  const ctx = ctxs[i] ? ctxs[i].json : {};\n" +
        "  const j = it.json || {};\n" +
        "  const data = (j.data && (j.data.json || j.data.extract)) || j.json || j.extract || j;\n" +
        "  const list = Array.isArray(data.listings) ? data.listings : [];\n" +
        "  for (const l of list) {\n" +
        "    let url = String(l.url || '').trim();\n" +
        "    if (url.startsWith('/')) url = (BASE[ctx.portal] || '') + url;\n" +
        "    url = url.split('#')[0].split('?')[0];\n" +
        "    if (!/^https?:\\/\\//.test(url) || seen.has(url)) continue;\n" +
        "    const price = num(l.price);\n" +
        "    if (!price) continue;\n" +
        "    const currency = /usd|us\\$|dlls|d[oó]lar/i.test(String(l.currency || '')) ? 'USD' : 'MXN';\n" +
        "    if (c.budget_max && currency === (c.currency || 'MXN') && price > Number(c.budget_max) * 1.1) continue;\n" +
        "    if (c.budget_min && currency === (c.currency || 'MXN') && price < Number(c.budget_min) * 0.9) continue;\n" +
        "    const zone = txt(l.zone, 80);\n" +
        "    const title = txt(l.title, 140) || (ctx.property_type + ' en ' + (zone || ctx.city));\n" +
        "    const photo = /^https?:\\/\\//.test(String(l.image_url || '')) ? [String(l.image_url)] : [];\n" +
        "    const property = JSON.parse(JSON.stringify({ operation: ctx.operation, property_type: ctx.property_type, title, city: ctx.city, zone, address: txt(l.address, 300), bedrooms: int(l.bedrooms), bathrooms: num(l.bathrooms), area_m2: num(l.area_m2), land_m2: num(l.land_m2), parking: int(l.parking) }));\n" +
        "    seen.add(url);\n" +
        "    out.push({ source_url: url, property, listing: { price, currency, photos: photo, description: txt(l.description, 5000) } });\n" +
        "  }\n" +
        "});\n" +
        "const limited = out.slice(0, job.max_items || 50);\n" +
        "if (limited.length === 0) return [{ json: { job_id: job.id, found: 0, items: [] } }];\n" +
        "const batches = [];\n" +
        "for (let k = 0; k < limited.length; k += 50) batches.push({ json: { job_id: job.id, found: limited.length, items: limited.slice(k, k + 50) } });\n" +
        "return batches;"
    },
    output: [{ job_id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', found: 1, items: [{ source_url: 'https://www.inmuebles24.com/propiedades/clasificado/ejemplo-150000000.html', property: { operation: 'sale', property_type: 'departamento', title: 'Departamento en venta en Puerto Cancún', city: 'Cancún', zone: 'Puerto Cancún', bedrooms: 2 }, listing: { price: 4500000, currency: 'MXN', photos: [] } }] }]
  }
});

const hasListings = ifElse({
  version: 2.2,
  config: {
    name: '¿Hay anuncios?',
    parameters: {
      conditions: {
        options: { caseSensitive: true, leftValue: '', typeValidation: 'loose' },
        conditions: [{ leftValue: expr('{{ $json.items }}'), operator: { type: 'array', operation: 'notEmpty', singleValue: true } }],
        combinator: 'and'
      }
    }
  }
});

const sendListings = node({
  type: 'n8n-nodes-base.httpRequest',
  version: 4.5,
  config: {
    name: 'Enviar anuncios al hub',
    parameters: {
      method: 'POST',
      url: expr(HUB + '/jobs/{{ $json.job_id }}/listings'),
      authentication: 'genericCredentialType',
      genericAuthType: 'httpTemplatedCustomAuth',
      sendBody: true,
      contentType: 'json',
      specifyBody: 'json',
      jsonBody: expr('{{ JSON.stringify({ items: $json.items }) }}'),
      options: { timeout: 120000 }
    },
    credentials: { httpTemplatedCustomAuth: newCredential('KeDATE Hub · x-hub-secret') },
    output: [{ job_id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', acks: [{ status: 'sent', outcome: 'created', source_url: 'https://www.inmuebles24.com/propiedades/clasificado/ejemplo-150000000.html' }] }]
  }
});

const closeDone = node({
  type: 'n8n-nodes-base.httpRequest',
  version: 4.5,
  config: {
    name: 'Cerrar trabajo',
    executeOnce: true,
    parameters: {
      method: 'POST',
      url: expr(HUB + '/jobs/{{ $("Normalizar anuncios").first().json.job_id }}/done'),
      authentication: 'genericCredentialType',
      genericAuthType: 'httpTemplatedCustomAuth',
      sendBody: true,
      contentType: 'json',
      specifyBody: 'json',
      jsonBody: expr('{{ JSON.stringify({ found: $("Normalizar anuncios").first().json.found }) }}')
    },
    credentials: { httpTemplatedCustomAuth: newCredential('KeDATE Hub · x-hub-secret') },
    output: [{ job: { id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', status: 'done', found: 1, ingested: 1 } }]
  }
});

const closeEmpty = node({
  type: 'n8n-nodes-base.httpRequest',
  version: 4.5,
  config: {
    name: 'Cerrar trabajo sin resultados',
    executeOnce: true,
    parameters: {
      method: 'POST',
      url: expr(HUB + '/jobs/{{ $json.job_id }}/error'),
      authentication: 'genericCredentialType',
      genericAuthType: 'httpTemplatedCustomAuth',
      sendBody: true,
      contentType: 'json',
      specifyBody: 'json',
      jsonBody: '{"error":"sin_resultados_en_el_portal","found":0}'
    },
    credentials: { httpTemplatedCustomAuth: newCredential('KeDATE Hub · x-hub-secret') },
    output: [{ job: { id: '6f1c2b1e-1111-4a6b-9a55-0c1d2e3f4a5b', status: 'failed', found: 0, ingested: 0 } }]
  }
});

const note = sticky('## KeDATE · Scraper de portales\nToma un trabajo del hub de Supabase (KeDATE · Hub de scraping), arma las URLs de búsqueda del portal (Inmuebles24 o Mercado Libre), extrae los anuncios con Firecrawl y los devuelve al hub, que los reenvía a kedate.io.\n\nCredencial **KeDATE Hub · x-hub-secret**: plantilla de cabecera `x-hub-secret` con el mismo valor que `HUB_SECRET` en Supabase.', [], { color: 4 });

export default workflow('kedate-scraper-firecrawl', 'KeDATE · Scraper de portales (Firecrawl)')
  .add(note)
  .add(jobWebhook)
  .to(claimJob)
  .add(everyTenMinutes)
  .to(claimJob)
  .add(claimJob)
  .to(hasJob)
  .to(buildUrls)
  .to(scrapePage)
  .to(normalize)
  .to(hasListings
    .onTrue(sendListings.to(closeDone))
    .onFalse(closeEmpty))
  .group('Tomar trabajo', [claimJob, hasJob], { description: 'Pide al hub el siguiente trabajo de scraping y sigue solo si hay uno.' })
  .group('Scraping con Firecrawl', [buildUrls, scrapePage, normalize], { description: 'Arma las URLs del portal, extrae los anuncios con Firecrawl y los deja en el formato de ingesta de KeDATE.' })
  .group('Entrega al hub', [hasListings, sendListings, closeDone, closeEmpty], { description: 'Envía los anuncios al hub (que los reenvía a KeDATE) y cierra el trabajo.' });
