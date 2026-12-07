// Código del nodo "Normalizar anuncios" (n8n, Run Once for All Items).
// Lee el markdown que devuelve Firecrawl de la página de resultados y arma los anuncios
// en el formato de ingesta de KeDATE. Sin IA: reglas fijas por portal.
const job = $('Tomar trabajo del hub').first().json.job;
const c = job.criteria || {};
const ctxs = $('Armar URLs de búsqueda').all();

const toNum = (s) => {
  if (s === undefined || s === null) return undefined;
  const n = Number(String(s).replace(/[^0-9.]/g, ''));
  return Number.isFinite(n) && n > 0 ? n : undefined;
};
const clean = (s, max) => {
  const t = String(s || '').replace(/\s+/g, ' ').trim();
  return t ? t.slice(0, max) : undefined;
};
const TYPE_WORD = { departamento: 'Departamento', casa: 'Casa', terreno: 'Terreno', local: 'Local', oficina: 'Oficina', bodega: 'Bodega' };

function specsFrom(text) {
  const area = text.match(/([\d.,]+)\s*m²/i);
  const bed = text.match(/(\d+)\s*(rec\.|recámaras?|recamaras?)/i);
  const bath = text.match(/(\d+(?:\.\d)?)\s*(baños?|banos?)/i);
  const park = text.match(/(\d+)\s*(estac\.|estacionamientos?)/i);
  return {
    area: area ? toNum(area[1]) : undefined,
    bedrooms: bed ? Number(bed[1]) : undefined,
    bathrooms: bath ? Number(bath[1]) : undefined,
    parking: park ? Number(park[1]) : undefined,
  };
}

function priceFrom(text) {
  const m = text.match(/(MN|MXN|USD|US\$|U\$S)\s*\$?\s*([\d][\d,.]*)/i);
  if (!m) return null;
  const price = toNum(m[2]);
  if (!price) return null;
  return { price, currency: /us/i.test(m[1]) ? 'USD' : 'MXN' };
}

// Inmuebles24: cada anuncio termina en "## [descripción](https://www.inmuebles24.com/propiedades/...)"
function parseInmuebles24(md) {
  const out = [];
  const re = /##\s*\[([\s\S]*?)\]\((https:\/\/www\.inmuebles24\.com\/propiedades\/[^)\s]+)\)/g;
  let last = 0;
  let m;
  while ((m = re.exec(md))) {
    const block = md.slice(last, m.index);
    last = re.lastIndex;
    const priceLine = (block.match(/^##\s+.*$/gm) || []).find((l) => /(MN|USD|US\$)/.test(l));
    const p = priceLine ? priceFrom(priceLine) : null;
    if (!p) continue;
    const specLine = (block.match(/^###\s+.*$/gm) || []).pop() || '';
    const h4 = (block.match(/^####\s+.*$/gm) || []).map((l) => l.replace(/^####\s+/, '').trim());
    const location = h4.length ? h4[h4.length - 1] : '';
    const first = h4.length > 1 && !/no informada/i.test(h4[0]) ? h4[0] : undefined;
    const looksLikeTitle = first && /(venta|renta|departamento|casa|terreno|local|oficina|bodega|penthouse|preventa)/i.test(first);
    const img = block.match(/\((https:\/\/img\d*\.naventcdn\.com\/avisos\/[^)\s?]+)/);
    const desc = m[1].replace(/Leer descripción completa/i, '').replace(/Ver datos/gi, '').trim();
    out.push({
      url: m[2],
      title: looksLikeTitle ? first : undefined,
      address: looksLikeTitle ? undefined : first,
      ...p,
      ...specsFrom(specLine),
      location,
      image: img ? img[1].replace('/360x266/', '/720x532/') : undefined,
      description: desc,
    });
  }
  return out;
}

// Mercado Libre: cada anuncio tiene un enlace a la ficha (MLM-123...) seguido de precio y datos.
function parseMercadoLibre(md) {
  const out = [];
  const re = /\[([^\]]{6,200})\]\((https:\/\/[a-z.]*mercadolibre\.com\.mx\/MLM-?\d+[^)\s]*)\)/g;
  const hits = [];
  let m;
  while ((m = re.exec(md))) hits.push({ title: m[1], url: m[2], at: m.index, end: re.lastIndex });
  hits.forEach((h, i) => {
    const block = md.slice(h.end, i + 1 < hits.length ? hits[i + 1].at : h.end + 1500);
    const p = priceFrom(block.replace(/(MXN|US\$)\s*\n\s*/g, '$1 '));
    if (!p) return;
    const lines = block.split('\n').map((l) => l.replace(/[#*_>-]/g, '').trim()).filter(Boolean);
    const location = lines.find((l) => /Quintana Roo|Ciudad de México|Distrito Federal|Nuevo León/i.test(l));
    const img = md.slice(Math.max(0, h.at - 600), h.at).match(/\((https:\/\/http2\.mlstatic\.com\/[^)\s]+)\)[^(]*$/);
    out.push({ url: h.url, title: h.title, ...p, ...specsFrom(block), location, image: img ? img[1] : undefined });
  });
  return out;
}

const seen = new Set();
const out = [];
$input.all().forEach((it, i) => {
  const ctx = ctxs[i] ? ctxs[i].json : {};
  const d = (it.json && it.json.data) || it.json || {};
  const md = String(d.markdown || '');
  if (!md) return;
  const raw = ctx.portal === 'mercadolibre' ? parseMercadoLibre(md) : parseInmuebles24(md);
  for (const l of raw) {
    const url = l.url.split('#')[0].split('?')[0];
    if (seen.has(url)) continue;
    if (c.budget_max && l.currency === (c.currency || 'MXN') && l.price > Number(c.budget_max) * 1.1) continue;
    if (c.budget_min && l.currency === (c.currency || 'MXN') && l.price < Number(c.budget_min) * 0.9) continue;
    const parts = String(l.location || '').split(',').map((s) => s.trim()).filter(Boolean);
    const zone = parts.length && parts[0].toLowerCase() !== String(ctx.city).toLowerCase() ? clean(parts[0], 80) : undefined;
    const word = TYPE_WORD[ctx.property_type] || 'Propiedad';
    const title = clean(l.title, 140) ||
      clean(word + ' en ' + (ctx.operation === 'rent' ? 'renta' : 'venta') + ' en ' + (zone || ctx.city) +
        (l.bedrooms ? ' · ' + l.bedrooms + ' rec.' : ''), 140);
    const isLand = ctx.property_type === 'terreno';
    const property = JSON.parse(JSON.stringify({
      operation: ctx.operation,
      property_type: ctx.property_type,
      title,
      city: ctx.city,
      zone,
      address: clean(l.address, 300),
      bedrooms: isLand ? undefined : l.bedrooms,
      bathrooms: isLand ? undefined : l.bathrooms,
      area_m2: isLand ? undefined : l.area,
      land_m2: isLand ? l.area : undefined,
      parking: isLand ? undefined : l.parking,
    }));
    seen.add(url);
    out.push({
      source_url: url,
      property,
      listing: JSON.parse(JSON.stringify({
        price: l.price,
        currency: l.currency,
        photos: l.image ? [l.image] : [],
        description: clean(l.description, 5000),
      })),
    });
  }
});

const limited = out.slice(0, job.max_items || 50);
if (limited.length === 0) return [{ json: { job_id: job.id, found: 0, items: [] } }];
const batches = [];
for (let k = 0; k < limited.length; k += 50) {
  batches.push({ json: { job_id: job.id, found: limited.length, items: limited.slice(k, k + 50) } });
}
return batches;
