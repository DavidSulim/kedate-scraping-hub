// EasyBroker por API oficial (llave X-Authorization por inmobiliaria).
// Cada inmobiliaria que conecta su llave autoriza publicar su inventario en KeDATE y que
// KeDATE contacte a su asesor cuando haya un match: por eso estos anuncios sí llevan contacto.
import type { SupabaseClient } from "npm:@supabase/supabase-js@2";

type Json = Record<string, unknown>;
const API = "https://api.easybroker.com/v1";

const TYPE_FROM_EB: Array<[RegExp, string]> = [
  [/departamento|loft|penthouse|condominio/i, "departamento"], [/casa|villa|residencia/i, "casa"],
  [/terreno|lote/i, "terreno"], [/local/i, "local"], [/oficina/i, "oficina"], [/bodega|nave/i, "bodega"],
];
const num = (v: unknown) => {
  const n = Number(String(v ?? "").replace(/[^0-9.]/g, ""));
  return Number.isFinite(n) && n > 0 ? n : undefined;
};

async function eb(apiKey: string, path: string) {
  const res = await fetch(`${API}${path}`, { headers: { "X-Authorization": apiKey, accept: "application/json" } });
  if (!res.ok) throw new Error(`easybroker_${res.status}`);
  return (await res.json()) as Json;
}

/** Comprueba una llave antes de guardarla. */
export async function ebCheckKey(apiKey: string) {
  const body = await eb(apiKey, "/properties?page=1&limit=1");
  return { total: Number((body.pagination as Json | undefined)?.total ?? 0) };
}

/** Convierte una propiedad de EasyBroker en uno o dos anuncios (venta y/o renta) para KeDATE. */
export function ebToItems(p: Json, consent: boolean): Json[] {
  const loc = (p.location ?? {}) as Json;
  const parts = String(loc.name ?? "").split(",").map((s) => s.trim()).filter(Boolean);
  const city = parts.length >= 2 ? parts[parts.length - 2] : parts[0];
  const zone = parts.length >= 3 ? parts[0] : undefined;
  if (!city) return [];
  const type = TYPE_FROM_EB.find(([re]) => re.test(String(p.property_type ?? "")))?.[1];
  if (!type) return [];
  const isLand = type === "terreno";
  const agent = (p.agent ?? {}) as Json;
  const photos = ((p.property_images as Json[]) ?? []).map((i) => String(i.url ?? "")).filter((u) => u.startsWith("https://")).slice(0, 15);
  const publicUrl = String(p.public_url ?? `https://www.easybroker.com/mx/listings/${p.public_id}`);
  const lat = num(loc.latitude) ? Number(loc.latitude) : undefined;
  const lng = Number(loc.longitude);
  const address = [loc.street, loc.exterior_number].filter(Boolean).join(" ").trim();

  return ((p.operations as Json[]) ?? []).flatMap((o) => {
    const op = o.type === "sale" ? "sale" : o.type === "rental" ? "rent" : null;
    const price = num(o.amount);
    if (!op || !price) return [];
    return [{
      source: "api",
      source_url: op === "rent" ? `${publicUrl}#renta` : publicUrl,
      property: JSON.parse(JSON.stringify({
        operation: op,
        property_type: type,
        title: String(p.title ?? "").slice(0, 140),
        city,
        zone: zone?.slice(0, 80),
        state: parts.length ? parts[parts.length - 1] : undefined,
        address: address ? address.slice(0, 300) : undefined,
        postal_code: /^\d{5}$/.test(String(loc.postal_code ?? "")) ? String(loc.postal_code) : undefined,
        lat: lat !== undefined && Number.isFinite(lng) && lng !== 0 ? lat : undefined,
        lng: lat !== undefined && Number.isFinite(lng) && lng !== 0 ? lng : undefined,
        bedrooms: isLand ? undefined : num(p.bedrooms),
        bathrooms: isLand ? undefined : num(p.bathrooms),
        area_m2: isLand ? undefined : num(p.construction_size),
        land_m2: num(p.lot_size),
        parking: isLand ? undefined : num(p.parking_spaces),
      })),
      listing: JSON.parse(JSON.stringify({
        price,
        currency: String(o.currency ?? "MXN").toUpperCase() === "USD" ? "USD" : "MXN",
        photos,
        description: p.description ? String(p.description).slice(0, 5000) : undefined,
      })),
      ...(consent && (agent.email || agent.mobile_phone)
        ? { contact: JSON.parse(JSON.stringify({
            name: agent.full_name ?? agent.name ?? undefined,
            phone: agent.mobile_phone ? String(agent.mobile_phone).slice(0, 40) : undefined,
            email: agent.email ? String(agent.email) : undefined,
          })) }
        : {}),
    }];
  });
}

/** Lee una página de propiedades publicadas (con detalle) de una inmobiliaria. */
export async function ebFetchPage(apiKey: string, page: number, limit = 20) {
  const list = await eb(apiKey, `/properties?page=${page}&limit=${limit}&search[statuses][]=published`);
  const content = (list.content as Json[]) ?? [];
  const details: Json[] = [];
  for (const c of content) {
    try {
      details.push(await eb(apiKey, `/properties/${c.public_id}`));
    } catch {
      details.push(c);
    }
  }
  const next = (list.pagination as Json | undefined)?.next_page;
  return { details, hasNext: Boolean(next) };
}

export type BrokerSource = { id: string; name: string; api_key: string; contact_consent: boolean; next_page: number };

export async function ebEnabledSources(db: SupabaseClient) {
  const { data, error } = await db.from("broker_sources")
    .select("id, name, api_key, contact_consent, next_page").eq("provider", "easybroker").eq("enabled", true);
  if (error) throw error;
  return (data ?? []) as BrokerSource[];
}
