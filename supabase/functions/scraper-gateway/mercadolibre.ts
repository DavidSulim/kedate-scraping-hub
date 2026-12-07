// Mercado Libre por API oficial (OAuth 2.0). Sin scraping.
// Secretos: ML_CLIENT_ID, ML_CLIENT_SECRET. Redirect URI registrada en la app de ML:
//   https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway/oauth/mercadolibre/callback
import type { SupabaseClient } from "npm:@supabase/supabase-js@2";

type Json = Record<string, unknown>;

export const ML_REDIRECT_URI =
  "https://ddzzqvsedotyhjewjmrl.supabase.co/functions/v1/scraper-gateway/oauth/mercadolibre/callback";
const API = "https://api.mercadolibre.com";
const AUTH = "https://auth.mercadolibre.com.mx/authorization";
const CATEGORY = "MLM1459"; // Inmuebles (México)

const clientId = () => (Deno.env.get("ML_CLIENT_ID") ?? "").trim();
const clientSecret = () => (Deno.env.get("ML_CLIENT_SECRET") ?? "").trim();
export const mlConfigured = () => Boolean(clientId() && clientSecret());

export async function mlAuthorizeUrl(db: SupabaseClient) {
  const state = crypto.randomUUID();
  await db.from("hub_settings").upsert({ key: "ml_oauth_state", value: state, updated_at: new Date().toISOString() });
  const u = new URL(AUTH);
  u.searchParams.set("response_type", "code");
  u.searchParams.set("client_id", clientId());
  u.searchParams.set("redirect_uri", ML_REDIRECT_URI);
  u.searchParams.set("state", state);
  return u.toString();
}

async function saveToken(db: SupabaseClient, t: Json) {
  const expires = new Date(Date.now() + (Number(t.expires_in) || 21600) * 1000 - 120_000).toISOString();
  const { error } = await db.from("source_credentials").upsert({
    provider: "mercadolibre",
    access_token: String(t.access_token),
    refresh_token: t.refresh_token ? String(t.refresh_token) : null,
    expires_at: expires,
    account_id: t.user_id ? String(t.user_id) : null,
    updated_at: new Date().toISOString(),
  });
  if (error) throw error;
}

async function tokenRequest(params: Record<string, string>) {
  const res = await fetch(`${API}/oauth/token`, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded", accept: "application/json" },
    body: new URLSearchParams({ client_id: clientId(), client_secret: clientSecret(), ...params }),
  });
  const body = (await res.json().catch(() => ({}))) as Json;
  if (!res.ok || !body.access_token) throw new Error(`ml_oauth_${res.status}:${String(body.message ?? body.error ?? "")}`.slice(0, 200));
  return body;
}

export async function mlHandleCallback(db: SupabaseClient, url: URL) {
  const code = url.searchParams.get("code");
  const state = url.searchParams.get("state");
  const { data } = await db.from("hub_settings").select("value, updated_at").eq("key", "ml_oauth_state").maybeSingle();
  if (!code || !state || !data || data.value !== state || Date.now() - Date.parse(data.updated_at) > 15 * 60_000) {
    throw new Error("estado_oauth_invalido");
  }
  await saveToken(db, await tokenRequest({ grant_type: "authorization_code", code, redirect_uri: ML_REDIRECT_URI }));
  await db.from("hub_settings").delete().eq("key", "ml_oauth_state");
}

async function accessToken(db: SupabaseClient) {
  const { data } = await db.from("source_credentials").select("*").eq("provider", "mercadolibre").maybeSingle();
  if (!data) throw new Error("mercadolibre_no_conectado");
  if (Date.parse(data.expires_at) > Date.now()) return String(data.access_token);
  if (!data.refresh_token) throw new Error("mercadolibre_token_vencido");
  const t = await tokenRequest({ grant_type: "refresh_token", refresh_token: String(data.refresh_token) });
  await saveToken(db, t);
  return String(t.access_token);
}

export async function mlStatus(db: SupabaseClient) {
  const { data } = await db.from("source_credentials").select("expires_at, account_id, updated_at")
    .eq("provider", "mercadolibre").maybeSingle();
  return { configured: mlConfigured(), connected: Boolean(data), account_id: data?.account_id ?? null };
}

const TYPE_Q: Record<string, string> = {
  departamento: "departamento", casa: "casa", terreno: "terreno", local: "local comercial", oficina: "oficina", bodega: "bodega",
};
const TYPE_FROM_ML: Array<[RegExp, string]> = [
  [/departamento|depto|loft|penthouse/i, "departamento"], [/casa|residencia/i, "casa"], [/terreno|lote/i, "terreno"],
  [/local/i, "local"], [/oficina/i, "oficina"], [/bodega|nave/i, "bodega"],
];

const attr = (item: Json, id: string) => {
  const a = ((item.attributes as Json[]) ?? []).find((x) => x.id === id);
  if (!a) return undefined;
  const struct = a.value_struct as Json | undefined;
  return (struct?.number as number | undefined) ?? (a.value_name as string | undefined);
};
const num = (v: unknown) => {
  const n = Number(String(v ?? "").replace(/[^0-9.]/g, ""));
  return Number.isFinite(n) && n > 0 ? n : undefined;
};
const norm = (s: unknown) => String(s ?? "").toLowerCase().normalize("NFD").replace(/[̀-ͯ]/g, "");

/** Busca en Mercado Libre y devuelve anuncios en el formato de ingesta de KeDATE. */
export async function mlSearch(db: SupabaseClient, criteria: Json, maxItems: number) {
  const token = await accessToken(db);
  const op = criteria.operation === "rent" ? "rent" : "sale";
  const types = (Array.isArray(criteria.property_types) && criteria.property_types.length
    ? criteria.property_types : ["departamento"]) as string[];
  const cities = (Array.isArray(criteria.cities) && criteria.cities.length ? criteria.cities : ["Cancún"]) as string[];
  const out: Json[] = [];
  const seen = new Set<string>();

  for (const t of types.slice(0, 3)) {
    for (const city of cities.slice(0, 3)) {
      for (let offset = 0; offset < 200 && out.length < maxItems; offset += 50) {
        const u = new URL(`${API}/sites/MLM/search`);
        u.searchParams.set("category", CATEGORY);
        u.searchParams.set("q", `${TYPE_Q[t] ?? t} ${op === "rent" ? "renta" : "venta"} ${city}`);
        u.searchParams.set("limit", "50");
        u.searchParams.set("offset", String(offset));
        const res = await fetch(u, { headers: { Authorization: `Bearer ${token}`, accept: "application/json" } });
        if (!res.ok) throw new Error(`ml_search_${res.status}`);
        const body = (await res.json()) as Json;
        const results = (body.results as Json[]) ?? [];
        if (results.length === 0) break;

        for (const it of results) {
          const permalink = String(it.permalink ?? "").split("?")[0].split("#")[0];
          if (!permalink || seen.has(permalink)) continue;
          const loc = (it.location ?? {}) as Json;
          const cityName = String((loc.city as Json | undefined)?.name ?? "");
          if (cityName && !norm(cityName).includes(norm(city).split(" ")[0])) continue;
          const opName = norm(attr(it, "OPERATION"));
          if (opName && ((op === "sale" && !opName.includes("venta")) || (op === "rent" && !opName.includes("renta")))) continue;
          const price = num(it.price);
          if (!price) continue;
          const mlType = String(attr(it, "PROPERTY_TYPE") ?? it.title ?? "");
          const type = TYPE_FROM_ML.find(([re]) => re.test(mlType))?.[1] ?? t;
          const isLand = type === "terreno";
          const lat = num(loc.latitude), lng = Number(loc.longitude);
          const thumb = String(it.thumbnail ?? "").replace(/^http:/, "https:").replace(/-I\.(jpg|webp)$/, "-O.$1");
          seen.add(permalink);
          out.push({
            source: "api",
            source_url: permalink,
            property: JSON.parse(JSON.stringify({
              operation: op,
              property_type: type,
              title: String(it.title ?? "").slice(0, 140),
              city,
              zone: (loc.neighborhood as Json | undefined)?.name ? String((loc.neighborhood as Json).name).slice(0, 80) : undefined,
              address: loc.address_line ? String(loc.address_line).slice(0, 300) : undefined,
              lat: lat && Number.isFinite(lng) && lng !== 0 ? Number(loc.latitude) : undefined,
              lng: lat && Number.isFinite(lng) && lng !== 0 ? lng : undefined,
              bedrooms: isLand ? undefined : num(attr(it, "BEDROOMS")),
              bathrooms: isLand ? undefined : num(attr(it, "FULL_BATHROOMS")),
              area_m2: isLand ? undefined : num(attr(it, "COVERED_AREA")),
              land_m2: num(attr(it, "TOTAL_AREA")),
              parking: isLand ? undefined : num(attr(it, "PARKING_LOTS")),
            })),
            listing: {
              price,
              currency: it.currency_id === "USD" ? "USD" : "MXN",
              photos: thumb.startsWith("https://") ? [thumb] : [],
            },
          });
          if (out.length >= maxItems) break;
        }
        if (results.length < 50) break;
      }
    }
  }
  return out;
}
