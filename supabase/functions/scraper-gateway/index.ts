// KeDATE · Hub de scraping — scraper-gateway
//
// Una sola función con dos caras:
//   1. HTTP (para n8n y para el servidor de KeDATE)
//        GET    /scraper-gateway/health
//        POST   /scraper-gateway/searches            crea trabajos por portal
//        DELETE /scraper-gateway/searches/:searchId  cancela los trabajos de una búsqueda
//        POST   /scraper-gateway/jobs/claim          toma el siguiente trabajo (lease)
//        POST   /scraper-gateway/jobs/:id/listings   anuncios normalizados → KeDATE
//        POST   /scraper-gateway/jobs/:id/progress   avance
//        POST   /scraper-gateway/jobs/:id/done       fin correcto
//        POST   /scraper-gateway/jobs/:id/error      fin con error
//        POST   /scraper-gateway/flush               reenvía lo pendiente a KeDATE
//   2. WebSocket (wss://<ref>.functions.supabase.co/scraper-gateway?token=...)
//        hello · job.request · job.assign · job.none · job.progress · listing.item ·
//        listing.ack · job.done · job.error · job.cancel · ping/pong · server.restarting
//
// Autenticación: secreto compartido HUB_SECRET en la cabecera `x-hub-secret`
// (HTTP) o en `?token=` / subprotocolo `hub.<secreto>` (WebSocket).
// Una Edge Function en plan de pago vive hasta 400 s: el socket avisa
// `server.restarting` a los 340 s y el worker se reconecta con session_id y
// last_event_id para recibir lo que se haya perdido.

import { createClient, type SupabaseClient } from "npm:@supabase/supabase-js@2";

const SUPABASE_URL = Deno.env.get("SUPABASE_URL")!;
const SERVICE_KEY = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY") ??
  (() => {
    try {
      return JSON.parse(Deno.env.get("SUPABASE_SECRET_KEYS") ?? "{}")["default"];
    } catch {
      return undefined;
    }
  })();
const HUB_SECRET = Deno.env.get("HUB_SECRET") ?? "";
// Destino de la ingesta. Mientras KeDATE no se vuelva a publicar, el INGEST_TOKEN nuevo solo aplica en la
// vista previa de Lovable (misma base de datos). Al publicar, cambiar a https://kedate.io/api/public/ingest-listings
// o poner el secreto KEDATE_INGEST_URL.
const KEDATE_INGEST_URL = Deno.env.get("KEDATE_INGEST_URL") ||
  "https://id-preview--2d9c21ef-5f99-4f66-bfd7-18cd1604fb30.lovable.app/api/public/ingest-listings";
// El token se lee en cada envío para tomar el valor nuevo sin esperar a que se recicle el worker.
const ingestToken = () => (Deno.env.get("KEDATE_INGEST_TOKEN") ?? "").trim();
// Webhook del flujo "KeDATE · Scraper de portales (Firecrawl)"; solo responde cuando el flujo está publicado.
const N8N_JOB_WEBHOOK_URL = Deno.env.get("N8N_JOB_WEBHOOK_URL") || "https://rhippies.app.n8n.cloud/webhook/kedate-hub-job";

const PREEMPTIVE_RESTART_MS = 340_000;
const CANCEL_CHECK_MS = 10_000;
const RESEND_UNCHANGED_AFTER_MS = 24 * 3600 * 1000;
const BUILD = "2026-12-07.4"; // cambia en cada despliegue para forzar workers nuevos

const db: SupabaseClient = createClient(SUPABASE_URL, SERVICE_KEY, {
  auth: { persistSession: false },
});

type Json = Record<string, unknown>;

// ---------------------------------------------------------------- utilidades
const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
  });

async function sha256(text: string) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

async function secretMatches(provided: string) {
  if (!HUB_SECRET || !provided) return false;
  const [a, b] = await Promise.all([sha256(provided), sha256(HUB_SECRET)]);
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function stableStringify(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(stableStringify).join(",")}]`;
  if (v && typeof v === "object") {
    return `{${Object.keys(v as Json).sort().map((k) => `${JSON.stringify(k)}:${stableStringify((v as Json)[k])}`).join(",")}}`;
  }
  return JSON.stringify(v);
}

const str = (v: unknown) => (typeof v === "string" && v.trim() ? v.trim() : null);

/** Revisión mínima; la validación completa la hace KeDATE (zod en ingest-listings). */
function checkItem(item: unknown): string | null {
  if (!item || typeof item !== "object") return "item_not_object";
  const it = item as Json;
  const p = (it.property ?? {}) as Json;
  const l = (it.listing ?? {}) as Json;
  if (!str(it.source_url)) return "missing source_url";
  try {
    new URL(String(it.source_url));
  } catch {
    return "invalid source_url";
  }
  if (!["sale", "rent"].includes(String(p.operation))) return "property.operation must be sale|rent";
  if (!str(p.property_type)) return "missing property.property_type";
  if (!str(p.title) || String(p.title).length < 3) return "missing property.title";
  if (!str(p.city)) return "missing property.city";
  if (typeof l.price !== "number" || !(l.price > 0)) return "listing.price must be > 0";
  return null;
}

// ---------------------------------------------------------------- KeDATE
async function sendToKedate(item: Json, searchId: string | null) {
  const token = ingestToken();
  if (!KEDATE_INGEST_URL || !token) {
    return { ok: false, outcome: null as string | null, error: "ingest_not_configured" };
  }
  const payload = { items: [{ ...item, source: "scraped", ...(searchId ? { search_id: searchId } : {}) }] };
  try {
    const res = await fetch(KEDATE_INGEST_URL, {
      method: "POST",
      headers: { "content-type": "application/json", "x-ingest-token": token },
      body: JSON.stringify(payload),
    });
    const body = await res.json().catch(() => ({})) as Json;
    if (!res.ok) return { ok: false, outcome: null, error: `kedate_${res.status}:${JSON.stringify(body).slice(0, 200)}` };
    const errores = (body.errores as Array<{ error: string }> | undefined) ?? [];
    const hard = errores.find((e) => !String(e.error).startsWith("warning:"));
    if (hard) return { ok: false, outcome: null, error: String(hard.error).slice(0, 300) };
    const outcome = Number(body.creados) ? "created" : Number(body.agrupados) ? "merged" : Number(body.actualizados) ? "updated" : "unknown";
    return { ok: true, outcome, error: errores[0]?.error ?? null };
  } catch (e) {
    return { ok: false, outcome: null, error: `network:${(e as Error).message}`.slice(0, 300) };
  }
}

/** Guarda un anuncio en el hub y lo reenvía a KeDATE. Devuelve el ack para el worker. */
async function processListing(jobId: string, rawItem: unknown) {
  const problem = checkItem(rawItem);
  if (problem) return { status: "rejected", error: problem };
  const item = rawItem as Json;
  const sourceUrl = String(item.source_url);

  const { data: job } = await db.from("scrape_jobs").select("id, portal, search_id, status").eq("id", jobId).maybeSingle();
  if (!job) return { status: "rejected", error: "unknown_job", source_url: sourceUrl };
  if (job.status === "cancelled") return { status: "cancelled", source_url: sourceUrl };

  const hash = await sha256(stableStringify({ property: item.property, listing: item.listing }));
  const { data: prev } = await db.from("scraped_listings")
    .select("id, content_hash, ingest_status, sent_at").eq("source_url", sourceUrl).maybeSingle();

  const now = new Date().toISOString();
  const unchanged = prev && prev.content_hash === hash && prev.ingest_status === "sent" &&
    prev.sent_at && Date.now() - Date.parse(prev.sent_at) < RESEND_UNCHANGED_AFTER_MS;

  // Una búsqueda de comprador siempre se reenvía (KeDATE liga el resultado a esa búsqueda).
  if (unchanged && !job.search_id) {
    await db.from("scraped_listings").update({ last_seen_at: now, job_id: jobId }).eq("id", prev.id);
    return { status: "skipped", outcome: "unchanged", source_url: sourceUrl };
  }

  const row = {
    job_id: jobId,
    portal: job.portal,
    source_url: sourceUrl,
    content_hash: hash,
    normalized: item,
    ingest_status: "pending",
    ingest_error: null,
    last_seen_at: now,
  };
  const { data: saved, error: saveErr } = await db.from("scraped_listings")
    .upsert(row, { onConflict: "source_url" }).select("id").single();
  if (saveErr) return { status: "error", error: saveErr.message, source_url: sourceUrl };

  const sent = await sendToKedate(item, job.search_id);
  // El contacto del broker no se queda en el hub una vez que KeDATE lo recibió.
  const { contact: _drop, ...withoutContact } = item;
  await db.from("scraped_listings").update(
    sent.ok
      ? { ingest_status: "sent", ingest_outcome: sent.outcome, ingest_error: sent.error, sent_at: now, normalized: withoutContact }
      : { ingest_status: sent.error === "ingest_not_configured" ? "pending" : "failed", ingest_error: sent.error },
  ).eq("id", saved.id);

  if (sent.ok) {
    await db.rpc("increment_job_counter", { p_job: jobId, p_field: "ingested" }).then(() => {}, () => {});
  }
  return {
    status: sent.ok ? "sent" : sent.error === "ingest_not_configured" ? "stored" : "failed",
    outcome: sent.outcome,
    error: sent.ok ? undefined : sent.error,
    source_url: sourceUrl,
  };
}

// ---------------------------------------------------------------- trabajos
async function createSearch(body: Json) {
  const criteria = (body.criteria ?? {}) as Json;
  const kind = body.kind === "crawl" ? "crawl" : "search";
  const searchId = str(body.search_id);
  const maxItems = Math.min(Math.max(Number(body.max_items) || 50, 1), 1000);
  let portals = Array.isArray(body.portals) ? (body.portals as unknown[]).map(String) : null;
  const { data: enabled, error } = await db.from("portals").select("id").eq("enabled", true);
  if (error) throw error;
  const allowed = new Set((enabled ?? []).map((p) => p.id as string));
  portals = (portals ?? [...allowed]).filter((p) => allowed.has(p));
  if (portals.length === 0) return json({ error: "no_enabled_portals" }, 400);

  const rows = portals.map((portal) => ({ kind, search_id: searchId, portal, criteria, max_items: maxItems }));
  const { data: jobs, error: insErr } = await db.from("scrape_jobs").insert(rows).select("id, portal, kind, search_id, criteria, max_items");
  if (insErr) throw insErr;

  // n8n recibe cada trabajo por webhook (si está configurado); si no, los workers los toman con /jobs/claim.
  if (N8N_JOB_WEBHOOK_URL) {
    await Promise.allSettled((jobs ?? []).map((j) =>
      fetch(N8N_JOB_WEBHOOK_URL, {
        method: "POST",
        headers: { "content-type": "application/json", "x-hub-secret": HUB_SECRET },
        body: JSON.stringify({ job: j }),
      })
    ));
  }
  return json({ search_id: searchId, jobs }, 202);
}

async function finishJob(jobId: string, status: "done" | "failed", body: Json) {
  const patch: Json = { status, finished_at: new Date().toISOString(), lease_until: null };
  if (typeof body.found === "number") patch.found = body.found;
  if (status === "failed") patch.error = String(body.error ?? "worker_error").slice(0, 500);
  const { data, error } = await db.from("scrape_jobs").update(patch).eq("id", jobId)
    .not("status", "eq", "cancelled").select("id, status, found, ingested").maybeSingle();
  if (error) throw error;
  return data;
}

async function progressJob(jobId: string, body: Json) {
  const patch: Json = { status: "running", lease_until: new Date(Date.now() + 600_000).toISOString() };
  if (typeof body.found === "number") patch.found = body.found;
  const { data } = await db.from("scrape_jobs").update(patch).eq("id", jobId)
    .in("status", ["assigned", "running"]).select("id, status").maybeSingle();
  return data;
}

async function flushPending(limit = 100) {
  const { data: rows } = await db.from("scraped_listings")
    .select("id, job_id, normalized, ingest_status").in("ingest_status", ["pending", "failed"]).limit(limit);
  let sent = 0, failed = 0;
  for (const r of rows ?? []) {
    const { data: job } = await db.from("scrape_jobs").select("search_id").eq("id", r.job_id).maybeSingle();
    const res = await sendToKedate(r.normalized as Json, job?.search_id ?? null);
    const { contact: _c, ...clean } = r.normalized as Json;
    await db.from("scraped_listings").update(
      res.ok
        ? { ingest_status: "sent", ingest_outcome: res.outcome, ingest_error: res.error, sent_at: new Date().toISOString(), normalized: clean }
        : { ingest_status: res.error === "ingest_not_configured" ? "pending" : "failed", ingest_error: res.error },
    ).eq("id", r.id);
    res.ok ? sent++ : failed++;
    if (res.error === "ingest_not_configured") break;
  }
  return { checked: rows?.length ?? 0, sent, failed };
}

// ---------------------------------------------------------------- WebSocket
function handleSocket(req: Request, url: URL) {
  const protocols = (req.headers.get("sec-websocket-protocol") ?? "").split(",").map((p) => p.trim());
  const proto = protocols.find((p) => p.startsWith("hub."));
  const { socket, response } = Deno.upgradeWebSocket(req, proto ? { protocol: proto, idleTimeout: 0 } : { idleTimeout: 0 });

  let resolveClosed!: () => void;
  const closed = new Promise<void>((r) => (resolveClosed = r));
  // @ts-ignore EdgeRuntime existe en Supabase Edge Functions
  EdgeRuntime.waitUntil(closed);

  let sessionId: string | null = null;
  let currentJob: string | null = null;
  const timers: number[] = [];

  const send = async (type: string, payload: Json = {}) => {
    let eventId: number | null = null;
    if (sessionId) {
      const { data } = await db.from("ws_events")
        .insert({ session_id: sessionId, direction: "out", event_type: type, payload }).select("id").single();
      eventId = data?.id ?? null;
    }
    if (socket.readyState === WebSocket.OPEN) {
      socket.send(JSON.stringify({ type, event_id: eventId, ts: new Date().toISOString(), ...payload }));
    }
  };
  const log = (type: string, payload: Json) =>
    sessionId ? db.from("ws_events").insert({ session_id: sessionId, direction: "in", event_type: type, payload }) : null;

  socket.onmessage = async (ev) => {
    let msg: Json;
    try {
      msg = JSON.parse(String(ev.data));
    } catch {
      return send("error", { error: "invalid_json" });
    }
    const type = String(msg.type ?? "");
    try {
      if (type === "ping") return socket.send(JSON.stringify({ type: "pong", ts: new Date().toISOString() }));

      if (type === "hello") {
        const workerId = str(msg.worker_id) ?? "worker";
        const portals = Array.isArray(msg.portals) ? (msg.portals as unknown[]).map(String) : [];
        const resume = str(msg.session_id);
        if (resume) {
          const { data } = await db.from("ws_sessions").select("id").eq("id", resume).maybeSingle();
          sessionId = data?.id ?? null;
        }
        if (!sessionId) {
          const { data } = await db.from("ws_sessions").insert({ worker_id: workerId, portals }).select("id").single();
          sessionId = data!.id;
        } else {
          await db.from("ws_sessions").update({ last_seen_at: new Date().toISOString() }).eq("id", sessionId);
        }
        await send("session_init", { session_id: sessionId });
        const lastEventId = Number(msg.last_event_id ?? 0);
        if (resume && lastEventId > 0) {
          const { data: missed } = await db.from("ws_events").select("id, event_type, payload")
            .eq("session_id", sessionId).eq("direction", "out").gt("id", lastEventId).order("id");
          for (const m of missed ?? []) {
            socket.send(JSON.stringify({ type: m.event_type, event_id: m.id, replay: true, ...(m.payload as Json) }));
          }
        }
        return;
      }

      if (!sessionId) return send("error", { error: "say_hello_first" });
      await log(type, msg);

      if (type === "job.request") {
        const { data: s } = await db.from("ws_sessions").select("worker_id, portals").eq("id", sessionId).single();
        const { data: job } = await db.rpc("claim_scrape_job", { p_worker: s!.worker_id, p_portals: s!.portals, p_lease_seconds: 600 });
        if (!job || !(job as Json).id) return send("job.none", {});
        currentJob = String((job as Json).id);
        return send("job.assign", { job });
      }
      if (type === "job.progress" && str(msg.job_id)) {
        await progressJob(String(msg.job_id), msg);
        return send("job.progress.ok", { job_id: msg.job_id });
      }
      if (type === "listing.item" && str(msg.job_id)) {
        const ack = await processListing(String(msg.job_id), msg.item);
        return send("listing.ack", { job_id: msg.job_id, ref: msg.ref ?? null, ...ack });
      }
      if ((type === "job.done" || type === "job.error") && str(msg.job_id)) {
        const done = await finishJob(String(msg.job_id), type === "job.done" ? "done" : "failed", msg);
        if (currentJob === msg.job_id) currentJob = null;
        return send(`${type}.ok`, { job: done });
      }
      return send("error", { error: "unknown_type", got: type });
    } catch (e) {
      return send("error", { error: (e as Error).message.slice(0, 300), on: type });
    }
  };

  socket.onopen = () => {
    // Avisa cancelaciones del trabajo en curso (el comprador salió o cambió filtros).
    timers.push(setInterval(async () => {
      if (!currentJob) return;
      const { data } = await db.from("scrape_jobs").select("status").eq("id", currentJob).maybeSingle();
      if (data?.status === "cancelled") {
        await send("job.cancel", { job_id: currentJob });
        currentJob = null;
      }
    }, CANCEL_CHECK_MS));
    timers.push(setTimeout(async () => {
      await send("server.restarting", { reconnect_with: { session_id: sessionId } });
      socket.close(1012, "Service restart");
    }, PREEMPTIVE_RESTART_MS));
  };
  socket.onclose = () => {
    timers.forEach((t) => clearInterval(t));
    resolveClosed();
  };
  socket.onerror = () => {};

  void url;
  return response;
}

// ---------------------------------------------------------------- servidor
Deno.serve(async (req) => {
  const url = new URL(req.url);
  const path = url.pathname.replace(/^.*\/scraper-gateway/, "") || "/";

  // WebSocket
  if ((req.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
    const protoSecret = (req.headers.get("sec-websocket-protocol") ?? "").split(",").map((p) => p.trim())
      .find((p) => p.startsWith("hub."))?.slice(4) ?? "";
    const token = url.searchParams.get("token") ?? protoSecret;
    if (!(await secretMatches(token))) return new Response("Unauthorized", { status: 401 });
    return handleSocket(req, url);
  }

  if (req.method === "GET" && path === "/health") {
    return json({
      ok: true,
      service: "kedate-scraper-gateway",
      build: BUILD,
      ingest_target: new URL(KEDATE_INGEST_URL).host,
      websocket: true,
      ingest_configured: Boolean(KEDATE_INGEST_URL && ingestToken()),
      n8n_webhook_configured: Boolean(N8N_JOB_WEBHOOK_URL),
      secret_configured: Boolean(HUB_SECRET),
    });
  }

  if (!(await secretMatches(req.headers.get("x-hub-secret") ?? ""))) {
    return json({ error: "unauthorized" }, 401);
  }

  try {
    const body = req.method === "GET" || req.method === "DELETE" ? {} : ((await req.json().catch(() => ({}))) as Json);
    let m: RegExpMatchArray | null;

    if (req.method === "POST" && path === "/searches") return await createSearch(body);

    if (req.method === "DELETE" && (m = path.match(/^\/searches\/([0-9a-f-]{36})$/))) {
      const { data, error } = await db.from("scrape_jobs").update({ status: "cancelled", finished_at: new Date().toISOString() })
        .eq("search_id", m[1]).in("status", ["queued", "assigned", "running"]).select("id");
      if (error) throw error;
      return json({ cancelled: data?.length ?? 0 });
    }

    if (req.method === "POST" && path === "/jobs/claim") {
      const worker = str(body.worker_id) ?? "n8n";
      const portals = Array.isArray(body.portals) ? (body.portals as unknown[]).map(String) : [];
      const { data, error } = await db.rpc("claim_scrape_job", { p_worker: worker, p_portals: portals, p_lease_seconds: 600 });
      if (error) throw error;
      return data && (data as Json).id ? json({ job: data }) : new Response(null, { status: 204 });
    }

    if (req.method === "POST" && (m = path.match(/^\/jobs\/([0-9a-f-]{36})\/listings$/))) {
      const items = Array.isArray(body.items) ? body.items : [];
      if (items.length === 0 || items.length > 100) return json({ error: "items: 1..100" }, 400);
      const acks = [];
      for (const it of items) acks.push(await processListing(m[1], it));
      return json({ job_id: m[1], acks });
    }

    if (req.method === "POST" && (m = path.match(/^\/jobs\/([0-9a-f-]{36})\/progress$/))) {
      return json({ job: await progressJob(m[1], body) });
    }
    if (req.method === "POST" && (m = path.match(/^\/jobs\/([0-9a-f-]{36})\/(done|error)$/))) {
      return json({ job: await finishJob(m[1], m[2] === "done" ? "done" : "failed", body) });
    }

    if (req.method === "POST" && path === "/flush") {
      return json(await flushPending(Math.min(Number(body.limit) || 100, 200)));
    }

    return json({ error: "not_found", path }, 404);
  } catch (e) {
    console.error("[scraper-gateway]", (e as Error).message);
    return json({ error: (e as Error).message.slice(0, 300) }, 500);
  }
});
