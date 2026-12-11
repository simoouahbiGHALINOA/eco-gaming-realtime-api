import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";
import { withPlatform } from "./platform.js";

const MAX_BODY_BYTES = 64 * 1024;
const MAX_SESSIONS = 1_000;
const MAX_EVENTS = 5_000;
const MAX_BATCH_SIZE = 100;
const MAX_SESSION_PLAYERS = 64;
const MAX_SSE_CLIENTS = 50;
const MAX_PAGE_SIZE = 100;
const MAX_REPLAY = 5_000;
const EVENT_KINDS = ["movement", "score", "action", "state"] as const;
type EventKind = (typeof EVENT_KINDS)[number];
export interface GameSession { id: string; mapId: string; players: string[]; status: "active" | "completed"; startedAt: string; cursor: number; }
export interface GameTelemetryEvent { id: string; sessionId: string; playerId: string; kind: EventKind; occurredAt: string; data: Record<string, unknown>; cursor: number; }
class ApiError extends Error { constructor(message: string, readonly status = 400) { super(message); } }
function isObject(value: unknown): value is Record<string, unknown> { return typeof value === "object" && value !== null && !Array.isArray(value); }
function text(value: unknown, field: string, maxLength = 80): string {
  if (typeof value !== "string" || value.trim().length === 0 || value.trim().length > maxLength) throw new ApiError(`${field} must be a non-empty string of at most ${maxLength} characters`);
  return value.trim();
}
function isoTimestamp(value: unknown, field: string, defaultToNow = false): string {
  const selected = value === undefined && defaultToNow ? new Date().toISOString() : value;
  if (typeof selected !== "string" || !Number.isFinite(Date.parse(selected))) throw new ApiError(`${field} must be a valid timestamp`);
  return new Date(selected).toISOString();
}
async function readJson(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    length += buffer.byteLength;
    if (length > MAX_BODY_BYTES) throw new ApiError("request body exceeds 64 KiB", 413);
    chunks.push(buffer);
  }
  try { return JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown; }
  catch { throw new ApiError("request body must contain valid JSON"); }
}
function send(response: ServerResponse, status: number, body: unknown): void { response.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" }); response.end(JSON.stringify(body)); }
function queryInteger(value: string | null, fallback: number, max: number, field: string): number {
  if (value === null) return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > max) throw new ApiError(`${field} must be an integer from 0 to ${max}`);
  return parsed;
}
function makeSession(value: unknown, cursor: number): GameSession {
  if (!isObject(value)) throw new ApiError("session must be a JSON object");
  if (!Array.isArray(value.players) || value.players.length < 1 || value.players.length > MAX_SESSION_PLAYERS) throw new ApiError(`players must contain 1 to ${MAX_SESSION_PLAYERS} player ids`);
  const players = value.players.map((player) => text(player, "player id"));
  if (new Set(players).size !== players.length) throw new ApiError("players must not contain duplicates");
  if (value.status !== undefined && value.status !== "active" && value.status !== "completed") throw new ApiError("status must be active or completed");
  return { id: text(value.id, "id"), mapId: text(value.mapId, "mapId"), players, status: value.status === "completed" ? "completed" : "active", startedAt: isoTimestamp(value.startedAt, "startedAt", true), cursor };
}
function makeEvent(value: unknown, session: GameSession, cursor: number): GameTelemetryEvent {
  if (!isObject(value)) throw new ApiError("each telemetry event must be a JSON object");
  if (typeof value.kind !== "string" || !EVENT_KINDS.includes(value.kind as EventKind)) throw new ApiError(`kind must be one of ${EVENT_KINDS.join(", ")}`);
  const playerId = text(value.playerId, "playerId");
  if (!session.players.includes(playerId)) throw new ApiError(`playerId ${playerId} is not a participant in session ${session.id}`);
  if (!isObject(value.data)) throw new ApiError("data must be a JSON object");
  if (Buffer.byteLength(JSON.stringify(value.data), "utf8") > 2_048) throw new ApiError("event data must not exceed 2 KiB");
  return { id: text(value.id, "event id"), sessionId: session.id, playerId, kind: value.kind as EventKind, occurredAt: isoTimestamp(value.occurredAt, "occurredAt", true), data: value.data, cursor };
}
export function createGamingRealtimeServer(): Server {
  const sessions: GameSession[] = [];
  const events: GameTelemetryEvent[] = [];
  const subscribers = new Set<ServerResponse>();
  let nextCursor = 1;
  let evictedThrough = 0;
  const broadcast = (event: GameTelemetryEvent): void => {
    const frame = `id: ${event.cursor}\nevent: telemetry\ndata: ${JSON.stringify(event)}\n\n`;
    for (const subscriber of subscribers) if (!subscriber.write(frame)) subscriber.destroy();
  };
  const server = createServer(async (request, response) => {
    try {
      const url = new URL(request.url ?? "/", "http://localhost");
      if (request.method === "GET" && url.pathname === "/health") return send(response, 200, { status: "ok", service: "eco-gaming-realtime-api" });
      if (request.method === "POST" && url.pathname === "/sessions") {
        const candidate = makeSession(await readJson(request), nextCursor);
        if (sessions.some((session) => session.id === candidate.id)) throw new ApiError("session id already exists", 409);
        if (sessions.length >= MAX_SESSIONS) throw new ApiError("session capacity reached", 503);
        nextCursor += 1;
        sessions.push(candidate);
        return send(response, 201, candidate);
      }
      if (request.method === "GET" && url.pathname === "/sessions") {
        const after = queryInteger(url.searchParams.get("after"), 0, Number.MAX_SAFE_INTEGER, "after");
        const limit = queryInteger(url.searchParams.get("limit"), 50, MAX_PAGE_SIZE, "limit");
        if (limit === 0) throw new ApiError("limit must be at least 1");
        const matching = sessions.filter((session) => session.cursor > after);
        const page = matching.slice(0, limit);
        return send(response, 200, { sessions: page, nextCursor: page.length ? page[page.length - 1].cursor : after, hasMore: matching.length > page.length });
      }
      const sessionMatch = /^\/sessions\/([^/]+)\/telemetry$/.exec(url.pathname);
      if (request.method === "POST" && sessionMatch) {
        const sessionId = decodeURIComponent(sessionMatch[1]);
        const session = sessions.find((item) => item.id === sessionId);
        if (!session) throw new ApiError("session not found", 404);
        if (session.status !== "active") throw new ApiError("telemetry cannot be added to a completed session", 409);
        const input = await readJson(request);
        if (!isObject(input) || !Array.isArray(input.events)) throw new ApiError("body must contain an events array");
        if (input.events.length < 1 || input.events.length > MAX_BATCH_SIZE) throw new ApiError(`events must contain 1 to ${MAX_BATCH_SIZE} records`);
        const seen = new Set(events.map((event) => event.id));
        const created: GameTelemetryEvent[] = [];
        for (const raw of input.events) {
          const event = makeEvent(raw, session, nextCursor + created.length);
          if (seen.has(event.id) || created.some((item) => item.id === event.id)) throw new ApiError(`duplicate telemetry id: ${event.id}`, 409);
          created.push(event);
        }
        nextCursor += created.length;
        events.push(...created);
        if (events.length > MAX_EVENTS) {
          const evicted = events.splice(0, events.length - MAX_EVENTS);
          evictedThrough = evicted[evicted.length - 1]?.cursor ?? evictedThrough;
        }
        for (const event of created) broadcast(event);
        return send(response, 202, { accepted: created.length, retained: events.length, nextCursor: created[created.length - 1].cursor });
      }
      if (request.method === "GET" && url.pathname === "/events") {
        const after = queryInteger(url.searchParams.get("after"), 0, Number.MAX_SAFE_INTEGER, "after");
        const limit = queryInteger(url.searchParams.get("limit"), 50, MAX_PAGE_SIZE, "limit");
        if (limit === 0) throw new ApiError("limit must be at least 1");
        if (after < evictedThrough) throw new ApiError("cursor is older than retained telemetry; request a fresh cursor", 410);
        const matching = events.filter((event) => event.cursor > after);
        const page = matching.slice(0, limit);
        return send(response, 200, { events: page, nextCursor: page.length ? page[page.length - 1].cursor : after, hasMore: matching.length > page.length, retained: events.length });
      }
      if (request.method === "GET" && url.pathname === "/events/stream") {
        const after = queryInteger(url.searchParams.get("after"), 0, Number.MAX_SAFE_INTEGER, "after");
        if (subscribers.size >= MAX_SSE_CLIENTS) throw new ApiError("stream subscriber capacity reached", 503);
        if (after < evictedThrough) throw new ApiError("cursor is older than retained telemetry; request a fresh cursor", 410);
        const replay = events.filter((event) => event.cursor > after).slice(0, MAX_REPLAY);
        response.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache, no-transform", connection: "keep-alive", "x-accel-buffering": "no" });
        response.write(": connected\n\n");
        for (const event of replay) response.write(`id: ${event.cursor}\nevent: telemetry\ndata: ${JSON.stringify(event)}\n\n`);
        subscribers.add(response);
        const heartbeat = setInterval(() => { if (!response.destroyed) response.write(": heartbeat\n\n"); }, 15_000);
        response.on("close", () => { clearInterval(heartbeat); subscribers.delete(response); });
        return;
      }
      return send(response, 404, { error: "not found" });
    } catch (error) {
      const status = error instanceof ApiError ? error.status : 500;
      return send(response, status, { error: error instanceof Error ? error.message : "internal server error" });
    }
  });
  return withPlatform(server, "eco-gaming-realtime-api");
}
if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  const port = Number(process.env.PORT ?? 4173);
  const host = process.env.HOST ?? "127.0.0.1";
  createGamingRealtimeServer().listen(port, host, () => console.log(`eco-gaming-realtime-api listening on http://${host}:${port}`));
}

