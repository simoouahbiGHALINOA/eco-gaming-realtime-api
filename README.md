# eco-gaming-realtime-api

A strict TypeScript HTTP service for game sessions and live telemetry, with bounded in-memory retention, cursor pagination, and Server-Sent Events (SSE).

## Run and validate

Requires Node.js 22 or newer.

```powershell
npm ci
npm run lint
npm run check
npm test
npm run build
npm start
```

The service listens on `127.0.0.1:4173` by default. Override with `PORT` and `HOST`.

## HTTP API

- `GET /health` — service health.
- `POST /sessions` — create `{ "id", "mapId", "players": ["player-id"] }`; `players` contains 1–64 unique participants.
- `GET /sessions?after=0&limit=50` — cursor-paginated sessions (maximum page size 100).
- `POST /sessions/{id}/telemetry` — ingest `{ "events": [{ "id", "playerId", "kind", "occurredAt?", "data" }] }`; kinds are `movement`, `score`, `action`, and `state`.
- `GET /events?after=0&limit=50` — cursor-paginated telemetry.
- `GET /events/stream?after=0` — SSE replay followed by live telemetry frames. Each frame has its monotonically increasing cursor in the SSE `id` field; reconnect with `Last-Event-ID` copied to `after`.

## Bounds and runtime model

Request bodies are capped at 64 KiB, event batches at 100, event data at 2 KiB, sessions at 1,000, telemetry retention at 5,000 events, and concurrent SSE clients at 50. Oldest events are evicted; cursors older than retained telemetry are rejected with HTTP 410. Event IDs are unique within retained history. Process-local state is reset on restart; use a durable, shared store for production multi-instance deployments.

See [architecture](docs/architecture.md) and the [project site](docs/index.html).
