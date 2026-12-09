import test from "node:test";
import assert from "node:assert/strict";
import { createGamingRealtimeServer } from "../dist/server.js";

async function withServer(run) {
  const server = createGamingRealtimeServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  try { await run(`http://127.0.0.1:${address.port}`); }
  finally { await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve())); }
}
async function createSession(base) {
  const response = await fetch(`${base}/sessions`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ id: "s1", mapId: "arena", players: ["p1", "p2"] }) });
  assert.equal(response.status, 201);
  return response.json();
}

test("sessions and telemetry use bounded cursor pages", async () => {
  await withServer(async (base) => {
    await createSession(base);
    const created = await fetch(`${base}/sessions`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ id: "s2", mapId: "arena", players: ["p3"] }) });
    assert.equal(created.status, 201);
    const sessionPage = await fetch(`${base}/sessions?limit=1`);
    const page = await sessionPage.json();
    assert.equal(page.sessions.length, 1);
    assert.equal(page.hasMore, true);
    const ingested = await fetch(`${base}/sessions/s1/telemetry`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ events: [
      { id: "e1", playerId: "p1", kind: "score", data: { points: 10 } },
      { id: "e2", playerId: "p2", kind: "movement", data: { x: 2, y: 3 } }
    ] }) });
    assert.equal(ingested.status, 202);
    const eventPage = await (await fetch(`${base}/events?limit=1`)).json();
    assert.equal(eventPage.events.length, 1);
    assert.equal(eventPage.hasMore, true);
    const next = await (await fetch(`${base}/events?after=${eventPage.nextCursor}`)).json();
    assert.equal(next.events[0].id, "e2");
  });
});

test("telemetry participants, batches, and payloads are validated", async () => {
  await withServer(async (base) => {
    await createSession(base);
    const stranger = await fetch(`${base}/sessions/s1/telemetry`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ events: [{ id: "e1", playerId: "stranger", kind: "action", data: {} }] }) });
    assert.equal(stranger.status, 400);
    const oversizedData = await fetch(`${base}/sessions/s1/telemetry`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ events: [{ id: "e1", playerId: "p1", kind: "action", data: { text: "x".repeat(3000) } }] }) });
    assert.equal(oversizedData.status, 400);
    const tooMany = await fetch(`${base}/sessions/s1/telemetry`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ events: Array.from({ length: 101 }, (_, index) => ({ id: `e${index}`, playerId: "p1", kind: "action", data: {} })) }) });
    assert.equal(tooMany.status, 400);
  });
});

test("server-sent event stream replays telemetry and accepts a cursor", async () => {
  await withServer(async (base) => {
    await createSession(base);
    const ingested = await fetch(`${base}/sessions/s1/telemetry`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ events: [{ id: "live-1", playerId: "p1", kind: "action", data: { name: "jump" } }] }) });
    assert.equal(ingested.status, 202);
    const controller = new AbortController();
    const stream = await fetch(`${base}/events/stream?after=0`, { signal: controller.signal });
    assert.equal(stream.status, 200);
    assert.match(stream.headers.get("content-type"), /text\/event-stream/);
    const reader = stream.body.getReader();
    let text = "";
    while (!text.includes("live-1")) {
      const item = await reader.read();
      if (item.done) break;
      text += new TextDecoder().decode(item.value);
    }
    assert.match(text, /event: telemetry/);
    assert.match(text, /live-1/);
    controller.abort();
    const liveController = new AbortController();
    const liveStream = await fetch(`${base}/events/stream?after=2`, { signal: liveController.signal });
    assert.equal(liveStream.status, 200);
    const liveReader = liveStream.body.getReader();
    const nextIngested = await fetch(`${base}/sessions/s1/telemetry`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ events: [{ id: "live-2", playerId: "p2", kind: "score", data: { points: 15 } }] }) });
    assert.equal(nextIngested.status, 202);
    let liveText = "";
    while (!liveText.includes("live-2")) {
      const item = await liveReader.read();
      if (item.done) break;
      liveText += new TextDecoder().decode(item.value);
    }
    assert.match(liveText, /live-2/);
    liveController.abort();
  });
});


\n