# Architecture

```text
session create -> participant validation -> bounded session registry
telemetry batch -> session/participant/domain validation -> 5,000-event ring
                                                        |-> cursor REST pages
                                                        +-> bounded SSE fan-out
```

A session defines the allowed participant set. Telemetry ingestion validates session state, participant membership, event kind, payload shape, timestamp, duplicate ID, request size, and batch size before assigning monotonically increasing cursors. Both session and telemetry reads use `after` cursors with maximum page size 100.

SSE clients request `/events/stream?after=<cursor>`. The service replays retained events after that cursor and then broadcasts newly accepted events. A reconnect uses the last frame's `id` as its cursor. At most 50 connections are held; heartbeat frames keep idle connections open, and response closure removes the subscriber. A cursor older than the retained event window receives HTTP 410 so clients can reset explicitly.

Storage is process-local and bounded: 1,000 sessions and 5,000 events. Old events are evicted and IDs are de-duplicated within retained history. Production deployments should put the cursor/event log in a durable shared store and enforce authentication/tenant isolation at the edge.
