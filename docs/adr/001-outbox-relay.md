# ADR-001: Custom Go Outbox Relay over Debezium WAL CDC
- **Status:** Accepted
- **Context:** RiftPlane must stay within an 8–10 GB total local RAM budget while guaranteeing atomic database writes and Redpanda publication with full OpenTelemetry trace context.
- **Decision:** Implement a lightweight Go Outbox Relay using `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 100` woken by PostgreSQL `LISTEN/NOTIFY` with a `250 ms` fallback ticker.
- **Consequences:** Eliminates Kafka Connect/Debezium JVM RAM overhead (~1.5–2 GB), preserves native W3C `traceparent` injection into Redpanda headers, and allows deterministic unit and chaos testing. Trades sub-millisecond WAL log-tailing for ~5–250 ms relay latency, which is negligible for async PDF ingestion.
