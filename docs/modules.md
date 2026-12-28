# Module structure

- `cmd/db-gateway`: executable and process lifecycle.
- `internal/gateway`: transparent TCP routing, grouped switch, configuration persistence.
- `internal/control`: HTTP administration API, embedded dashboard.
- `internal/adapter`: upstream settings, Probe/Capture interfaces, sanitized query sample contract and redaction.
- `internal/adapters`: registry and per-engine packages (`postgresql`, `redis`, `mongodb`, `clickhouse`). Add an engine by implementing the shared contract and registering it; no changes to TCP forwarding.
- `internal/analytics`: opt-in polling, baseline/deduplication, retention, SQL aggregate/read model. Collection is upstream-native and does not identify only gateway traffic. No automatic database instrumentation changes.
