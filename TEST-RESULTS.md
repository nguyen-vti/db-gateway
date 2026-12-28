# Verification — 2026-12-28

- Go 1.27.5, Linux AMD64. Native static binary built with CGO disabled and tested by its actual HTTP UI.
- `go test -race -count=1 -v ./...`: 10 automated unit/integration-style tests PASS, 0 failed, 1 opt-in real DB test skipped in default suite. `go vet ./...`: PASS. Tests include persistent group switch, drain timeout, safe waiting, force close, preflight failure, target death during drain, immutable bindings, persistence failure, config lock, connection cap and API authorization/validation.
- `DBGW_REAL=1 go test -count=1 -run TestRealDatabases -v`: PASS against **eight disposable actual database instances**: PostgreSQL 17.12 (2), Redis 8.0.2 (2, password protected), MongoDB 7.0.16 (2, standalone), ClickHouse 26.8.78.4 (2, TCP/HTTP). Native driver client objects retained across STG → PRE → STG; read-only retries permitted during reconnect. Verified writes via each PRE route changed PRE only and left STG marker unchanged, including ClickHouse native and HTTP. Real test uses local fixtures and no project data. No claim of uninterrupted sessions, production auth configurations, TLS/cluster topology, load benchmark or HA.
- Headless Chromium PASS: login, create upstreams, test probe, create route, expand five fixture routes, group switch repeatedly, confirm traffic marker, audit and mobile overflow check. `docs/dashboard.png` is a real captured dashboard using synthetic test endpoints, not deployed data.
- Docker Compose supplied, not run because Docker is unavailable in the test environment.

Raw evidence: `qa/race-result.txt`, `qa/vet-result.txt`, `qa/real-integration-result.txt`, `qa/browser-smoke-result.txt`.
