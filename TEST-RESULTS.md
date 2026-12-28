# Verification — 2026-12-28

- Go 1.27.5, Linux AMD64. Native static binary built with CGO disabled and tested by its actual HTTP UI.
- `go test -race -count=1 -v ./...`: 10 automated unit/integration-style tests PASS, 0 failed, 1 opt-in real DB test skipped in default suite. `go vet ./...`: PASS. Tests include persistent group switch, drain timeout, safe waiting, force close, preflight failure, target death during drain, immutable bindings, persistence failure, config lock, connection cap and API authorization/validation.
- `DBGW_REAL=1 go test -count=1 -run TestRealDatabases -v`: PASS against **eight disposable actual database instances**: PostgreSQL 17.12 (2), Redis 8.0.2 (2, password protected), MongoDB 7.0.16 (2, standalone), ClickHouse 26.8.78.4 (2, TCP/HTTP). Native driver client objects retained across STG → PRE → STG; read-only retries permitted during reconnect. Verified writes via each PRE route changed PRE only and left STG marker unchanged, including ClickHouse native and HTTP. Real test uses local fixtures and no project data. No claim of uninterrupted sessions, production auth configurations, TLS/cluster topology, load benchmark or HA.
- Headless Chromium PASS: login, create upstreams, test probe, create route, expand five fixture routes, group switch repeatedly, confirm traffic marker, audit and mobile overflow check. `docs/dashboard.png` is a real captured dashboard using synthetic test endpoints, not deployed data.
- Docker Compose supplied, not run because Docker is unavailable in the test environment.

Raw evidence: `qa/race-result.txt`, `qa/vet-result.txt`, `qa/real-integration-result.txt`, `qa/browser-smoke-result.txt`.

## v0.2.0 — adapter modules, Query Analytics, single image

- Go race suite: 17 automated tests pass, 2 opt-in real DB tests skip by default; go vet passes. Existing 10 gateway/control cases remain covered after relocation. Added SQL/Redis redaction, cumulative baseline/reset, event dedupe, weighted aggregate and default-off capture tests.
- Real disposable fixtures: PostgreSQL 17.12 with pg_stat_statements, Redis 8.0.2 with SLOWLOG, MongoDB 7.0.16 with test-only profiler, ClickHouse 26.8.78.4 query_log (native and HTTP). All five collector paths captured actual normalized patterns; synthetic key/value marker not present in analytics. Existing 8-DB STG/PRE/STG test still passes with the same client pools and PRE-only writes.
- Chromium: routing regression pass; real Redis analytics UI authenticated, start/baseline, capture 4 GET + 1 SET, sorting, secret redaction, stop, mobile overflow test all pass. Screenshot in docs/analytics.png uses synthetic data.
- Dockerfile builds one scratch runtime container from Go source. The daemonless `tools/build-image.py` also generated Linux AMD64 Docker-loadable image archive, validated by go-containerregistry crane 0.22.1 (all content digests), and manually verified exact tested binary, public CA bundle, entrypoint, non-root 65532:65532 and /data volume ownership. Docker daemon not available here; `docker load/run` on a host remains unverified. No credentials or test database included.

Raw evidence: `qa/analytics-race-result.txt`, `qa/real-analytics-v02-result.txt`, `qa/analytics-browser-result.txt`, `qa/route-browser-v02-result.txt`.
