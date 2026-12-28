# DB Gateway

A self-hosted, protocol-transparent database connection gateway for PostgreSQL, Redis, MongoDB and ClickHouse (native TCP and HTTP). One stable endpoint per service; switch individual groups between DEV/STG/PRE without changing application connection strings or restarting their processes. Native clients still authenticate directly to the destination.

![Dashboard (synthetic demo)](docs/dashboard.png)

## Query Analytics (opt-in)

![Query Analytics (synthetic fixture)](docs/analytics.png)

Capture database-native statistics to prioritize slow or frequent query patterns. See [Query capture](docs/query-analytics.md) for supported sources, required DB settings, retention and privacy limitations. See [module layout](docs/modules.md) to add another database adapter.

![Architecture](docs/architecture.svg)

## Quick start

### Binary

Build from source on your platform with Go 1.27.5 or newer:

```sh
git clone https://github.com/nguyen-vti/db-gateway.git
cd db-gateway
make build
export DB_GATEWAY_ADMIN_TOKEN=$(openssl rand -hex 32)
# Keep this value in your password manager; never commit it.
./bin/db-gateway -listen 127.0.0.1:8080 -db ./gateway.db
```

Open `http://127.0.0.1:8080`, enter the admin token. On a server without a local browser, use an SSH tunnel or trusted private reverse proxy with HTTPS. Optional `-tls-cert` and `-tls-key` serve HTTPS directly. Do not expose the admin API publicly. The binary refuses to start with a token shorter than 16 characters.

### Single Docker image

GitHub Actions builds and smoke-tests the single-container image on native Linux AMD64 and ARM64 runners, then publishes the **tested** images to [GitHub Container Registry](https://github.com/nguyen-vti/db-gateway/pkgs/container/db-gateway) after both succeed.

- Push to any branch: `ghcr.io/nguyen-vti/db-gateway:sha-<full-commit-sha>` (preview).
- Push to `main`: also publishes `latest`.
- Push a version tag such as `v0.2.0`: also publishes that exact version tag.
- Pull requests: test both architectures without publishing images or requesting package-write permission.

Pull the main image once it has been published (the registry selects your architecture automatically; sign in if package access requires it):

```sh
IMAGE=ghcr.io/nguyen-vti/db-gateway:latest
docker pull "$IMAGE"
```

Or build the self-contained image from this repository:

```sh
IMAGE=db-gateway:0.2.0
docker build -t "$IMAGE" .
```

Run the selected image:

```sh
export DB_GATEWAY_ADMIN_TOKEN=$(openssl rand -hex 32)
docker run -d --name db-gateway --restart unless-stopped \
  -e DB_GATEWAY_ADMIN_TOKEN -v db-gateway-data:/data \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:15432:15432 \
  -p 127.0.0.1:16379:16379 -p 127.0.0.1:27017:27017 \
  -p 127.0.0.1:19000:19000 -p 127.0.0.1:18123:18123 \
  "$IMAGE"
```

If you have the prebuilt Docker archive, use `docker load -i DB-Gateway-v0.2.0-linux-amd64-image.tar.gz` instead of `docker build` and set `IMAGE=db-gateway:0.2.0`. In the dashboard, listen addresses are container IP/ports (e.g. `0.0.0.0:15432`). The app, UI, SQLite and query collectors run in one container with a scratch runtime, CA bundle and non-root user. No external controller or DB is necessary for gateway metadata. Actual upstream DBs must remain separately reachable.

### Docker Compose

```sh
cp .env.example .env
# Put a strong random token and any health-probe password env vars in .env.
chmod 600 .env
docker compose up -d --build
```

Compose publishes the admin and example data-plane ports on host loopback. Use `0.0.0.0:<port>` as the route **container** listen address; use `127.0.0.1:<port>` for bare-metal loopback listeners. To expose additional routes, configure additional Compose port mappings in advance. A route switch never requires a Compose restart. External hosts must be reachable from the container; container localhost is not host localhost. The Compose file is provided but not executed in this environment (Docker unavailable). Configuration is persisted in the `db-gateway-data` volume.

## Encrypted upstream credentials

Optional for existing transparent routes. To store a probe/capture password, generate a stable AES-256 key outside the repository:

```sh
export DB_GATEWAY_SECRET_KEY="$(openssl rand -base64 32)"
```

Keep that key in your secret manager or restricted server environment. For Docker, pass `-e DB_GATEWAY_SECRET_KEY`; Compose reads it from the local `.env`. Never commit the key or share it alongside the SQLite backup. Use an HTTPS admin endpoint or a trusted loopback/SSH tunnel when entering passwords.

In Upstreams, enter the actual password in the write-only **Stored password** field, or specify `password_env` instead. State returns only `password_stored: true` for encrypted credentials. Saving with no password field preserves an existing credential; explicitly sending `"password": ""` removes it. The two credential sources are mutually exclusive. On startup, missing/wrong keys or corrupted ciphertext fail closed if secrets exist; existing env-only installations continue without a key. The encrypted value is transactionally stored with configuration and audit, with a fresh nonce and upstream identity as authenticated context. No automatic key rotation; preserve the original key for backup recovery. Do not downgrade a populated encrypted store to an older binary that does not understand encrypted credentials; back up the stopped database before upgrading. This feature does not translate service authentication or database names in transparent mode.

## Managed PostgreSQL (experimental)

Managed mode is off by default. Existing routes remain transparent. Enable only for isolated test databases: `DB_GATEWAY_EXPERIMENTAL_MANAGED=1` plus a persistent `DB_GATEWAY_SECRET_KEY`. Non-loopback **managed** listeners need a TLS certificate/key (`DB_GATEWAY_MANAGED_TLS_CERT`, `DB_GATEWAY_MANAGED_TLS_KEY`); mount them read-only in Docker. On loopback, the gateway returns N to SSLRequest if no certificate is set. A configured frontend certificate requires TLS for normal connections. Upstream TLS uses verified server names and OS roots when enabled. Do not use these experimental routes against real writable environments. Verify restricted upstream roles and the application-specific read-only pilot first.

Create independent upstream users with credentials stored or referenced through `password_env`. The route has one stable gateway user/password, logically mapped database names and independent targets. Example using synthetic names:

```json
{
  "id": "orders", "name": "Orders", "kind": "postgresql", "group": "pilot",
  "listen": "127.0.0.1:15432", "active": "stg", "mode": "managed",
  "targets": {"stg": "orders-stg", "pre": "orders-pre"},
  "managed": {
    "gateway_user": "app_service",
    "mappings": {
      "stg": {"logical_prefix": "app_prod_", "physical_prefix": "app_stg_", "overrides": {"app_prod_special": "legacy_stg"}},
      "pre": {"logical_prefix": "app_prod_", "physical_prefix": "app_pre_"}
    }
  },
  "managed_password": "<generate a unique password at least 12 bytes>"
}
```

Use the New route dialog or PUT /api/routes. Exact overrides take precedence; an empty override denies the logical DB, and unmatched names are rejected. Prefixes are anchored and need a nonempty suffix. The gateway-facing SCRAM-SHA-256 verifier is encrypted; the service password is never returned or persisted as plaintext. Client startup accepts protocol 3.0, explicit username and database, UTF8, application_name; other startup options are rejected rather than silently dropped. The backend uses the independently configured upstream credentials. Queries, schema, table names, transaction state and SQL payload are not rewritten. PostgreSQL v3.0 CancelRequest uses route-local random keys scoped to the client's peer IP; gateway handles TLS negotiation and sends the cancellation to the original server, not the active new destination. A bounded reserve of eight startup slots allows cancellations even when the normal connection limit is full; ordinary connections in the reserve are rejected. The stable DSN is reused by reconnecting clients. Safe switch tracks Query/Sync and ReadyForQuery state, including pipelined/extended work and open or failed transactions. Idle connections close; in-flight queries and transactions drain on the original environment. Unknown outcomes of interrupted operations prevent a non-forced switch.

Disposable verification: `qa/managed-pg.mjs` runs Node pg 8.7.3 and 8.11.5 against an explicitly disposable password-authenticated PostgreSQL fixture. Hosted CI provisions fresh PG per plain/TLS test and gates GHCR publication. For local reproduction, install pinned drivers with `npm ci --prefix qa/managed-pg`, build the gateway and set `DBGW_PG_NODE_MODULES` to that directory, `DBGW_BINARY` to the binary, `DBGW_MANAGED_PG_REAL=1`, `DBGW_MANAGED_PG_ADDR` to a new loopback PostgreSQL instance with fixture superuser `fixture`, and `DBGW_MANAGED_PG_ADMIN_PASSWORD` to its disposable password. Never point the fixture script at an existing DB because it creates synthetic roles, databases and tables.

## Managed MongoDB (experimental)

The same managed route fields support `kind: mongodb`. Use a direct endpoint and one stable logical DB and route account (e.g. `mongodb://app_service:<gateway-password>@127.0.0.1:27017/app_prod_users?directConnection=true&authSource=admin`). The upstream's separate user, password and authentication DB are configured on each upstream. Explicit SCRAM-SHA-256 on both sides; speculative auth is not negotiated. The synthetic direct topology advertises the MongoDB 4.2 wire baseline (8); backend must be a direct writable primary or standalone at least 4.2. Transactions need a replica set. Real verification uses MongoDB 7. The gateway does not reveal replica hosts or negotiate compression; no sharding/load balancing, exhaust/checksum, legacy data operations, unacknowledged OP_MSG, cross-DB administration, view creation, or arbitrary cross-DB aggregation. Supported commands are deliberately bounded during the experimental phase. Use front TLS for non-loopback listeners (Mongo uses direct TLS rather than PostgreSQL SSLRequest); upstream TLS verification is supported, real upstream TLS not yet verified.

Per-command OP_MSG `$db` is mapped inside the gateway; unmapped names fail closed. MongoDB selects a DB per command: if the client authenticates against admin, an unmapped application DB is rejected on the first operation rather than during hello; unmapped non-admin authentication DB is rejected during SCRAM. Ordinary BSON and document sequences retain their encoded types/values, transaction/session fields, and collection names. The gateway maps the control cursor namespace back for getMore and filters/reverses listDatabases to mapped logical names, recalculating sizes; listDatabases filters are not supported. Exact overrides take precedence for inverse listing and duplicate physical overrides are rejected. Administrative authentication, hello, ping and transaction/session control have an explicit path; other admin commands are rejected. User document fields are not rewritten. Every authenticated frontend owns a backend socket; no server topology discovery, transaction replay or cursor migration.

**Experimental until a project-specific read-only pilot is verified.** Managed MongoDB draining tracks in-flight commands, live cursor IDs/namespaces and transactions across pooled sockets. During drain, existing transactions and getMore/killCursors may continue on the original backend; ordinary new commands are rejected. Monitoring and idle sockets close after outstanding work clears. Unknown outcomes or abandoned cursor/transaction identities conservatively block a safe switch; do not force unless the operator has reconciled outstanding work. A client may need to retry a failed read after reconnecting. The gateway never retries writes.

Verification: `npm ci --prefix qa/managed-mongo`, build the binary, use `qa/managed-mongo.mjs` only on a *fresh disposable* keyfile-authenticated replica set initialized as fixtureRS, or use the CI fixture workflow; the script explicitly requires `DBGW_MANAGED_MONGO_REAL=1` and creates accounts, databases/collections, replica configuration and test transactions. Driver versions are pinned 4.1.4, 5.9.2, and 6.21.0. Hosted CI tests plain and certificate-verified TLS front.

## Managed write policy (STG is read-only by default)

Existing transparent routes are unaffected. For managed routes, `stg` and `staging` (case-insensitive) default to read only. Other environments default to read-write; explicitly restrict them if required. The route table shows the active environment's policy, and **Write policy** opens the per-environment setting. To enable writes, type exactly `ENABLE WRITE <route-id> <environment>`. The separate authenticated endpoint is:

```json
POST /api/routes/orders/write-policy
{"environment":"stg","allow_write":true,"confirmation":"ENABLE WRITE orders stg"}
```

For read-only access send `allow_write: false` without confirmation. The policy and audit entry are persisted atomically; generic route edits cannot inject an override. Explicit restrictions survive target identity changes, while a write-enable override is not carried across a changed target/mapping/gateway identity. At this stage active policy changes require all existing/pending connections to close; inactive environment settings can be changed independently. Do not treat a UI badge as proof of backend permission.

- MongoDB gateway rejects everything except the explicit read and cursor/session/transaction-cleanup allowlist, including inserts, updates/deletes, DDL, findAndModify and nested `$out`/`$merge`/server-side JavaScript. BSON sequences cannot bypass the command check. Commit in read-only mode requires a transaction admitted successfully under the same current policy, not an unknown transaction left by a previously writable socket. Abort can clean up unknown transactions. Auth/backend role permissions still apply.
- PostgreSQL sets `default_transaction_read_only=on` at backend connection startup. It is an **accident guard, not a security boundary**: SQL clients can turn it off or request a read-write transaction. For an actual STG deployment, configure a separate least-privilege PostgreSQL account with only CONNECT/USAGE/SELECT as required and verify its grants. Never rely on this setting alone. The fixture test intentionally disables the session default and verifies that a real restricted role still cannot write.
- Managed mode remains experimental/test-only until transaction/idle-aware switching is validated. The local fixture CI tests default read-only denials, explicit audited enable/disable, actual restricted upstream accounts, and unchanged data. No writes to a real STG are needed to prove the live account's grants.

## First switch

1. In **Upstreams**, add `orders-stg` and `orders-pre`. Select PostgreSQL; enter host:port, environment `stg`/`pre`, probe user/database and an optional secret environment-variable name. Test both connections. `protocol` is recommended; `tcp` only proves connectivity.
2. In **Routes**, create `orders`, group `mesx`, listen `127.0.0.1:15432` (container `0.0.0.0:15432`), set `stg` active and map both targets. Connect app to `postgresql://app_user:password@gateway:15432/orders` once. Configure that user's equivalent credentials, access and certificate trust on both actual upstreams.
3. Add `cache`, `documents`, `analytics` in the same group with matching active environment and different listen ports. The UI only offers target environments available on every route.
4. Choose **Switch environment** on the group. Safe mode waits for transparent sockets to close. Managed idle sockets close automatically; open transactions, cursors and pending wire operations remain on the old backend until complete. If outstanding work does not drain, timeout keeps the old bindings. To force catch-up, explicitly enable force disconnect; app pools need to reconnect. Do not blindly retry writes after a broken connection. A read may be retried according to client policy.
5. Verify the new route group, connections and audit record. Switching back changes routing only, not data already written elsewhere.

### Ports and protocols

| Client | Example gateway port | Mode |
|---|---:|---|
| PostgreSQL | 15432 | Transparent PG wire protocol |
| Redis | 16379 | Standalone RESP |
| MongoDB | 27017 | Standalone/direct connection (`directConnection=true` for test replica member only) |
| ClickHouse native | 19000 | Native TCP |
| ClickHouse HTTP | 18123 | HTTP-over-TCP; HTTP keep-alive socket remains pinned |

The gateway has no SQL parser and cannot make Redis Cluster/Sentinel redirections, MongoDB replica-set discovery, or cross-environment session state transparent. Do not connect clustered clients expecting this version to hide all upstream node addresses. A PostgreSQL-specific PgBouncer adapter, advanced cluster-aware and TLS termination/credential translation are follow-ups, not included. For transparent TLS, server names/certificates must work for the client endpoint; probe TLS separately verifies the upstream address using system roots. No insecure TLS bypass; DNS names with correct certificates are recommended.

## Switching correctness

- One controller writes the SQLite file; an OS file lock prevents a second process from using the same config. Back up the stopped instance's file. No HA or multi-node control plane yet.
- Preflight all targets (protocol authentication/PING when enabled). Under one shared admission barrier, stop normal new upstream assignments for the group; managed MongoDB may admit old-backend sockets solely for known outstanding cursor/transaction continuation (new workload commands are blocked). Wait for existing old sessions and tracked work or force-close them. Pending new sockets wait for up to 30 seconds, then disconnect if not resumed. Recheck all destinations immediately before commit. All route bindings and the success audit are persisted in one SQLite transaction; only then resume traffic. No routing change on failed preflight, drain, or persistence. Force may already have disconnected clients if a later check fails.
- Existing connections are pinned. A transparent TCP proxy **cannot** know whether a query, transaction, cursor, Redis Pub/Sub subscription, or session is active; transparent safe mode waits at socket boundaries. Managed PostgreSQL and MongoDB track protocol-defined activity, but session state (temporary tables, prepared statements, LISTEN subscriptions, cursors, transactions) cannot migrate. PostgreSQL prepared transactions (2PC), server-side background work, ambiguous disconnect outcomes and MongoDB abandoned cursor/transaction cleanup require application/operator reconciliation. Tracking is runtime-only, not a durable recovery ledger; a restart or force is not proof of a safe outcome. An unknown operation blocks safe switch until explicit operator force. Force can interrupt in-flight work. A server can still finish a write it received before a disconnect. No cross-DB transaction, automatic replay, replication or guarantee of zero failed requests. App caches, schema migrations, queues and transaction consistency remain the application's responsibility.
- Every route has a configurable concurrent socket cap (default 1,024, includes queued admission sockets). Metrics count accepted/rejected, pending, active, dial errors and bytes delivered when sessions end. Client authentication/authorization/rate limits at the database remain essential. Do not accept untrusted network traffic on data-plane ports.
- Upstream destination identity is immutable while referenced. Create a new target to edit a destination; use group switch, not an in-place active binding update. Delete rejects referenced upstreams and active routes. The UI stores the admin token in tab session storage, never in a database or hard-coded script. Probe passwords may come from process env or AES-GCM encrypted SQLite storage and are never returned by API. All audit events are one administrator identity in this version; no RBAC/multi-user identity.

## API

Authenticate every API/metrics call with `Authorization: Bearer <token>`.

| Method | Endpoint |
|---|---|
| GET | `/api/state` (routes, upstreams, recent audit) |
| PUT | `/api/upstreams` |
| POST | `/api/upstreams/{id}/probe` |
| DELETE | `/api/upstreams/{id}` |
| PUT | `/api/routes` |
| DELETE | `/api/routes/{id}` |
| POST | `/api/switch` |
| GET | `/api/analytics?upstream=&hours=24&sort=total&limit=100` |
| POST | `/api/capture/{id}/start` (`database`, `interval_seconds`) |
| POST | `/api/capture/{id}/stop` |
| GET | `/metrics` (Prometheus text) |
| GET | `/healthz` (process health, no secrets) |

Example upstream body:

```json
{"id":"orders-stg","name":"Orders staging","kind":"postgresql","environment":"stg","address":"postgres-stg.internal:5432","probe":"protocol","user":"healthcheck","database":"orders","password_env":"POSTGRES_STG_PASSWORD","tls":true}
```
Example route:

```json
{"id":"orders","name":"Orders","group":"mesx","kind":"postgresql","listen":"127.0.0.1:15432","active":"stg","max_connections":1024,"targets":{"stg":"orders-stg","pre":"orders-pre"}}
```
Switch body (safe by default):

```json
{"group":"mesx","environment":"pre","timeout_ms":15000,"force":false}
```

## Validation

For the optional stored-credential integration test, start fresh password-protected PostgreSQL and MongoDB instances on loopback with username `fixture` (PG database `postgres`, Mongo auth database `admin`, same synthetic password in both). Set `DBGW_REAL_SECRET=1`, `DBGW_FIXTURE_PASSWORD`, `DBGW_SECRET_PG`, and `DBGW_SECRET_MONGO` (the latter two are host:port), then run `go test -run TestRealStoredCredentials -count=1 -v ./internal/gateway`. The test verifies incorrect credentials fail, the correct encrypted credential works, and both still authenticate after reopening the SQLite database. Never set the fixture variables to a project DB.

Run the credential dashboard smoke with `make build; cd qa; npm install; DBGW_BINARY=../bin/db-gateway node credentials-browser.mjs`.


```sh
make test
make race
make vet
```

The real integration test is opt-in and **destructive to its own named fixture tables/keys**: never point it at a real project/shared/test database. Make two disposable local databases per protocol, PostgreSQL role `test` with database `postgres`, Redis password provided through `DBGW_REDIS_PASSWORD`, unauthenticated disposable MongoDB, ClickHouse default database/user. Set `DBGW_REAL=1` and address pairs `DBGW_PG_STG`, `DBGW_PG_PRE`, `DBGW_REDIS_STG`, `DBGW_REDIS_PRE`, `DBGW_MONGO_STG`, `DBGW_MONGO_PRE`, `DBGW_CH_STG`, `DBGW_CH_PRE`, `DBGW_CH_HTTP_STG`, `DBGW_CH_HTTP_PRE`. Run `go test -run TestRealDatabases -count=1 -v ./internal/gateway`. Unconfigured pairs are explicitly skipped. The test uses actual persistent clients and verifies write isolation, using read-only retries during reconnect (never gateway-side replay). See `qa/real-integration-result.txt` for the recorded local run.

Headless Chromium UI smoke test (Linux): `make build; cd qa; npm install; DBGW_BINARY=../bin/db-gateway npm test`. The test spins up isolated TCP echo fixtures, creates a route through UI, switches it and audits the real socket result. No project database or credentials are used. Dashboard is an embedded, dependency-free browser UI rather than a separate React app to keep the deliverable single-binary and offline-friendly. No npm needed to run the gateway itself.

## Libraries

Go standard `net`, `io`, `net/http`, `embed`; `modernc.org/sqlite`; `gofrs/flock`; official/current Go DB client libraries pinned in go.mod/go.sum. No query rewriting or upstream credential impersonation.

## License

MIT. See [LICENSE](LICENSE).
