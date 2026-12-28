# Query capture and analysis

The forwarding data plane remains a transparent TCP proxy, including TLS. Query capture is an **independent, opt-in, read-only collector** that polls statistics exposed by the selected upstream, not packet inspection. It may therefore include operations from clients that bypass the gateway. It does not change routing, DB configuration, permissions, profiling level or log thresholds. Default is off, and capture must be explicitly restarted after a gateway restart; captures are not automatically moved when an environment is switched.

## Use

1. Register an upstream with appropriate read-only monitoring credentials using its health user/password environment reference and TLS settings. Add the env variable at process/container startup. Prefer a dedicated least-privilege monitoring account; never put its password in the UI. The credential is used only to connect to the upstream. Do not enable capture unless you are authorized to read that upstream's query diagnostics.
2. Open **Query Analytics** and click **Start capture** on the specific upstream, choose 5–300 seconds (30 default). For MongoDB enter the database being profiled (distinct from the authentication source in the upstream settings).
3. First successful poll establishes a baseline. Execute representative operations. Subsequent polls append normalized samples. Status includes errors, last poll, source cap warning and sample count. Stop capture to cease polling; stored samples remain subject to retention.
4. Sort Top Query Patterns by **total execution time**, **observed executions** or **weighted average execution time**; filter by upstream/window. Recent Query Samples shows individual log entries for log-based engines and aggregate deltas for PostgreSQL. Recommendations are heuristic, not executed. Verify with native `EXPLAIN` tools on a safe test copy; do not blindly execute a query or `EXPLAIN ANALYZE` from a log on production.

## Per-engine source coverage

| Engine | Read-only source | Required preparation (by administrator separately) | Metric limits |
|---|---|---|---|
| PostgreSQL | [`pg_stat_statements`](https://www.postgresql.org/docs/current/pgstatstatements.html) and `pg_stat_statements_info` | Extension configured, role can read stats/query text for target database | Counter deltas of top-level queries; restarts/resets re-baseline; no individual timestamps or percentile claims. Read work = shared blocks read. Cap 5,000 distinct rows. |
| Redis | [`SLOWLOG GET`](https://redis.io/docs/latest/commands/slowlog-get/) | Slowlog configured and role may read it; client name support | Logs only commands above configured threshold; polling latest 512, so ring-buffer overwrite is possible. Native execution duration excludes network I/O. All command arguments/key names are redacted; no rows metric. |
| MongoDB | [`system.profile`](https://www.mongodb.com/docs/manual/reference/database-profiler/) | Profiler already enabled by policy in chosen database; role can read profile status and entries | Up to latest 512 sampled operations. Filter/sort/projection field names may remain, every value omitted, known plan type only. Scanned = docs examined. Identical projected events may collapse. |
| ClickHouse (native TCP and HTTP) | [`system.query_log`](https://clickhouse.com/docs/reference/system-tables/query_log) | Query log enabled and role has SELECT access; may require source first to receive/flush its own logs | Completed initial queries, latest 512 in a five-minute window, delayed flush/overwrite may cause incomplete results. Read work = rows read. Only use one capture per underlying ClickHouse server if native and HTTP entries address the same server; otherwise counts overlap. |

A capture error is displayed and retried on its next interval; the gateway never turns on missing instrumentation. Capture data is representative sampled activity, not an exact request accounting or audit trail. Counts from different engines or duplicate upstreams may not be directly comparable. PostgreSQL stats may hide query text from unauthorized roles, and log events older than initial baseline are not imported deliberately. Session and cursor timing is observed backend time only.

## Privacy and retention

- Capture OFF by default, authenticated admin-only API, locally stored SQLite rows. No input credentials, arguments, SQL string/numeric literals, comments, quoted identifiers, Redis key/value arguments, Mongo field values, client IPs or usernames are persisted. Unsupported SQL/utility statements show an operation plus `[redacted]`. Bare schema/field identifiers that match supported syntax may remain. Redaction is intentionally lossy, not a security boundary for arbitrary malicious SQL; restrict monitoring to authorized upstreams, treat query analytics as sensitive metadata and keep admin networking private. No raw-payload mode.
- Seven days / 50,000 samples globally, pruned at startup and each poll; expired rows are not returned in report windows. SQLite may retain old bytes in free pages or backups, so apply normal encryption, backup/retention and access controls for confidential systems. Use separate monitoring accounts and network allowlists.
- 16 simultaneous captures maximum, bounded source reads and 8-second poll deadline, first poll baseline, overlapping log entries deduplicated in memory. Use a longer interval/limited upstream count for production. Pollers run independently of forwarding; no request rewriting or DB query replay.

## Test fixtures

`DBGW_REAL_ANALYTICS=1` is an **opt-in test for disposable loopback databases only**. In addition to the existing `DBGW_REAL` integration addresses, provision PostgreSQL 17 with pg_stat_statements in shared_preload_libraries; Redis slowlog enabled; MongoDB standalone; ClickHouse query_log enabled. The test enables profiling and creates fixture data **only on the explicitly configured local tests**; never use a shared or production DB. Run:

```sh
go test -count=1 -run TestRealAnalytics -v ./internal/gateway
```

The native collectors and aggregate/deduplication behavior are tested independently of the data plane. All SQL/NoSQL hints are suggestions, not actual performance regressions or measured recommendations against your environment.
