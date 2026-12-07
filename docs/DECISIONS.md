# Architecture Decision Log

Lightweight ADRs: context → decision → consequences. Newest at the bottom. A decision is
never edited after the fact; it is superseded by a new entry.

---

### D-001 · Monorepo with `services/`, `research/`, `infra/`
**Context:** Java services, Python research and infra config evolve together; message schemas
and detector config are shared between them.
**Decision:** One repository. Java services form a Maven multi-module build under `services/`
with a shared `common` module for message types.
**Consequences:** Atomic changes across producer/consumer/research; one place to clone for
reviewers. A single build gets slower as it grows — acceptable at this scale.

### D-002 · Kafka 4.1 in KRaft mode, single node
**Context:** Need a durable log that both live and replay write to, with replayable consumers.
ZooKeeper was removed in Kafka 4.
**Decision:** `apache/kafka:4.1.0`, one node acting as broker + controller, all replication
factors = 1. Two listeners: `kafka:9092` (containers) and `localhost:9094` (IDE on host).
**Consequences:** No fault tolerance — fine for a lab. Moving to 3 brokers would only change
compose and replication factors, not application code.

### D-003 · Explicit topic creation; auto-create disabled
**Context:** With auto-create on, a typo in a topic name silently creates a new topic and data
goes nowhere visible.
**Decision:** `kafka-init` creates `trades.raw`, `klines.1m`, `alerts` (3 partitions each,
key = symbol). Broker has `auto.create.topics.enable=false`.
**Consequences:** Per-symbol ordering is guaranteed (one symbol → one partition). Adding a
topic requires editing `infra/kafka/create-topics.sh`.

### D-004 · PostgreSQL 17 + TimescaleDB 2.19 for storage
**Context:** Time-series data (trades, candles, alerts) queried by time range, displayed in
Grafana, and joined with relational data (alerts ↔ candles).
**Decision:** TimescaleDB on Postgres 17 (`timescale/timescaledb:2.19.3-pg17`).
**Alternatives:** plain Postgres (no compression/retention policies, slower range scans at
volume); ClickHouse/InfluxDB (another query language, less familiar, weaker joins).
**Consequences:** Standard SQL + JDBC + Flyway; hypertables, compression and retention policies
for free; first-class Grafana support.

### D-005 · Least-privilege DB roles; ports bound to 127.0.0.1
**Context:** Project is security-themed; defaults like "every app connects as `postgres`" and
"DB exposed on 0.0.0.0" are exactly what we'd flag in a review.
**Decision:** Three roles — superuser (init/admin only), `surveillance_app` (owns schema
`market`, used by services), `grafana_ro` (SELECT only via default privileges, plus
`default_transaction_read_only=on` and a 30 s `statement_timeout`). Every published port binds
to `127.0.0.1`.
**Verification (Phase 0):** `grafana_ro` INSERT fails with "read-only transaction"; after
turning that flag off in its own session, INSERT still fails with "permission denied" —
two independent layers.
**Consequences:** Init script runs only on an empty volume; changing role passwords later
requires `ALTER ROLE` or `docker compose down -v`.

### D-006 · Dev defaults in compose, overrides in git-ignored `.env`
**Context:** "One command" startup conflicts with "no secrets in git".
**Decision:** Compose uses `${VAR:-dev_default}`; defaults are obviously non-production
(`*_dev`) and only reachable from localhost (D-005). Real values go in `.env` (ignored);
`.env.example` documents every variable.
**Consequences:** Clone-and-run works with zero setup. Anyone deploying beyond a laptop must
set `.env` — stated in README.

### D-007 · TimescaleDB host port 15432
**Context:** Port 5432 is taken by a locally installed PostgreSQL 17; 5433 by a WSL relay.
**Decision:** Map to `127.0.0.1:15432` by default, overridable via `TIMESCALE_HOST_PORT`.
Containers still use `timescaledb:5432`.

### D-008 · Kafka is the single source of truth; DB filled by a consumer (`persister`)
**Context:** Requirement: live and replay must share the entire downstream path. If
`ingestion-service` wrote to the DB directly, replayed data would bypass that path.
**Decision:** Producers (ingestion, replay, detector) write only to Kafka. A separate
`persister` service consumes all topics and writes to TimescaleDB with idempotent upserts.
**Consequences:** One extra service; in return the DB can be rebuilt from Kafka, and
replay/live data go through identical code. Write latency to DB increases slightly (batching).

### D-009 · No Redis until there's a measured need
**Context:** Redis was listed as optional for detector state.
**Decision:** Start with in-memory state rebuilt from Kafka on restart. Revisit with numbers
in Phase 4.
**Consequences:** Less infra; restart recovery time is a metric to watch.

### D-010 · Maven (with wrapper) and Java 21
**Context:** Maven and Gradle not installed; Maven is the most common build tool in the
target job market and in Spring docs.
**Decision:** Maven multi-module, `mvnw` committed, Spring Boot 3.x on Java 21. Services are
built inside Docker (multi-stage), so the host only needs Java for IDE work.
**Note:** On the author's machine `java` on PATH is 1.8 while `JAVA_HOME` points to JDK 21;
`mvnw` uses `JAVA_HOME`, so builds are unaffected.

### D-011 · Grafana provisioned as code
**Decision:** Datasource and dashboards are files under `infra/grafana/`, loaded read-only
(`allowUiUpdates: false`). Changes are made in JSON and committed.
**Consequences:** Reproducible dashboards; editing requires export → commit.

### D-012 · Documentation in English, with a Vietnamese README
**Decision:** Code, comments, docs in English (audience: recruiters/reviewers); `README.vi.md`
summarizes the project in Vietnamese. MIT licence; repository intended to be public.

### D-013 · Kafka UI included in the default stack
**Decision:** `kafbat/kafka-ui:v1.3.0` (maintained fork of provectus kafka-ui) on
`localhost:8085`, read-only (`DYNAMIC_CONFIG_ENABLED=false`).
**Consequences:** ~300 MB RAM for much easier debugging and learning (browse messages,
consumer lag).

### D-014 · Spring Boot 4.2 instead of 3.x (supersedes the version part of D-010)
**Context:** D-010 said "Spring Boot 3.x". When Phase 1 started (2026-12), the 3.5 line had
stopped receiving open-source patch releases (last: 3.5.16), while 4.2.0 was current.
**Decision:** Parent `spring-boot-starter-parent:4.2.0`, Java 21. Maven and Java choices of
D-010 are unchanged.
**Consequences:** Security fixes keep coming for the life of the project. Spring Boot 4 ships
Jackson 3: `databind` moved to package `tools.jackson.*` (annotations stay in
`com.fasterxml.jackson.annotation`) — most tutorials online still show Jackson 2 imports.

### D-015 · Maven Wrapper "only-script" with a pinned SHA-256
**Context:** `mvnw` downloads Maven on first use. The classic wrapper also needs a binary
`maven-wrapper.jar` in the repo — an unreviewable binary is a supply-chain smell.
**Decision:** Wrapper 3.3.4, `distributionType=only-script` (no jar), Maven 3.10.2, and
`distributionSha256Sum` in `.mvn/wrapper/maven-wrapper.properties`. The hash was computed
from the downloaded zip, after its SHA-512 matched the values published on Maven Central
and archive.apache.org.
**Consequences:** A tampered or corrupted Maven download makes `mvnw` fail instead of running.
Upgrading Maven = change the URL **and** the hash together.

### D-016 · JDK built-in WebSocket client + idle watchdog
**Context:** `ingestion-service` needs one long-lived WebSocket client connection. Options:
Spring's `StandardWebSocketClient` (needs a Jakarta WebSocket implementation such as Tomcat),
OkHttp/Netty (extra dependencies), or `java.net.http.WebSocket` (in the JDK since 11).
**Decision:** JDK client. It answers server Pings with Pongs automatically (verified: a
97 s run against Binance, which pings every ~20 s and drops clients that don't pong within
a minute, saw no disconnect). Reconnect logic is ours: exponential backoff with equal jitter
(1 s → 60 s), reset only after a connection actually delivers data, plus a watchdog that
reconnects if nothing (no frame, no ping) arrived for 60 s — a dead network often produces
no error at all, just silence.
**Consequences:** Zero extra dependencies; we must handle fragmented text messages and flow
control (`request(1)`) ourselves. All connection state changes run on one scheduler thread,
so concurrent failure signals (onError + onClose + watchdog) cause exactly one reconnect.
