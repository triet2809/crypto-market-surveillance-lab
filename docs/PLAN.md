# Project Plan

Each phase ends with a **stop point**: the stack must run, the acceptance criteria must be
checked by hand, and the learnings written down before the next phase starts.

Legend: ✅ done · 🚧 in progress · ⏳ not started

| Phase | Scope | Status |
|---|---|---|
| 0 | Repo, infra (Kafka, TimescaleDB, Grafana), docs skeleton | ✅ |
| 1 | `ingestion-service` + `persister`: live data → Kafka → DB → Grafana | 🚧 |
| 2 | `replay-service`: historical data → same topics, adjustable speed | ⏳ |
| 3 | Research: data, labels, baseline, detector comparison, evaluation | ⏳ |
| 4 | `detector-service` with the winning detector; alerts on dashboard; replay demo | ⏳ |
| 5 | (optional) Technical-indicator hypothesis test on BTC, walk-forward, net of costs | ⏳ |
| 6 | Final README (results, limitations, reproduction), demo video script | ⏳ |

---

## Cross-cutting rules

1. **No look-ahead.** A feature or decision at event time `t` may use only data with
   timestamp `≤ t` that would have been *available* at `t` (e.g. a 1m candle is usable only
   after it closes). Applies to Java and Python alike.
2. **Event time, not wall-clock time.** Windows are driven by exchange timestamps. Replaying at
   1× or 500× must produce identical alerts.
3. **One schema, two producers.** Live and replay emit byte-compatible messages (shared
   `common` Maven module); messages carry `source` (`live` / `replay`) and, for replay, a `runId`.
4. **Secrets never committed.** Defaults in compose are dev-only; real values in `.env`.
5. **Tests for every feature computation** (z-score, returns, imbalance, counts), including
   edge cases: empty window, single element, zero variance, out-of-order event.
6. **Honest reporting.** Negative or null results are written up, with the reason.
7. Every non-obvious design choice gets an entry in [DECISIONS.md](DECISIONS.md).

## Message contracts (draft — finalized in Phase 1)

Kafka key = `symbol` for all topics. Values are JSON (human-readable while learning; a switch
to Avro/Protobuf is a possible later ADR).

```jsonc
// trades.raw
{ "source": "live", "runId": null, "symbol": "PEPEUSDT", "tradeId": 123456789,
  "price": "0.00001234", "qty": "1500000", "tradeTime": 1733300000123,
  "takerSide": "BUY",          // derived from Binance `m` (buyer is maker => taker SELL)
  "ingestTime": 1733300000150 }

// klines.1m  (only CLOSED candles are published)
{ "source": "live", "runId": null, "symbol": "PEPEUSDT", "openTime": 1733299980000,
  "closeTime": 1733300039999, "open": "...", "high": "...", "low": "...", "close": "...",
  "volume": "...", "quoteVolume": "...", "trades": 412, "takerBuyBase": "...",
  "takerBuyQuote": "..." }

// alerts
{ "source": "live", "symbol": "PEPEUSDT", "eventTime": 1733300039999,
  "detector": "volz-imbalance-v1", "score": 4.7,
  "features": { "volZ": 6.2, "ret5m": 0.083, "imbalance": 0.71, "tradeCount": 812 } }
```

Prices/quantities stay strings in JSON → `BigDecimal` in Java → `numeric` in Postgres:
no floating-point rounding on money values.

---

## Phase 1 — Live ingestion → Kafka → DB → Grafana

**Goal:** see live trades and 1m candles for the watchlist on a Grafana dashboard.

**Deliverables**
- `services/` Maven multi-module with wrapper (`mvnw`): `common`, `ingestion-service`, `persister`.
- `ingestion-service`
  - Connects to the market-data-only endpoint `wss://data-stream.binance.vision/stream?streams=...`
    with combined streams `<symbol>@trade` and `<symbol>@kline_1m`.
  - Watchlist from config (`application.yml` / env): ~10–15 small-cap USDT pairs + `BTCUSDT`,
    `ETHUSDT` as market reference. Initial list chosen from the public 24h ticker
    (`/api/v3/ticker/24hr`) by quote-volume band; the selection script and date are recorded.
  - Publishes only closed klines (`k.x == true`).
  - Reconnect with exponential backoff + jitter; Binance drops connections after 24h and
    expects pong replies to pings.
  - Producer: `acks=all`, idempotence on, key = symbol.
  - Metrics via Spring Actuator: messages/s per stream, reconnect count, last event lag.
- `persister`
  - Consumes `trades.raw`, `klines.1m`, `alerts` → TimescaleDB hypertables in schema `market`.
  - Flyway migrations: `trades` (hypertable on `trade_time`, compression after 1 day,
    retention policy), `klines_1m` (hypertable on `open_time`), `alerts`.
  - Idempotent writes: `ON CONFLICT DO NOTHING` on natural keys (`source, symbol, trade_id`) /
    (`source, symbol, open_time`) → at-least-once Kafka delivery becomes effectively-once in the DB.
  - Batch inserts; manual offset commit after the DB transaction commits.
- Grafana dashboard "Market Live": candlestick per symbol, volume, trades/min, ingest lag.
- Both services added to `docker-compose.yml` (multi-stage Dockerfile, non-root user).

**Acceptance criteria**
- [ ] `docker compose up -d` from a clean clone → data visible in Grafana within 2 minutes.
- [ ] Kill the network for 30 s → service reconnects by itself; gap is visible but no crash.
- [ ] Restart `persister` → no duplicate rows (checked with a `GROUP BY ... HAVING count(*) > 1` query).
- [ ] Unit tests for Binance message parsing (incl. the `m` → takerSide mapping).

**Concepts to learn:** WebSocket lifecycle, Kafka producer guarantees, consumer groups &
offsets, at-least-once + idempotent sink, hypertables & compression, Flyway.

**Risks:** Binance WebSocket limits (5 incoming msgs/s per connection, 1024 streams per
connection); BTCUSDT trade volume is far higher than small-caps (consider `@aggTrade` or
not persisting BTC trades — decide with real numbers).
**Measured 2026-12-05 (session 2, ~100 s sample):** BTCUSDT 68–157 trades/s, ETHUSDT
31–78 trades/s → BTC alone ≈ 6–13 M trades/day.

---

## Phase 2 — Replay service

**Goal:** re-emit a historical time range into the same topics at an adjustable speed.

**Deliverables**
- `replay-service`: downloads daily archives from `data.binance.vision`
  (`spot/daily/trades/<SYM>/` and `spot/daily/klines/<SYM>/1m/`), **verifies the `.CHECKSUM`
  (SHA-256)** before use, caches locally, streams rows in timestamp order.
- Speed control: `speed=1` real time, `speed=60` one hour per minute, `speed=max`.
  Pacing is computed from event-time gaps, not by sleeping a fixed amount per message.
- Merges trades and klines of several symbols into one time-ordered stream (k-way merge).
- Triggered via REST (`POST /replays {symbols, from, to, speed}`) and/or CLI args; each run has a `runId`.
- Timestamp normalization: spot archives switched from milliseconds to **microseconds** from
  2025-01-01 → detect and normalize to ms in one place.

**Acceptance criteria**
- [ ] Replaying one day for one symbol at `max` yields exactly as many trades in the DB as rows
      in the archive (for that `runId`).
- [ ] Same day replayed at 60× and at max → identical rows.
- [ ] Corrupted archive (bad checksum) is rejected with a clear error.

**Open design question (resolved in Phase 2 ADR):** live and replay share topics; the detector
must not mix them. Plan: detector state keyed by `(source, runId, symbol)`; the demo is run with
live ingestion stopped to keep dashboards clean.

---

## Phase 3 — Research (Python)

**Goal:** pick the detector and thresholds with evidence, using a protocol that would survive
a skeptical reviewer.

**3.1 Data**
- Script to download trades + 1m klines from `data.binance.vision` for labeled symbols/dates
  (same checksum verification), stored as Parquet under `research/data/` (git-ignored).
- Coverage check: which labeled events actually have data (many 2017–2019 pairs were delisted).

**3.2 Labels**
- Primary candidate: dataset of La Morgia et al. (2020), *"Pump and Dumps in the Bitcoin Era:
  Real Time Detection of Cryptocurrency Market Manipulations"* (ICCCN 2020), and the extended
  version (La Morgia et al., ACM TOIT 2023) — Telegram-announced pumps with symbol, exchange,
  date/time. To verify: licence, exact repo, how many events are on Binance and still have data
  on `data.binance.vision`. Note these are mostly **/BTC pairs, 2017–2021** — older and in a
  different quote currency than the live watchlist (USDT). This domain shift is a limitation to report.
- Fallbacks if coverage is too thin:
  1. Other public academic datasets (e.g. Xu & Livshits, USENIX Security 2019) — check availability.
  2. Collect announcements from public Telegram pump channels' archives (time-stamped, public).
  3. Last resort: rule-based "extreme event" labels (e.g. +X% in ≤ N min followed by ≥ Y%
     reversal). **Caution:** these labels are defined from price/volume, so they are only usable
     to evaluate detectors built on *different* signals — otherwise the evaluation is circular.
     This will be stated explicitly if used.
- Negative samples: same symbols on non-pump days, plus non-labeled symbols. Unlabeled ≠ clean:
  some "false positives" may be unreported pumps → reported precision is a lower bound.

**3.3 Detectors compared**
1. **Baseline:** 1m volume z-score vs trailing window > k (one feature, one threshold).
2. Multi-feature rules: volume z-score + 5m return + taker-buy imbalance + trade count.
3. Trade-level "rush order" features (aggressive taker buys clustered in milliseconds, as in
   La Morgia et al.) — only if trade data coverage allows.
4. A simple ML model (logistic regression / gradient boosting) on the same features,
   compared fairly against the rules.

**3.4 Evaluation protocol**
- **Chronological split**: train (fit thresholds) → validation (select) → test (report once).
  No random shuffling. Hyperparameters chosen on validation only; test touched once.
- **Event-level metrics:** an event is detected if ≥ 1 alert falls in
  `[T_announce − 60 min, T_announce + 5 min]` (window fixed before looking at test data).
  Precision = alerts matching an event / all alerts (deduplicated per symbol per hour).
  Recall = detected events / all events.
- **Earliness:** `T_announce − T_first_alert` (positive = before the announcement; also reported
  relative to the price peak).
- Alerts per day per symbol (operational noise), PR curve over thresholds.
- Feature code shared or cross-checked with Java: a golden-file test (same input → same feature
  values in Python and Java, within tolerance).

**Deliverables:** notebooks + `research/src/` modules, a `RESULTS.md` with tables/plots, and
a `detector-config.json` (chosen rule + thresholds) consumed by Phase 4.

---

## Phase 4 — Detector service + demo

**Deliverables**
- `detector-service`: consumes `trades.raw` + `klines.1m`, maintains per-`(source, runId, symbol)`
  sliding windows in event time, computes features, applies the rule from
  `detector-config.json`, emits to `alerts` (persisted by `persister`).
- Unit tests for every feature (rule 5 above) + golden-file test against Python output.
- Determinism test: replay a fixed day at two speeds → identical alerts.
- Out-of-order / late events: bounded tolerance (e.g. 2 s watermark), late events counted in a metric.
- State: in memory, rebuilt by re-reading the trailing window from Kafka on restart. Redis is
  added only if that proves too slow (would be its own ADR).
- Grafana "Surveillance" dashboard: alerts as annotations on the price chart, alert table, per-detector counts.

**Demo:** stop live ingestion → replay a known labeled pump at 60× → alert appears on the
dashboard before the announcement time (or honestly show it doesn't).

---

## Phase 5 (optional) — Do technical indicators predict BTC direction after costs?

- Hypothesis H0: strategies based on EMA crossovers, RSI thresholds, candlestick patterns and H4
  trend filters have **no** positive expected return net of costs on BTCUSDT.
- Closed candles only; signals at bar close executed at the next bar's open.
- Walk-forward: optimize parameters on a rolling train window, evaluate on the following
  out-of-sample window, roll forward; report only concatenated out-of-sample results.
- Costs: taker fee, slippage model, funding (if perpetuals). Benchmarks: buy-and-hold and
  random-entry strategies with the same trade frequency (distribution via simulation).
- Correction for multiple testing (many parameter combos) — e.g. compare against the best of
  N random strategies, or White's Reality Check / deflated Sharpe if time allows.

## Phase 6 — Wrap-up

- README: results tables, screenshots, limitations, exact reproduction commands, data dates.
- Demo video script (3–5 min): problem → architecture → live → replay of a known pump → research results → limitations.
- Optional CI: GitHub Actions running `mvn verify`, `pytest`, and `gitleaks` secret scan.

## Resource budget (laptop: 16 GB RAM, Docker VM ~7.6 GB)

| Component | Approx. memory |
|---|---|
| Kafka (heap 512 MB) | ~0.8 GB |
| TimescaleDB (tuned to 1 GB) | ~1 GB |
| Grafana + Kafka UI | ~0.5 GB |
| 4 Java services (~300 MB each, `-XX:MaxRAMPercentage`) | ~1.2 GB |
| **Total** | **~3.5 GB** |
