# services/

Java 21 · Spring Boot · Maven multi-module. Created in Phase 1.

| Module | Role | Phase |
|---|---|---|
| `common` | Shared message types (trade, kline, alert) and serialization | 1 |
| `ingestion-service` | Binance WebSocket → `trades.raw`, `klines.1m` | 1 |
| `persister` | All topics → TimescaleDB (idempotent) | 1 |
| `replay-service` | data.binance.vision → same topics, adjustable speed | 2 |
| `detector-service` | Sliding-window features + detector → `alerts` | 4 |
