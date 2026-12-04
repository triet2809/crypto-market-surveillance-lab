# services/

Java 21 · Spring Boot 4.2 · Maven multi-module (wrapper included — no Maven install needed).

| Module | Role | Phase |
|---|---|---|
| `common` | Shared message types (trade, kline, alert) and serialization | 1 |
| `ingestion-service` | Binance WebSocket → `trades.raw`, `klines.1m` | 1 |
| `persister` | All topics → TimescaleDB (idempotent) | 1 |
| `replay-service` | data.binance.vision → same topics, adjustable speed | 2 |
| `detector-service` | Sliding-window features + detector → `alerts` | 4 |

## Build & test

Requires `JAVA_HOME` pointing to a JDK 21. Run from this directory:

```bash
./mvnw verify                     # Linux/macOS/Git Bash
.\mvnw.cmd verify                 # Windows PowerShell
.\mvnw.cmd -pl common test        # one module only
```

The first run downloads Maven 3.10.2 (checksum-verified, see D-015) and dependencies into `~/.m2`.
