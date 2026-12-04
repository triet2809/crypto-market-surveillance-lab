# Crypto Market Surveillance Lab

> 🇻🇳 Bản tiếng Việt: [README.vi.md](README.vi.md)

Real-time surveillance of Binance spot markets that flags **pump-and-dump** patterns on
small-cap pairs, plus an offline research track that selects and validates the detector
before it goes live. Public market data only — no API keys, no exchange account.

**Status:** 🚧 Phase 0 — infrastructure skeleton. See [docs/PLAN.md](docs/PLAN.md) for the roadmap.

## Architecture

```mermaid
flowchart LR
    subgraph sources["Public data sources"]
        WS["Binance WebSocket<br/>trade + kline_1m"]
        HIST["data.binance.vision<br/>historical archives"]
    end

    subgraph java["Java 21 · Spring Boot"]
        ING["ingestion-service"]
        REP["replay-service<br/>(speed ×N)"]
        PER["persister"]
        DET["detector-service<br/>sliding-window features<br/>+ detector"]
    end

    subgraph kafka["Kafka (KRaft) · key = symbol"]
        T1[["trades.raw"]]
        T2[["klines.1m"]]
        T3[["alerts"]]
    end

    DB[("PostgreSQL + TimescaleDB")]
    GRAF["Grafana"]

    subgraph py["research/ · Python"]
        NB["labels · baseline ·<br/>detector comparison ·<br/>time-split evaluation"]
    end

    WS --> ING
    HIST --> REP
    ING --> T1 & T2
    REP --> T1 & T2
    T1 & T2 --> PER --> DB
    T1 & T2 --> DET
    DET --> T3 --> PER
    DB --> GRAF
    HIST -.-> NB
    NB -. "chosen rule + thresholds" .-> DET
```

**Key properties**

- **Live and replay are indistinguishable downstream.** Both publish the same message
  schema to the same topics; everything after Kafka is shared code.
- **Kafka is the single source of truth.** The DB is filled by a consumer, never written
  directly by producers — so replayed history lands in the DB through the same path as live data.
- **No look-ahead.** The detector works in *event time* on closed candles and past trades only;
  replay speed must not change the alerts (verified by a determinism test).
- **Least privilege.** Services use a schema-owner role; Grafana uses a read-only role; all
  ports bind to `127.0.0.1`.

## Quick start

Prerequisites: Docker Desktop (Compose v2). Java 21 and Python 3.12 are only needed for
local development, not to run the stack.

```bash
docker compose up -d
```

| What | URL | Login (local defaults) |
|---|---|---|
| Grafana | http://localhost:3000 | `admin` / `admin_dev` |
| Kafka UI | http://localhost:8085 | — |
| TimescaleDB | `localhost:15432`, db `surveillance` | see `.env.example` |
| Kafka (from host) | `localhost:9094` | — |

To change passwords or ports, copy `.env.example` to `.env` (git-ignored) **before the first
start** — DB roles are created once, when the volume is empty. `docker compose down -v` wipes
all data and lets the init scripts run again.

## Repository layout

```
.
├── docker-compose.yml          # whole stack, one command
├── infra/
│   ├── kafka/                  # topic creation (explicit; auto-create is off)
│   ├── timescaledb/init/       # roles + schema, first start only
│   └── grafana/                # provisioned datasource + dashboards (as code)
├── services/                   # Java services, Maven multi-module (Phase 1+)
├── research/                   # Python notebooks + scripts (Phase 3)
└── docs/
    ├── PLAN.md                 # phased roadmap, acceptance criteria
    └── DECISIONS.md            # architecture decision log
```

## Results

_Filled in Phase 6. Negative results will be reported as such._

## Limitations

_Filled in Phase 6._

## License

[MIT](LICENSE)
