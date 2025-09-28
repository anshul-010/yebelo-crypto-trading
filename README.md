
# Crypto Trading Analytics (pump.fun) — Real‑Time Dashboard

A complete, local, real‑time analytics stack that ingests **pump.fun** trade data, computes **RSI(14)** per token, and presents an elegant **Next.js** dashboard with live updates.

> **Stack:** Docker + Redpanda (Kafka‑compatible) · Node.js (KafkaJS) · Express (SSE) · Next.js (TypeScript, Tailwind) · Recharts

---

## ✨ Features

- **Streaming ingestion** from `trades_data.csv` → Redpanda topic `trade-data`
- **RSI(14) microservice** (Wilder’s smoothing) → publishes to `rsi-data`
- **HTTP API** for tokens & history, plus **SSE** stream for live updates
- **Next.js dashboard** (TypeScript, Tailwind) with:
  - Token selector (auto‑populated)
  - **Price** line chart
  - **RSI** line chart with 30/70 bands
  - KPI cards for latest **Price** and **RSI**
  - Dark/Light theme toggle

---

## 🧭 Architecture

```
CSV (trades_data.csv)
        │
        ▼
[ Node Ingestor ]  ──►  Redpanda topic: **trade-data**
        │                                 │
        │                                 ▼
        └────────────────────────  [ RSI Service (KafkaJS + Express) ]
                                            │  computes RSI(14) per token
                                            ├─► Redpanda topic: **rsi-data**
                                            └─► HTTP API (/tokens, /history) + **SSE** (/events)
                                                                     │
                                                                     ▼
                                                        [ Next.js Dashboard (Recharts) ]
```

---

## 📁 Repository Layout (suggested)

```
.
├─ crypto-analytics/            # Phase 1: Docker + Redpanda (docker-compose.yml)
├─ backend/                     # Phase 2 & 3: Ingestor + RSI service (Node)
│  ├─ trades_data.csv
│  ├─ server.js                 # CSV → trade-data producer
│  ├─ rsi-service.js            # trade-data consumer → RSI → rsi-data + HTTP/SSE
│  ├─ .env                      # BROKERS, TOPIC, PORT, etc.
│  └─ package.json
└─ dashboard/                   # Phase 4: Next.js (TypeScript) app
   ├─ src/
   ├─ .env.local                # NEXT_PUBLIC_BACKEND_URL=http://localhost:4000
   └─ package.json
```

> Your folder names can differ; just keep the configs and commands consistent.

---

## ✅ Prerequisites

- **Docker Desktop** (or Docker Engine + Compose plugin)
- **Node.js 18+** and **npm**
- (Windows) Use **PowerShell** or **VS Code Terminal**

---

## 🚀 Quick Start

1. **Start infrastructure (Redpanda + Console)**
   ```powershell
   cd ./crypto-analytics
   docker compose up -d
   # Console UI: http://localhost:8080
   # External Kafka listener: localhost:19092
   ```

2. **Run the RSI backend (port 4000)**
   ```powershell
   cd ./backend
   npm i
   npm run rsi
   # -> HTTP up on http://localhost:4000
   ```

3. **Ingest the CSV (stream to trade-data)**
   ```powershell
   npm run server
   # -> ✅ Done. Sent N messages ...
   ```

4. **Start the Next.js dashboard (port 3000)**
   ```powershell
   cd ../dashboard
   npm i
   echo NEXT_PUBLIC_BACKEND_URL=http://localhost:4000 > .env.local
   npm run dev
   # Open http://localhost:3000
   ```

> If the dropdown is empty, re-run the ingestor and/or **change `GROUP_ID`** in the backend `.env` to force a replay.

---

## 🧩 Phase Details

### Phase 1 — Infrastructure (Docker + Redpanda)
- **`docker-compose.yml`** runs:
  - Redpanda broker with **dual listeners**:
    - INTERNAL: `redpanda:9092` (for other containers)
    - EXTERNAL: `localhost:19092` (for apps on your machine)
  - Redpanda Console (UI) on `http://localhost:8080`
  - Optional init job to create topics: **`trade-data`**, **`rsi-data`**

> Verify:
```powershell
docker compose ps
docker compose exec redpanda rpk topic list
Test-NetConnection localhost -Port 19092
```

### Phase 2 — Data Ingestion (Node + KafkaJS)
- Dependencies: `kafkajs`, `csv-parser`, `dotenv`, `nodemon`
- **`.env`** (ingestor):
  ```env
  BROKERS=localhost:19092
  TOPIC=trade-data
  CSV=./trades_data.csv
  SLEEP_MS=0
  ```
- **Run:**
  ```powershell
  npm run server
  ```
- Publishes each CSV row as JSON to `trade-data` (keyed by `token_address`).

### Phase 3 — RSI Service (Node + KafkaJS + Express)
- Consumes `trade-data`, computes **RSI(14)** per token using **Wilder’s smoothing**:
  - Bootstrap: first 14 deltas = simple average
  - Then: `avgGain = (prevAvgGain*(n-1)+gain)/n` (same for loss)
  - RSI = `100 - 100 / (1 + avgGain/avgLoss)`
- Produces to `rsi-data` and exposes endpoints:
  - `GET /health` → `{ status: "ok" }`
  - `GET /tokens` → `string[]`
  - `GET /history?token=...&limit=500` → `{ ts, price_in_sol, rsi_14 }[]`
  - `GET /events` (**SSE**) → `rsi_update` events
  - `GET /rsi/:token` → latest snapshot
- **`.env`** (backend/RSI):
  ```env
  BROKERS=localhost:19092
  TRADE_TOPIC=trade-data
  RSI_TOPIC=rsi-data
  GROUP_ID=rsi-service-1   # change to force replay
  RSI_WINDOW=14
  PORT=4000                # avoid Next.js 3000
  ```
- **Run:**
  ```powershell
  npm run rsi
  ```

> **Replay tip:** Kafka resumes from last committed offsets for the same `GROUP_ID`. To recompute from the beginning, change `GROUP_ID` (e.g., `rsi-service-2`) and re-run.

### Phase 4 — Frontend (Next.js + TypeScript + Tailwind + Recharts)
- Create the app:
  ```powershell
  npx create-next-app@latest dashboard --ts --eslint --tailwind --app --src-dir
  cd dashboard
  npm i recharts dayjs clsx
  echo NEXT_PUBLIC_BACKEND_URL=http://localhost:4000 > .env.local
  npm run dev
  ```
- UI Components (already included in this repo):
  - `TokenSelect`, `KpiCards`, `PriceChart`, `RsiChart`
  - Data libs: `src/lib/api.ts`, `src/lib/sse.ts`
- **Dashboard view**:
  - Token selector (first token auto‑selected)
  - KPI cards for Price & RSI
  - Price chart (line)
  - RSI chart with 30/70 reference lines
  - Live updates via `/events` (SSE)

---

## 🔌 Environment Files (samples)

**backend/.env (RSI service + ingestor combined if same folder):**
```env
# Kafka
BROKERS=localhost:19092

# Ingestor
TOPIC=trade-data
CSV=./trades_data.csv
SLEEP_MS=0

# RSI service
TRADE_TOPIC=trade-data
RSI_TOPIC=rsi-data
GROUP_ID=rsi-service-1
RSI_WINDOW=14
PORT=4000
```

**dashboard/.env.local:**
```env
NEXT_PUBLIC_BACKEND_URL=http://localhost:4000
```

---

## 🧪 Verification

- Redpanda Console: http://localhost:8080 → Topics → `trade-data`, `rsi-data` → **Messages** visible
- Backend:
  - http://localhost:4000/health
  - http://localhost:4000/tokens
  - http://localhost:4000/history?token=<tokenAddr>&limit=50
  - `curl -N http://localhost:4000/events` (see `rsi_update` streaming)
- Frontend: http://localhost:3000 → dropdown populated → charts updating

---

## 🛠️ Troubleshooting

- **Connection timeout / `redpanda:9092` shows up in logs**  
  Ensure dual listeners in Compose and use `BROKERS=localhost:19092` in apps.

- **Token dropdown empty**  
  Change `GROUP_ID` in backend `.env` to a **new value** and re-run the ingestor.

- **CORS error in browser**  
  Backend must send `Access-Control-Allow-Origin: http://localhost:3000` (added in Express middleware).

- **Port conflicts**  
  Backend on `4000`, Next on `3000`. Change envs if needed.

- **Start clean**  
  ```powershell
  docker compose down --remove-orphans
  docker compose up -d
  ```

---

## 📜 NPM Scripts (examples)

**backend/package.json**
```json
{
  "scripts": {
    "server": "nodemon server.js",       // CSV → trade-data
    "rsi": "nodemon rsi-service.js"      // trade-data → rsi-data + HTTP/SSE
  }
}
```

**dashboard/package.json**
```json
{
  "scripts": {
    "dev": "next dev",
    "build": "next build",
    "start": "next start -p 3000"
  }
}
```

---

## 🧰 Redpanda Compose (key snippet: dual listeners)

```yaml
services:
  redpanda:
    image: redpandadata/redpanda: latest
    command:
      - redpanda
      - start
      - --overprovisioned
      - --smp
      - "1"
      - --memory
      - 1G
      - --reserve-memory
      - 0M
      - --check=false
      - --node-id
      - "0"
      - --kafka-addr
      - INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:19092
      - --advertise-kafka-addr
      - INTERNAL://redpanda:9092,EXTERNAL://localhost:19092
    ports:
      - "9092:9092"     # internal
      - "19092:19092"   # external (use this in apps)
      - "9644:9644"     # admin api
```

---

## 📄 License

MIT — do whatever you want; attribution appreciated.

---

## 🙌 Credits

- Redpanda Data — Kafka‑compatible streaming
- KafkaJS — Node Kafka client
- Next.js + Tailwind CSS + Recharts
