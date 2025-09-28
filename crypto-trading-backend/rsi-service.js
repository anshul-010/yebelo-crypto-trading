require("dotenv").config();
const express = require("express");
const { Kafka, logLevel } = require("kafkajs");

const brokers = (process.env.BROKERS || "localhost:19092").split(",");
const tradeTopic = process.env.TRADE_TOPIC || "trade-data";
const rsiTopic = process.env.RSI_TOPIC || "rsi-data";
const groupId = process.env.GROUP_ID || "rsi-service-1";
const WINDOW = Number(process.env.RSI_WINDOW || 14);
const PORT = Number(process.env.PORT || 3000);

const kafka = new Kafka({
  clientId: "rsi-service",
  brokers,
  logLevel: logLevel.NOTHING,
});
const consumer = kafka.consumer({ groupId });
const producer = kafka.producer();

const tokens = new Map(); // token_address -> state

// ---- In-memory history per token for the dashboard ----
const MAX_POINTS = 1000; // keep last N points per token
const history = new Map(); // token -> array of { ts, price_in_sol, rsi_14 }

function pushHistory(token, point) {
  if (!history.has(token)) history.set(token, []);
  const arr = history.get(token);
  arr.push(point);
  if (arr.length > MAX_POINTS) arr.splice(0, arr.length - MAX_POINTS);
}

// ---- Server-Sent Events (SSE) connections ----
const sseClients = new Set();

function broadcastUpdate(evt) {
  const data = `event: rsi_update\ndata: ${JSON.stringify(evt)}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(data);
    } catch {
      /* ignore broken pipe */
    }
  }
}

function upsertTokenState(token) {
  if (!tokens.has(token)) {
    tokens.set(token, {
      ready: false, // becomes true after we have WINDOW diffs
      count: 0, // number of diffs collected (<= WINDOW)
      sumGain: 0,
      sumLoss: 0,
      avgGain: 0,
      avgLoss: 0,
      lastClose: undefined,
      lastPrice: undefined,
      lastBlockTime: undefined,
      rsi: undefined,
      updatedAt: 0,
    });
  }
  return tokens.get(token);
}

function computeRSIUpdate(state, price, blockTime) {
  if (state.lastClose === undefined) {
    // first price
    state.lastClose = price;
    state.lastPrice = price;
    state.lastBlockTime = blockTime;
    state.updatedAt = Date.now();
    return null; // no RSI yet
  }

  const delta = price - state.lastClose;
  const gain = delta > 0 ? delta : 0;
  const loss = delta < 0 ? -delta : 0;

  if (!state.ready) {
    // bootstrap phase: collect first WINDOW diffs as simple average
    state.sumGain += gain;
    state.sumLoss += loss;
    state.count += 1;

    if (state.count === WINDOW) {
      state.avgGain = state.sumGain / WINDOW;
      state.avgLoss = state.sumLoss / WINDOW;
      state.ready = true;
    }
  } else {
    // Wilder’s smoothing
    state.avgGain = (state.avgGain * (WINDOW - 1) + gain) / WINDOW;
    state.avgLoss = (state.avgLoss * (WINDOW - 1) + loss) / WINDOW;
  }

  // compute RSI if ready
  let rsi = undefined;
  if (state.ready) {
    if (state.avgLoss === 0 && state.avgGain === 0) rsi = 50; // flat
    else if (state.avgLoss === 0) rsi = 100; // only gains
    else if (state.avgGain === 0) rsi = 0; // only losses
    else {
      const rs = state.avgGain / state.avgLoss;
      rsi = 100 - 100 / (1 + rs);
    }
    state.rsi = rsi;
  }

  state.lastClose = price;
  state.lastPrice = price;
  state.lastBlockTime = blockTime;
  state.updatedAt = Date.now();

  return state.ready ? rsi : null;
}

async function ensureTopics() {
  const admin = kafka.admin();
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(rsiTopic)) {
    await admin.createTopics({
      topics: [{ topic: rsiTopic, numPartitions: 1, replicationFactor: 1 }],
    });
    console.log(`Created topic ${rsiTopic}`);
  }
  await admin.disconnect();
}

async function startKafka() {
  await ensureTopics();
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: tradeTopic, fromBeginning: true });
  console.log(`Subscribed to ${tradeTopic}, producing to ${rsiTopic}`);

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ message }) => {
      try {
        const value = message.value?.toString();
        if (!value) return;
        const t = JSON.parse(value);

        const token = t.token_address;
        const price = Number(t.price_in_sol);
        const blockTime = Number(t.block_time);

        if (!token || !Number.isFinite(price)) return; // skip malformed rows

        const state = upsertTokenState(token);
        const rsi = computeRSIUpdate(state, price, blockTime);

        if (rsi !== null) {
          const out = {
            token_address: token,
            block_time: blockTime,
            price_in_sol: price,
            rsi_14: Math.round(state.rsi * 100) / 100,
            window: WINDOW,
            avg_gain: state.avgGain,
            avg_loss: state.avgLoss,
            source_tx: t.transaction_signature,
          };
          await producer.send({
            topic: rsiTopic,
            messages: [{ key: token, value: JSON.stringify(out) }],
          });
          pushHistory(token, {
            ts: Number(blockTime) * 1000, // ms for the browser
            price_in_sol: price,
            rsi_14: out.rsi_14,
          });
          broadcastUpdate(out);
        }
      } catch (e) {
        console.error("Process error:", e.message);
      }
    },
  });
}

/* ---------- tiny Express API ---------- */
const app = express();

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "http://localhost:3000");
  res.setHeader("Access-Control-Allow-Methods", "GET");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  next();
});

// List all tokens seen so far
app.get('/tokens', (_req, res) => {
  const list = Array.from(tokens.keys());
  list.sort(); // nice & stable order
  res.json(list);
});

// Return recent history points for a token
// /history?token=...&limit=500
app.get('/history', (req, res) => {
  const token = req.query.token;
  const limit = Math.min(Number(req.query.limit || 500), MAX_POINTS);
  if (!token) return res.status(400).json({ error: 'missing token param' });

  const arr = history.get(token) || [];
  const slice = limit >= arr.length ? arr : arr.slice(arr.length - limit);
  res.json(slice);
});

// Live stream of RSI updates (SSE)
app.get('/events', (req, res) => {
  // SSE headers
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders?.(); // some frameworks need this

  // Add client
  sseClients.add(res);

  // Initial comment & heartbeat to keep proxies happy
  res.write(': connected\n\n');
  const hb = setInterval(() => res.write(': hb\n\n'), 15000);

  // On client disconnect
  req.on('close', () => {
    clearInterval(hb);
    sseClients.delete(res);
    try { res.end(); } catch {}
  });
});


app.get("/health", (_req, res) => res.json({ status: "ok" }));

app.get("/rsi/:token", (req, res) => {
  const token = req.params.token;
  const s = tokens.get(token);
  if (!s) return res.status(404).json({ error: "token not seen yet" });
  res.json({
    token_address: token,
    last_price: s.lastPrice,
    last_block_time: s.lastBlockTime,
    rsi_14: s.rsi !== undefined ? Math.round(s.rsi * 100) / 100 : null,
    window: WINDOW,
    updated_at: s.updatedAt,
  });
});

app.listen(PORT, () => console.log(`HTTP up on http://localhost:${PORT}`));

startKafka().catch((err) => {
  console.error("Fatal:", err);
  process.exit(1);
});
