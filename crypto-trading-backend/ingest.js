require('dotenv').config();
const { Kafka, logLevel } = require('kafkajs');
const fs = require('fs');
const path = require('path');
const csv = require('csv-parser');

const brokers = (process.env.BROKERS || 'localhost:9092').split(',');
const topic = process.env.TOPIC || 'trade-data';
const csvPath = path.resolve(process.env.CSV || './trades_data.csv');
const sleepMs = Number(process.env.SLEEP_MS || 0);

const kafka = new Kafka({ clientId: 'csv-ingestor', brokers, logLevel: logLevel.NOTHING });

async function ensureTopic() {
  const admin = kafka.admin();
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(topic)) {
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    console.log(`Created topic ${topic}`);
  } else {
    console.log(`Topic ${topic} exists`);
  }
  await admin.disconnect();
}

function normalizeRow(row) {
  const out = { ...row };
  out.is_buy = String(row.is_buy).toLowerCase() === 'true';
  [
    'block_time','block_num','amount_in_sol','amount_in_token','change_in_sol','change_in_tokens',
    'virtual_sol_reserves','virtual_token_reserves','real_sol_reserves','real_token_reserves',
    'fee_basis_points','fee_amount','creator_fee_basis_points','creator_fee_amount','ingested_at'
  ].forEach(f => { if (row[f] !== undefined && row[f] !== '') out[f] = Number(row[f]); });
  if (row.price_in_sol !== undefined && row.price_in_sol !== '') out.price_in_sol = parseFloat(row.price_in_sol);
  return out;
}

function wait(ms){ return new Promise(r => setTimeout(r, ms)); }

async function run() {
  await ensureTopic();
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  console.log(`Connected to ${brokers.join(', ')}. Producing to topic "${topic}" from ${csvPath}`);

  let count = 0;
  const start = Date.now();

  const stream = fs.createReadStream(csvPath).pipe(csv());
  await new Promise((resolve, reject) => {
    stream.on('data', async (row) => {
      stream.pause();
      try {
        const msg = normalizeRow(row);
        await producer.send({
          topic,
          messages: [{ key: msg.token_address || msg.transaction_signature, value: JSON.stringify(msg) }]
        });
        count++;
        if (sleepMs > 0) await wait(sleepMs);
        if (count % 100 === 0) console.log(`Sent ${count} messages...`);
      } catch (err) {
        console.error('Send error:', err);
        reject(err);
      } finally {
        stream.resume();
      }
    });
    stream.on('end', resolve);
    stream.on('error', reject);
  });

  await producer.disconnect();
  const ms = Date.now() - start;
  console.log(`✅ Done. Sent ${count} messages in ${ms} ms`);
}

run().catch(err => {
  console.error('Fatal:', err);
  process.exit(1);
});
