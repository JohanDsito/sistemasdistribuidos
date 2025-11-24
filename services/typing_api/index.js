import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import { Kafka } from 'kafkajs';

dotenv.config();

const PORT = process.env.PORT || 3002;
const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const TOPIC = 'typing_events';

const kafka = new Kafka({ clientId: 'typing_api', brokers: [KAFKA_BROKER] });
const admin = kafka.admin();
const producer = kafka.producer();

async function initKafka() {
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(TOPIC)) {
    await admin.createTopics({ topics: [{ topic: TOPIC, numPartitions: 1, replicationFactor: 1 }] });
    console.log('[typing_api] Creado tópico typing_events');
  }
  await admin.disconnect();
  await producer.connect();
  console.log('[typing_api] Kafka listo');
}

const app = express();
app.use(cors());
app.use(express.json());

app.post('/typing', async (req, res) => {
  try {
    const body = req.body || {};
    const userId = body.userId || body.user;
    const group = body.group;
    if (!userId || !group) {
      return res.status(400).json({ error: 'Campos requeridos: user/userId, group' });
    }
    const event = { userId, group, event: 'TYPING', ts: Date.now() };
    await producer.send({ topic: TOPIC, messages: [{ key: String(group), value: JSON.stringify(event) }] });
    return res.status(202).json({ ok: true });
  } catch (err) {
    console.error('[typing_api] Error /typing', err);
    return res.status(500).json({ error: 'Error interno' });
  }
});

app.get('/health', (req, res) => res.json({ ok: true }));

initKafka()
  .then(() => app.listen(PORT, () => console.log(`[typing_api] escuchando en :${PORT}`)))
  .catch((err) => {
    console.error('[typing_api] No pudo iniciar Kafka', err);
    process.exit(1);
  });