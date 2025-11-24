import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import amqp from 'amqplib';

dotenv.config();

const PORT = process.env.PORT || 3001;
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';
const EXCHANGE = 'chat_messages';

let channel;

async function initRabbit() {
  const conn = await amqp.connect(RABBITMQ_URL);
  channel = await conn.createChannel();
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  console.log('[chat_api] RabbitMQ listo');
}

const app = express();
app.use(cors());
app.use(express.json());

app.post('/message', async (req, res) => {
  try {
    const body = req.body || {};
    const userId = body.userId || body.user;
    const group = body.group;
    const content = body.content || body.text;
    if (!userId || !group || !content) {
      return res.status(400).json({ error: 'Campos requeridos: user/userId, group, text/content' });
    }
    const payload = { userId, group, content, ts: Date.now() };
    const routingKey = `chat.${group}`;
    const ok = channel.publish(EXCHANGE, routingKey, Buffer.from(JSON.stringify(payload)), { persistent: true });
    if (!ok) console.warn('[chat_api] publish devolvió false');
    return res.status(202).json({ ok: true });
  } catch (err) {
    console.error('[chat_api] Error /message', err);
    return res.status(500).json({ error: 'Error interno' });
  }
});

app.get('/health', (req, res) => res.json({ ok: true }));

initRabbit()
  .then(() => app.listen(PORT, () => console.log(`[chat_api] escuchando en :${PORT}`)))
  .catch((err) => {
    console.error('[chat_api] No pudo iniciar RabbitMQ', err);
    process.exit(1);
  });