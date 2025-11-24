import dotenv from 'dotenv';
import amqp from 'amqplib';
import { WebSocketServer } from 'ws';

dotenv.config();

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';
const EXCHANGE = 'chat_messages';
const PORT = process.env.WS_PORT || 8081;

const wss = new WebSocketServer({ port: PORT });
const clients = new Set();

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.on('close', () => clients.delete(ws));
});

function broadcast(obj) {
  const data = JSON.stringify(obj);
  for (const ws of clients) {
    if (ws.readyState === ws.OPEN) {
      ws.send(data);
    }
  }
}

async function initRabbit() {
  const conn = await amqp.connect(RABBITMQ_URL);
  const channel = await conn.createChannel();
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });

  // Colas por grupo (ejemplo: grupoa, grupob)
  const groups = ['grupoa', 'grupob'];
  for (const group of groups) {
    const queueName = `chat.${group}`;
    await channel.assertQueue(queueName, { durable: true });
    await channel.bindQueue(queueName, EXCHANGE, `chat.${group}`);
    await channel.consume(queueName, (msg) => {
      if (msg) {
        try {
          const content = JSON.parse(msg.content.toString());
          broadcast({ type: 'message', payload: content });
          channel.ack(msg);
        } catch (e) {
          console.error('[chat_backend] Error parseando mensaje', e);
          channel.nack(msg, false, false);
        }
      }
    });
  }
  console.log(`[chat_backend] WS :${PORT} y RabbitMQ consumiendo grupos: ${groups.join(', ')}`);
}

initRabbit().catch((err) => {
  console.error('[chat_backend] No pudo iniciar RabbitMQ', err);
  process.exit(1);
});